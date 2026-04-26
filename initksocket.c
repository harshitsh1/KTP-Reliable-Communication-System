
// Mini Project 1 Submission
// Group Details:
// Member 1 Name  : Harshit Singhal
// Member 1 Roll  : 23CS10025
//
// CS39006 : Networks Laboratory | Spring 2025-26
//
// initksocket.c
// The KTP init process.  Must be started before any user program.
//
// Responsibilities:
//   1. Create and initialise shared memory + semaphores.
//   2. Spawn four threads:
//        R-thread   – receives UDP packets, sends ACKs, updates rwnd/swnd
//        S-thread   – retransmits on timeout, sends new packets from sbuf
//        G-thread   – garbage-collects sockets whose owner process died
//        O-thread   – handles socket lifecycle requests (open/bind/close)
//   3. On SIGINT: clean up shared memory + semaphores and exit.


#include "ksocket.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <pthread.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <sys/select.h>
#include <arpa/inet.h>


//  Module globals

// Shared memory pointer (mapped once at startup, lives forever) 
static SharedMem *SM = NULL;
static int shmid     = -1;

// System-V semaphore IDs 
static int mtx       = -1;   // binary mutex over SM              
static int enter_ops = -1;   // user-lib → ops-thread signal      
static int exit_ops  = -1;   // ops-thread → user-lib signal      

// reusable P/V descriptors 
static struct sembuf P_op, V_op;

// Set to 0 by SIGINT handler; all threads check this each iteration 
static volatile sig_atomic_t running = 1;

// Scratch packets for the R and S threads 
static KtpPacket rx_pkt;   // filled by recvfrom()  
static KtpPacket tx_pkt;   // filled before sendto() 


//  Semaphore helpers

#define SEM_WAIT(s)   semop((s), &P_op, 1)
#define SEM_SIGNAL(s) semop((s), &V_op, 1)

static void lock(void)      { SEM_WAIT(mtx);   }
static void unlock(void)    { SEM_SIGNAL(mtx); }


//  Timing helper
//  Returns 1 if at least 'us' microseconds have elapsed since 'ref'.

static int elapsed_ge(struct timespec ref, long us)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    long diff = (now.tv_sec - ref.tv_sec) * 1000000L
              + (now.tv_nsec - ref.tv_nsec) / 1000L;
    return diff >= us;
}


//  Packet builders / senders

// Send an ACK for socket 'idx'.
// ACK seqno = last in-order seq received = rwnd.lft - 1 (mod SEQSPACE).
// ACK pkt_len = current window cap (piggybacked rwnd). 
static void send_ack(int idx)
{
    KtpSock *s = &SM->socks[idx];

    tx_pkt.hdr.seqno   = (uint8_t)((s->rwnd.lft + SEQSPACE - 1) % SEQSPACE);
    tx_pkt.hdr.isAck   = 1;
    tx_pkt.hdr.pkt_len = (uint16_t)s->rwnd.cap;

    if (sendto(s->udp_fd, &tx_pkt, sizeof(KtpPacket), 0,
               (struct sockaddr *)&s->dst, s->dst_len) < 0) {
        perror("initksocket: send_ack sendto");
    }
}

// Build a DATA packet from send buffer slot 'buf_idx' with sequence 'seq'. 
static void build_data_pkt(int sock_idx, uint8_t seq, int buf_idx)
{
    KtpSock *s = &SM->socks[sock_idx];
    tx_pkt.hdr.seqno   = seq;
    tx_pkt.hdr.isAck   = 0;
    tx_pkt.hdr.pkt_len = (uint16_t)s->sbuf.datalen[buf_idx];
    memcpy(tx_pkt.data, s->sbuf.data[buf_idx], s->sbuf.datalen[buf_idx]);
}

// Send the pre-built tx_pkt through socket 'idx'. 
static int do_sendto(int idx)
{
    KtpSock *s = &SM->socks[idx];
    int r = sendto(s->udp_fd, &tx_pkt, sizeof(KtpPacket), 0,
                   (struct sockaddr *)&s->dst, s->dst_len);
    if (r < 0) perror("initksocket: sendto");
    else {
        s->tx_count++;
        clock_gettime(CLOCK_MONOTONIC, &s->last_tx);
    }
    return r;
}


//  ACK handler  (called from R-thread with the lock held)
//  The ACK's seqno is the last in-order data seqno the receiver got.
//  pkt_len carries the receiver's current window size (rwnd).

static void handle_ack(int idx)
{
    KtpSock *s  = &SM->socks[idx];
    uint8_t seq = rx_pkt.hdr.seqno;
    int     rw  = (int)rx_pkt.hdr.pkt_len;   // piggybacked rwnd 

    // Zero-window ACK → receiver buffer is full 
    if (rw == 0) {
        s->peer_full  = 1;
        s->swnd.cap   = 0;
        printf("[R] sock%d  ACK seq=%d  rwnd=0  (peer buffer full)\n",
               idx, seq + 1);
        fflush(stdout);
        return;
    }

    // How many slots ahead of the current left edge is this ACK? 
    int dist = (seq - s->swnd.lft + SEQSPACE) % SEQSPACE;
    int in_flight = (s->swnd.rgt - s->swnd.lft + SEQSPACE) % SEQSPACE;

    if (dist >= in_flight) {
        // Could be a probe ACK (restores window after peer was full) 
        if (s->swnd.cap == 0 && rw > 0) {
            s->swnd.cap  = (rw > SWND_SIZE) ? SWND_SIZE : rw;
            s->peer_full = 0;
            printf("[R] sock%d  PROBE-ACK  rwnd restored to %d\n", idx, s->swnd.cap);
            fflush(stdout);
        }
        return;   // duplicate or out-of-window ACK — ignore 
    }

    // Slide the sender window left past all ACKed messages 
    int slide = dist + 1;   // number of messages now acknowledged 
    s->swnd.lft      = (uint8_t)((seq + 1) % SEQSPACE);
    s->sbuf.tail     = (s->sbuf.tail + slide) % SBUF_SIZE;
    s->sbuf.free_slots += slide;
    if (s->sbuf.free_slots > SBUF_SIZE) s->sbuf.free_slots = SBUF_SIZE;

    // Update window cap to the piggybacked rwnd value 
    s->swnd.cap  = (rw > SWND_SIZE) ? SWND_SIZE : rw;
    s->peer_full = 0;

    // If receiver's window shrank, pull the right edge back 
    int new_inflight = (s->swnd.rgt - s->swnd.lft + SEQSPACE) % SEQSPACE;
    if (new_inflight > s->swnd.cap) {
        int excess     = new_inflight - s->swnd.cap;
        s->swnd.rgt    = (uint8_t)((s->swnd.lft + s->swnd.cap) % SEQSPACE);
        s->sbuf.in_buf += excess;   // return those messages to the buffer 
    }

    printf("[R] sock%d  ACK seq=%d  swnd[%d→%d]  cap=%d\n",
           idx, seq + 1, s->swnd.lft + 1, s->swnd.rgt + 1, s->swnd.cap);
    fflush(stdout);
}


//  DATA handler  (called from R-thread with the lock held)
//  Stores in-order and out-of-order (within rwnd) messages,
//  advances rwnd for each contiguous run, then sends an ACK.

static void handle_data(int idx)
{
    KtpSock *s  = &SM->socks[idx];
    uint8_t seq = rx_pkt.hdr.seqno;
    int     len = (int)rx_pkt.hdr.pkt_len;

    // Receiver buffer completely full — send a zero-window ACK 
    if (s->rbuf.free_slots <= 0) {
        s->rwnd.cap  = 0;
        s->recv_full = 1;
        clock_gettime(CLOCK_MONOTONIC, &s->probe_at);
        send_ack(idx);
        printf("[R] sock%d  RECVBUF FULL  seq=%d  dropped\n", idx, seq + 1);
        fflush(stdout);
        return;
    }
    if (s->recv_full) s->recv_full = 0;

    // How far is this seq from the current left edge? 
    int dist = (seq - s->rwnd.lft + SEQSPACE) % SEQSPACE;

    // Out-of-window (duplicate or too far ahead) → ACK last good and drop 
    if (dist >= s->rwnd.cap) {
        send_ack(idx);
        printf("[R] sock%d  OUT-OF-WND  seq=%d  (dist=%d cap=%d)\n",
               idx, seq + 1, dist, s->rwnd.cap);
        fflush(stdout);
        return;
    }

    // Duplicate (already received this seqno) 
    if (s->rwnd.seen[seq]) {
        send_ack(idx);
        printf("[R] sock%d  DUPLICATE  seq=%d\n", idx, seq + 1);
        fflush(stdout);
        return;
    }

    // Store the payload into the receive buffer at the correct offset 
    int buf_idx = (s->rbuf.head + dist) % RBUF_SIZE;
    memcpy(s->rbuf.data[buf_idx], rx_pkt.data, len);
    s->rbuf.datalen[buf_idx] = len;
    s->rwnd.seen[seq]        = 1;

    // Advance rwnd.lft over all contiguous received messages 
    while (s->rwnd.seen[s->rwnd.lft]) {
        s->rwnd.seen[s->rwnd.lft] = 0;
        s->rbuf.head     = (s->rbuf.head + 1) % RBUF_SIZE;
        s->rbuf.in_buf++;
        s->rbuf.free_slots--;
        s->rwnd.lft = (uint8_t)((s->rwnd.lft + 1) % SEQSPACE);
        s->rwnd.cap--;
        // if cap hit 0, set recv_full 
        if (s->rwnd.cap == 0) {
            s->recv_full = 1;
            clock_gettime(CLOCK_MONOTONIC, &s->probe_at);
        }
    }
    s->rwnd.rgt = (uint8_t)((s->rwnd.lft + s->rwnd.cap - 1 + SEQSPACE) % SEQSPACE);

    send_ack(idx);
    printf("[R] sock%d  DATA seq=%d  rwnd[lft=%d cap=%d]\n",
           idx, seq + 1, s->rwnd.lft + 1, s->rwnd.cap);
    fflush(stdout);
}


//  R-THREAD
//  Loops forever:
//    1. Build an fd_set from all ST_READY sockets.
//    2. Call select() with SEL_TIMEOUT.
//    3. On timeout: check nospace probe condition.
//    4. On data ready: recvfrom(), simulate drop, dispatch.

static void *thread_R(void *arg)
{
    (void)arg;

    while (running) {
        // ---- build the fd_set ---- 
        lock();
        fd_set rfds;
        FD_ZERO(&rfds);
        int maxfd = -1;
        for (int i = 0; i < MAX_SOCKS; i++) {
            if (SM->socks[i].state == ST_READY) {
                FD_SET(SM->socks[i].udp_fd, &rfds);
                if (SM->socks[i].udp_fd > maxfd)
                    maxfd = SM->socks[i].udp_fd;
            }
        }
        unlock();

        struct timeval tv;
        tv.tv_sec  = SEL_TIMEOUT / US_PER_SEC;
        tv.tv_usec = SEL_TIMEOUT % US_PER_SEC;

        int ret = select(maxfd + 1, &rfds, NULL, NULL, &tv);

        if (ret < 0) {
            if (errno == EINTR) continue;
            if (errno == EBADF) continue;   // a socket was closed between builds 
            perror("initksocket: select");
            break;
        }

        lock();
        for (int i = 0; i < MAX_SOCKS; i++) {
            KtpSock *s = &SM->socks[i];
            if (s->state != ST_READY) continue;

            // ---- timeout path: send probe ACK if recv buf freed up ---- 
            if (ret == 0 && s->recv_full &&
                s->rwnd.cap > 0 && elapsed_ge(s->probe_at, PROBE_WAIT)) {
                send_ack(i);
                clock_gettime(CLOCK_MONOTONIC, &s->probe_at);
                printf("[R] sock%d  PROBE-ACK sent  rwnd=%d\n", i, s->rwnd.cap);
                fflush(stdout);
            }

            // ---- data ready path ---- 
            if (ret > 0 && FD_ISSET(s->udp_fd, &rfds)) {
                socklen_t alen = sizeof(s->dst);
                ssize_t nb = recvfrom(s->udp_fd, &rx_pkt, sizeof(KtpPacket),
                                      0, (struct sockaddr *)&s->dst, &alen);
                if (nb < 0) { perror("initksocket: recvfrom"); continue; }

                // simulate packet loss 
                if (dropMessage(P)) {
                    printf("[R] sock%d  DROPPED (simulated)  seq=%d  isAck=%d\n",
                           i, rx_pkt.hdr.seqno + 1, rx_pkt.hdr.isAck);
                    fflush(stdout);
                    continue;
                }

                if (rx_pkt.hdr.isAck)
                    handle_ack(i);
                else
                    handle_data(i);
            }
        }
        unlock();
    }

    printf("[R] thread exiting\n");
    return NULL;
}


//  S-THREAD
//  Wakes every T/2 µs:
//    1. Retransmit all in-flight (unACKed) messages if timeout elapsed.
//    2. Send new messages from sbuf that fit in the current window.

static void *thread_S(void *arg)
{
    (void)arg;

    struct timespec sleep_ts;
    sleep_ts.tv_sec  = (T / 2) / US_PER_SEC;
    sleep_ts.tv_nsec = ((T / 2) % US_PER_SEC) * 1000L;

    while (running) {
        nanosleep(&sleep_ts, NULL);

        lock();
        for (int i = 0; i < MAX_SOCKS; i++) {
            KtpSock *s = &SM->socks[i];
            if (s->state != ST_READY) continue;

            // ---- step 1: retransmit on timeout ---- 
            int in_flight = (s->swnd.rgt - s->swnd.lft + SEQSPACE) % SEQSPACE;
            if (in_flight > 0 && elapsed_ge(s->last_tx, T)) {
                uint8_t seq = s->swnd.lft;
                int     bi  = s->sbuf.tail;   // oldest unACKed buffer slot 
                for (int k = 0; k < in_flight; k++) {
                    build_data_pkt(i, seq, bi);
                    do_sendto(i);
                    printf("[S] sock%d  RETX seq=%d\n", i, seq + 1);
                    fflush(stdout);
                    seq = (uint8_t)((seq + 1) % SEQSPACE);
                    bi  = (bi + 1) % SBUF_SIZE;
                }
            }

            // ---- step 2: send new messages if window has room ---- 
            while (!s->peer_full && s->sbuf.in_buf > 0) {
                int in_flight2 = (s->swnd.rgt - s->swnd.lft + SEQSPACE) % SEQSPACE;
                if (in_flight2 >= s->swnd.cap) break;

                // find the buffer index for the next new message 
                int new_bi = (s->sbuf.tail + in_flight2) % SBUF_SIZE;
                build_data_pkt(i, s->swnd.rgt, new_bi);

                s->swnd.rgt = (uint8_t)((s->swnd.rgt + 1) % SEQSPACE);
                s->sbuf.in_buf--;

                do_sendto(i);
                printf("[S] sock%d  NEW  seq=%d  buf_left=%d\n",
                       i, tx_pkt.hdr.seqno + 1, s->sbuf.in_buf);
                fflush(stdout);
            }
        }
        unlock();
    }

    printf("[S] thread exiting\n");
    return NULL;
}


//  G-THREAD  (garbage collector)
//  Wakes every T/2 µs.
//  If a socket's owner process no longer exists, closes it.

static void *thread_G(void *arg)
{
    (void)arg;

    struct timespec sleep_ts;
    sleep_ts.tv_sec  = (T / 2) / US_PER_SEC;
    sleep_ts.tv_nsec = ((T / 2) % US_PER_SEC) * 1000L;

    while (running) {
        nanosleep(&sleep_ts, NULL);

        lock();
        for (int i = 0; i < MAX_SOCKS; i++) {
            KtpSock *s = &SM->socks[i];
            if (s->state == ST_FREE) continue;

            // kill(pid, 0): if ESRCH the process is gone 
            if (kill(s->owner_pid, 0) < 0 && errno == ESRCH) {
                printf("[G] sock%d  owner pid=%d gone — cleaning up\n",
                       i, s->owner_pid);
                fflush(stdout);
                close(s->udp_fd);
                s->udp_fd = -1;
                s->state  = ST_FREE;
            }
        }
        unlock();
    }

    printf("[G] thread exiting\n");
    return NULL;
}


//  O-THREAD  (operations / socket lifecycle)
//  Waits on enter_ops semaphore.  When signalled, scans the
//  socket table for a pending state transition and handles it:
//    ST_ALLOCATED → open UDP socket → ST_CREATED
//    ST_BINDWAIT  → bind UDP socket → ST_READY
//    ST_CLOSING   → close UDP socket → ST_FREE

static void *thread_O(void *arg)
{
    (void)arg;

    while (running) {
        if (SEM_WAIT(enter_ops) < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (!running) break;

        lock();
        for (int i = 0; i < MAX_SOCKS; i++) {
            KtpSock *s = &SM->socks[i];

            if (s->state == ST_ALLOCATED) {
                s->udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
                if (s->udp_fd < 0) {
                    s->err   = errno;
                    // state stays ST_ALLOCATED so k_socket() detects the error 
                } else {
                    s->state = ST_CREATED;
                    printf("[O] sock%d  UDP socket opened (fd=%d)\n", i, s->udp_fd);
                    fflush(stdout);
                }
                break;

            } else if (s->state == ST_BINDWAIT) {
                if (bind(s->udp_fd,
                         (struct sockaddr *)&s->src, s->src_len) < 0) {
                    s->err   = errno;
                    // state stays ST_BINDWAIT so k_bind() detects the error 
                } else {
                    s->state = ST_READY;
                    printf("[O] sock%d  bound to %s:%d\n",
                           i, inet_ntoa(s->src.sin_addr),
                           ntohs(s->src.sin_port));
                    fflush(stdout);
                }
                break;

            } else if (s->state == ST_CLOSING) {
                close(s->udp_fd);
                s->udp_fd = -1;
                s->state  = ST_FREE;
                printf("[O] sock%d  closed and freed\n", i);
                fflush(stdout);
                break;
            }
        }
        unlock();

        SEM_SIGNAL(exit_ops);
    }

    printf("[O] thread exiting\n");
    return NULL;
}


//  Initialisation helpers

static void init_ipc(void)
{
    key_t k1 = ftok("/", '1');
    key_t k2 = ftok("/", '2');
    key_t k3 = ftok("/", '3');
    if (k1 == -1 || k2 == -1 || k3 == -1) {
        perror("initksocket: ftok");
        exit(1);
    }

    // Create semaphores 
    mtx       = semget(k1, 1, IPC_CREAT | IPC_EXCL | 0777);
    enter_ops = semget(k2, 1, IPC_CREAT | IPC_EXCL | 0777);
    exit_ops  = semget(k3, 1, IPC_CREAT | IPC_EXCL | 0777);
    if (mtx == -1 || enter_ops == -1 || exit_ops == -1) {
        perror("initksocket: semget (try 'ipcrm' to clean stale IPC)");
        exit(1);
    }

    semctl(mtx,       0, SETVAL, 1);   // mutex starts unlocked 
    semctl(enter_ops, 0, SETVAL, 0);   // no pending ops yet    
    semctl(exit_ops,  0, SETVAL, 0);

    // P/V op templates 
    P_op.sem_num = V_op.sem_num = 0;
    P_op.sem_flg = V_op.sem_flg = 0;
    P_op.sem_op  = -1;
    V_op.sem_op  =  1;

    // Create shared memory 
    shmid = shmget(k1, sizeof(SharedMem), IPC_CREAT | IPC_EXCL | 0777);
    if (shmid == -1) {
        perror("initksocket: shmget");
        exit(1);
    }

    SM = (SharedMem *)shmat(shmid, NULL, 0);
    if (SM == (void *)-1) {
        perror("initksocket: shmat");
        exit(1);
    }

    // Mark every slot as free 
    for (int i = 0; i < MAX_SOCKS; i++)
        SM->socks[i].state = ST_FREE;

    printf("[init] Shared memory (id=%d) and semaphores ready.\n", shmid);
    fflush(stdout);
}

static void cleanup(void)
{
    if (SM != NULL) { shmdt(SM); SM = NULL; }

    key_t k1 = ftok("/", '1');
    key_t k2 = ftok("/", '2');
    key_t k3 = ftok("/", '3');

    if (k1 != -1) {
        int sid = shmget(k1, sizeof(SharedMem), 0777);
        if (sid != -1) shmctl(sid, IPC_RMID, NULL);
        int sem = semget(k1, 1, 0777);
        if (sem != -1) semctl(sem, 0, IPC_RMID);
    }
    if (k2 != -1) {
        int sem = semget(k2, 1, 0777);
        if (sem != -1) semctl(sem, 0, IPC_RMID);
    }
    if (k3 != -1) {
        int sem = semget(k3, 1, 0777);
        if (sem != -1) semctl(sem, 0, IPC_RMID);
    }
    printf("[init] IPC resources removed.\n");
}

static void sig_handler(int sig)
{
    (void)sig;
    running = 0;
}


// main

int main(void)
{
    // Remove any leftover IPC from a previous crash 
    cleanup();

    signal(SIGINT,  sig_handler);
    signal(SIGTERM, sig_handler);

    srand((unsigned)time(NULL));

    init_ipc();

    pthread_t tid_R, tid_S, tid_G, tid_O;
    pthread_create(&tid_R, NULL, thread_R, NULL);
    pthread_create(&tid_S, NULL, thread_S, NULL);
    pthread_create(&tid_G, NULL, thread_G, NULL);
    pthread_create(&tid_O, NULL, thread_O, NULL);

    printf("[init] All threads started. P=%.2f T=%dµs\n", P, T);
    printf("[init] Press Ctrl+C to stop.\n");
    fflush(stdout);

    // Wake up the O-thread in case it's waiting on enter_ops and we set
    //running=0 via signal — this prevents a deadlock on join. 
    pthread_join(tid_R, NULL);
    pthread_join(tid_S, NULL);
    pthread_join(tid_G, NULL);

    SEM_SIGNAL(enter_ops);   // unblock O-thread so it can exit 
    pthread_join(tid_O, NULL);

    cleanup();
    return 0;
}