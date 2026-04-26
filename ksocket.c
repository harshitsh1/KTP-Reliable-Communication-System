//
// Mini Project 1 Submission
// Group Details:
// Member 1 Name  : Harshit Singhal
// Member 1 Roll  : 23CS10025
//
// CS39006 : Networks Laboratory | Spring 2025-26
//
// ksocket.c
// Implementation of the KTP socket library.
//
// These five functions (k_socket, k_bind, k_sendto, k_recvfrom, k_close)
// are compiled into libksocket.a and linked by user applications.
//
// Communication with initksocket happens exclusively through:
//   - A shared-memory region (SharedMem) keyed via ftok("/", '1')
//   - Three System-V semaphores:
//       mtx          (key '1') : binary mutex over the shared memory
//       enter_ops    (key '2') : user lib signals the ops-thread to act
//       exit_ops     (key '3') : ops-thread signals the user lib when done

#include "ksocket.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <arpa/inet.h>


//  Module-level globals (process-private; not in shared mem)
 
static int k_errno_val = -1;   // backing store for k_errno 

static SharedMem *g_sm  = NULL; // cached SHM pointer (attach once per call) 
static int  g_shmid     = -1;
static int  g_mtx       = -1;  // binary mutex semaphore  
static int  g_enter_ops = -1;  // signal ops-thread to act 
static int  g_exit_ops  = -1;  // ops-thread signals done  

static struct sembuf g_p, g_v; // reusable P/V operation descriptors 


// Error helpers

int *err_loc(void) { return &k_errno_val; }


int k_perror(const char *prefix)
{
    if (k_errno_val == -1) return 0;
    fprintf(stderr, "%s: ", prefix);
    switch (k_errno_val) {
    case ENOSPACE:   fprintf(stderr, "No space available\n");               break;
    case ENOTBOUND:  fprintf(stderr, "Socket not bound / wrong peer\n");    break;
    case ENOMESSAGE: fprintf(stderr, "No message in receive buffer\n");     break;
    case EINVALID:   fprintf(stderr, "Invalid socket or call sequence\n");  break;
    default:
        errno = k_errno_val;
        perror("");
    }
    return 1;
}


//  Shared-memory / semaphore attach helpers
//  We attach fresh each call and detach at the end.
//  This keeps things simple and avoids stale pointers if
//  initksocket is restarted.
 
static void shm_open(void)
{
    if (g_sm != NULL) return;   // already attached this call 

    key_t k1 = ftok("/", '1');
    key_t k2 = ftok("/", '2');
    key_t k3 = ftok("/", '3');
    if (k1 == -1 || k2 == -1 || k3 == -1) {
        perror("ksocket: ftok");
        exit(1);
    }

    g_mtx       = semget(k1, 1, 0777);
    g_enter_ops = semget(k2, 1, 0777);
    g_exit_ops  = semget(k3, 1, 0777);
    if (g_mtx == -1 || g_enter_ops == -1 || g_exit_ops == -1) {
        perror("ksocket: semget (is initksocket running?)");
        exit(1);
    }

    // P and V operation templates 
    g_p.sem_num = g_v.sem_num = 0;
    g_p.sem_flg = g_v.sem_flg = 0;
    g_p.sem_op  = -1;   // decrement = wait  
    g_v.sem_op  =  1;   // increment = signal 

    g_shmid = shmget(k1, sizeof(SharedMem), 0777);
    if (g_shmid == -1) {
        perror("ksocket: shmget (is initksocket running?)");
        exit(1);
    }

    g_sm = (SharedMem *)shmat(g_shmid, NULL, 0);
    if (g_sm == (void *)-1) {
        perror("ksocket: shmat");
        exit(1);
    }
}

static void shm_close(void)
{
    if (g_sm == NULL) return;
    shmdt(g_sm);
    g_sm = NULL;
}

// Convenience wrappers around the global mutex 
static void lock(void)   { semop(g_mtx, &g_p, 1); }
static void unlock(void) { semop(g_mtx, &g_v, 1); }

// Tell ops-thread to handle one pending request, then wait for it 
static void ops_request(void)
{
    semop(g_enter_ops, &g_v, 1);   // signal: please do something 
    semop(g_exit_ops,  &g_p, 1);   // wait:   it's done           
}


//  Address comparison helper
 
static int addr_eq(const struct sockaddr_in *a, const struct sockaddr_in *b)
{
    return (a->sin_family       == b->sin_family  &&
            a->sin_port         == b->sin_port    &&
            a->sin_addr.s_addr  == b->sin_addr.s_addr);
}


//  k_socket
//  Finds a free slot in shared memory, marks it ST_ALLOCATED,
//  waits for the ops-thread to open the underlying UDP socket,
//  then initialises all window/buffer state.
 
int k_socket(int domain, int type, int protocol)
{
    (void)domain; (void)protocol;

    if (type != SOCK_KTP) {
        k_errno_val = EINVALID;
        return -1;
    }

    shm_open();
    lock();

    // find a free slot 
    int slot = -1;
    for (int i = 0; i < MAX_SOCKS; i++) {
        if (g_sm->socks[i].state == ST_FREE) {
            slot = i;
            g_sm->socks[i].state = ST_ALLOCATED;
            break;
        }
    }

    if (slot == -1) {
        k_errno_val = ENOSPACE;
        unlock();
        shm_close();
        return -1;
    }
    unlock();
    // ask the ops-thread to open a UDP socket for this slot 
    ops_request();
    lock();
    // check that the ops-thread succeeded 
    if (g_sm->socks[slot].state != ST_CREATED) {
        k_errno_val = g_sm->socks[slot].err;
        unlock();
        shm_close();
        return -1;
    }

    // fill in per-socket fields 
    KtpSock *s = &g_sm->socks[slot];

    s->owner_pid = getpid();

    // sender window + buffer 
    s->swnd.cap      = SWND_SIZE;
    s->swnd.lft      = 0;
    s->swnd.rgt      = 0;
    s->sbuf.free_slots = SBUF_SIZE;
    s->sbuf.in_buf   = 0;
    s->sbuf.head     = 0;
    s->sbuf.tail     = 0;
    memset(s->swnd.seen, 0, sizeof(s->swnd.seen));

    // receiver window + buffer 
    s->rwnd.cap      = RWND_SIZE;
    s->rwnd.lft      = 0;
    s->rwnd.rgt      = 0;
    s->rbuf.free_slots = RBUF_SIZE;
    s->rbuf.in_buf   = 0;
    s->rbuf.head     = 0;
    s->rbuf.tail     = 0;
    memset(s->rwnd.seen, 0, sizeof(s->rwnd.seen));

    // misc 
    s->recv_full = 0;
    s->peer_full = 0;
    s->tx_count  = 0;
    s->msg_count = 0;
    s->err       = -1;
    s->last_tx.tv_sec  = 0; s->last_tx.tv_nsec  = 0;
    s->probe_at.tv_sec = 0; s->probe_at.tv_nsec = 0;

    unlock();
    shm_close();
    return slot;
}


//  k_bind
//  Stores addresses in shared memory then tells the ops-thread
//  to call bind() on the UDP socket.
 
int k_bind(int kfd,
           struct sockaddr_in *dst, socklen_t dst_len,
           struct sockaddr_in *src, socklen_t src_len)
{
    shm_open();
    lock();

    if (kfd < 0 || kfd >= MAX_SOCKS ||
        g_sm->socks[kfd].state != ST_CREATED) {
        k_errno_val = EINVALID;
        unlock();
        shm_close();
        return -1;
    }

    KtpSock *s = &g_sm->socks[kfd];

    // record addresses so the ops-thread can call bind() 
    memcpy(&s->dst, dst, sizeof(*dst));
    s->dst_len = dst_len;
    memcpy(&s->src, src, sizeof(*src));
    s->src_len = src_len;

    s->state = ST_BINDWAIT;
    unlock();
    ops_request();
    lock();
    if (s->state != ST_READY) {
        k_errno_val = s->err;
        unlock();
        shm_close();
        return -1;
    }

    unlock();
    shm_close();
    return 0;
}


//  k_sendto
//  Validates the destination, checks for buffer space, then
//  copies the message into the send buffer.
//  The S-thread picks it up and actually sends it via UDP.
 
ssize_t k_sendto(int kfd, const char *buf, int len, int flags,
                 struct sockaddr_in *dst, socklen_t dst_len)
{
    (void)flags; (void)dst_len;

    shm_open();
    lock();

    if (kfd < 0 || kfd >= MAX_SOCKS ||
        g_sm->socks[kfd].state != ST_READY) {
        k_errno_val = EINVALID;
        unlock();
        shm_close();
        return -1;
    }

    KtpSock *s = &g_sm->socks[kfd];

    // destination must match what was bound 
    if (!addr_eq(&s->dst, dst)) {
        k_errno_val = ENOTBOUND;
        unlock();
        shm_close();
        return -1;
    }

    // check for space in the send buffer 
    if (s->sbuf.free_slots <= 0) {
        k_errno_val = ENOSPACE;
        unlock();
        shm_close();
        return -1;
    }

    // copy message into the circular buffer at 'head' 
    int copy_len = (len > MSG_SIZE) ? MSG_SIZE : len;
    memcpy(s->sbuf.data[s->sbuf.head], buf, copy_len);
    s->sbuf.datalen[s->sbuf.head] = copy_len;

    s->sbuf.head = (s->sbuf.head + 1) % SBUF_SIZE;
    s->sbuf.free_slots--;
    s->sbuf.in_buf++;
    s->msg_count++;

    unlock();
    shm_close();
    return copy_len;
}


//  k_recvfrom
//  If a message is available in the receive buffer, copies
//  it out and frees the slot (which increases rwnd).
 
ssize_t k_recvfrom(int kfd, char *buf, int len, int flags,
                   struct sockaddr_in *src, socklen_t src_len)
{
    (void)flags; (void)src_len;

    shm_open();
    lock();

    if (kfd < 0 || kfd >= MAX_SOCKS ||
        g_sm->socks[kfd].state != ST_READY) {
        k_errno_val = EINVALID;
        unlock();
        shm_close();
        return -1;
    }

    KtpSock *s = &g_sm->socks[kfd];

    // source address sanity check 
    if (src && !addr_eq(&s->src, src)) {
        k_errno_val = ENOTBOUND;
        unlock();
        shm_close();
        return -1;
    }

    if (s->rbuf.in_buf <= 0) {
        k_errno_val = ENOMESSAGE;
        unlock();
        shm_close();
        return -1;
    }

    // grab the oldest message 
    int stored = s->rbuf.datalen[s->rbuf.tail];
    int give   = (len < stored) ? len : stored;
    memcpy(buf, s->rbuf.data[s->rbuf.tail], give);

    s->rbuf.tail = (s->rbuf.tail + 1) % RBUF_SIZE;
    s->rbuf.in_buf--;
    s->rbuf.free_slots++;

    // freeing a slot grows the receive window 
    s->rwnd.cap++;
    s->rwnd.rgt = (uint8_t)((s->rwnd.lft + s->rwnd.cap - 1 + SEQSPACE) % SEQSPACE);

    unlock();
    shm_close();
    return give;
}


//  k_close
//  Spins until the send buffer is drained (or timeout), then
//  tells the ops-thread to close the UDP socket.
 
int k_close(int kfd)
{
    shm_open();
    lock();

    if (kfd < 0 || kfd >= MAX_SOCKS) {
        k_errno_val = EINVALID;
        unlock();
        shm_close();
        return -1;
    }
    if (g_sm->socks[kfd].state == ST_FREE) {
        k_errno_val = EINVALID;
        unlock();
        shm_close();
        return -1;
    }

    unlock();   // release the lock while we wait for the buffer to drain 

    struct timespec t0;
    clock_gettime(CLOCK_MONOTONIC, &t0);

    // wait until all sent messages have been ACKed 
    for (;;) {
        lock();
        KtpSock *s = &g_sm->socks[kfd];

        int buf_empty  = (s->sbuf.in_buf == 0);
        int wnd_empty  = (s->swnd.lft    == s->swnd.rgt);
        if (buf_empty && wnd_empty) {
            unlock();
            break;
        }

        // check drain timeout 
        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);
        long elapsed_us = (now.tv_sec - t0.tv_sec) * US_PER_SEC
                        + (now.tv_nsec - t0.tv_nsec) / 1000;
        if (elapsed_us >= CLOSE_WAIT){
            unlock();
            break;
        }
        unlock();
        usleep(5000);   // check every 5 ms 
    }

    lock();
    g_sm->socks[kfd].state = ST_CLOSING;

    unlock();
    ops_request();
    lock();

    int ok = (g_sm->socks[kfd].state == ST_FREE);
    if (!ok) k_errno_val = g_sm->socks[kfd].err;

    unlock();
    shm_close();
    return ok ? 0 : -1;
}


//  dropMessage  — unreliable-link simulator
//  Returns 1 (simulate drop) with probability p, else 0.
//  Called in R-thread after every recvfrom(). Do NOT remove.
 
int dropMessage(float p)
{
    return ((float)rand() / (float)RAND_MAX) < p ? 1 : 0;
}