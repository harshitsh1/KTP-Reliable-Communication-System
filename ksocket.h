// Mini Project 1 Submission
// Group Details:
// Member 1 Name  : Harshit Singhal
// Member 1 Roll  : 23CS10025

// ksocket.h

// Header file for the KTP (KGP Transport Protocol) library.


#ifndef KSOCKET_H
#define KSOCKET_H

#include <arpa/inet.h>
#include <stdint.h>
#include <sys/types.h>
#include <time.h>


//  TUNEABLE PARAMETERS  (edit here, nowhere else)

// Retransmission timeout in microseconds.
// The spec says T = 5 seconds.  nanosleep is used so sub-second
// values work fine too (e.g. try 500000 for 0.5 s).
#define T 5000000   // 5 s in µs

// Packet-drop simulation probability (0.0 = no drops, 1.0 = always drop).
// Must match what is submitted — do NOT remove dropMessage() calls.
#define P 0.05f

// How long the R-thread's select() blocks before checking for new sockets
// and probing a full receiver (microseconds).
#define SEL_TIMEOUT 2500000   // 2.5 s

// Interval between probe ACKs sent when the recv-buffer was full (µs).
#define PROBE_WAIT  1000000   // 1 s

// k_close waits at most this many µs for all sent data to be ACKed.
#define CLOSE_WAIT  (10 * T)

// Handy unit conversion
#define US_PER_SEC  1000000


//  PROTOCOL CONSTANTS


// Socket type identifier passed to k_socket().
#define SOCK_KTP 1001

// Maximum number of simultaneously active KTP sockets.
#define MAX_SOCKS 10

// Fixed message (payload) size in bytes.
#define MSG_SIZE 512

// Sequence-number space: 8-bit field → wraps at 256.
#define SEQSPACE 256

// Sender and receiver buffer depths (number of messages).
#define SBUF_SIZE 10
#define RBUF_SIZE 10

// Maximum window sizes — equal to the respective buffer depths.
#define SWND_SIZE SBUF_SIZE
#define RWND_SIZE RBUF_SIZE


//  CUSTOM ERROR CODES  (stored in k_errno, not errno)

#define ENOSPACE 400   // No free KTP slot, or send buffer full 
#define ENOTBOUND 401   // Dest addr != bound addr               
#define ENOMESSAGE 402   // Recv buffer empty                     
#define EINVALID 403   // Bad fd, wrong state, or illegal call  


//  SOCKET LIFECYCLE STATES

typedef enum {
    ST_FREE,        // slot available                                   
    ST_ALLOCATED,   // k_socket() reserved it; UDP fd not opened yet    
    ST_CREATED,     // UDP fd opened by the operations thread           
    ST_BINDWAIT,    // k_bind() filed a request; UDP bind pending       
    ST_READY,       // fully bound; R/S threads can use it              
    ST_CLOSING,     // k_close() called; waiting for cleanup            
} ktp_state;


//  ON-WIRE PACKET FORMAT
//  DATA packet  :  isAck=0, pkt_len = actual payload size (bytes)
//  ACK  packet  :  isAck=1, pkt_len = receiver's current window size
//                  (piggybacked so the sender can resize its window)

typedef struct {
    uint8_t  seqno;    // sequence number (0–255, wraps)         
    uint8_t  isAck;    // 1 = ACK, 0 = DATA                      
    uint16_t pkt_len;  // payload bytes (DATA) / rwnd size (ACK) 
} KtpHeader;

typedef struct {
    KtpHeader hdr;
    char      data[MSG_SIZE];
} KtpPacket;


//  SLIDING WINDOW DESCRIPTOR
//  Used for both sender window (swnd) and receiver window (rwnd).

typedef struct {
    int     cap;              // current window capacity (messages)        
    uint8_t lft;              // left-edge sequence number                 
    uint8_t rgt;              // right-edge sequence number (exclusive)    
    int     seen[SEQSPACE];   // rcvd flag per sequence number (rwnd only) 
} KtpWnd;


//  CIRCULAR MESSAGE BUFFER
//  'head' is where new data is appended;
//  'tail' is where data is consumed from.

typedef struct {
    char data   [SBUF_SIZE][MSG_SIZE]; // raw payload storage              
    int  datalen[SBUF_SIZE];           // actual byte-count per slot       
    int  in_buf;                       // # of msgs sitting here, unwindowed*/
    int  free_slots;                   // # of empty slots                 
    int  head;                         // next write index                 
    int  tail;                         // next read  index                 
} KtpBuf;


//  PER-SOCKET STRUCTURE  (one entry in shared memory)

typedef struct {
    pid_t      owner_pid;    // PID of the user process that created this 
    ktp_state  state;        // current lifecycle state                   

    int        udp_fd;       // underlying UDP socket descriptor            
    struct sockaddr_in src;  // local (source) address                      
    socklen_t  src_len;
    struct sockaddr_in dst;  // remote (destination) address  
    socklen_t  dst_len;

    // Sender side
    KtpWnd  swnd;
    KtpBuf  sbuf;

    // Receiver side
    KtpWnd  rwnd;
    KtpBuf  rbuf;

    // Timing
    struct timespec last_tx;    // when we last (re)transmitted           
    struct timespec probe_at;   // when we last sent a probe ACK          

    // Flow-control flags
    int  recv_full;    // local recv buffer is full (set by R-thread)      
    int  peer_full;    // remote receiver sent a zero-window ACK           

    // Diagnostics
    int  err;          // last OS errno stored here by the ops-thread      
    int  tx_count;     // total UDP sendto() calls made for this socket    
    int  msg_count;    // total k_sendto() calls (messages from application)*/
} KtpSock;


//  SHARED MEMORY REGION

typedef struct {
    KtpSock socks[MAX_SOCKS];
} SharedMem;


//  PUBLIC API


// Error-number access (thread-safe alternative to a global int).
int *err_loc(void);
#define k_errno  (*err_loc())

// Print a human-readable description of k_errno to stderr.
int k_perror(const char *prefix);


// k_socket  – allocates a KTP socket.
// Only SOCK_KTP is accepted as 'type'.
// Returns: KTP fd (0–MAX_SOCKS-1) on success, -1 on failure.
// errno set: ENOSPACE if no free slot.

int k_socket(int domain, int type, int protocol);

//
// k_bind  – binds a KTP socket to src address and records dst address.
// Note: argument order is (dst, src) so the operations-thread can bind
//       the UDP socket to src and remember dst for later checks.
// Returns: 0 on success, -1 on failure.

int k_bind(int kfd,
           struct sockaddr_in *dst, socklen_t dst_len,
           struct sockaddr_in *src, socklen_t src_len);

//
// k_sendto  – copies one message into the send buffer.
// Actual UDP transmission is done asynchronously by the S-thread.
// Returns: bytes copied on success, -1 on failure.
// errno set: ENOTBOUND, ENOSPACE, EINVALID.

ssize_t k_sendto(int kfd, const char *buf, int len, int flags,
                 struct sockaddr_in *dst, socklen_t dst_len);

//
// k_recvfrom  – reads the oldest message from the receive buffer.
// Returns: bytes copied on success, -1 if buffer empty.
// errno set: ENOMESSAGE, ENOTBOUND, EINVALID.

ssize_t k_recvfrom(int kfd, char *buf, int len, int flags,
                   struct sockaddr_in *src, socklen_t src_len);

//
// k_close  – drains the send buffer then closes the socket.
// Returns: 0 on success, -1 on failure.

int k_close(int kfd);

//
// dropMessage  – simulates an unreliable link.
// Returns 1 (drop) with probability p, 0 (keep) otherwise.
// Called inside the R-thread after every recvfrom().
// DO NOT remove this call before submission.

int dropMessage(float p);

#endif // KSOCKET_H