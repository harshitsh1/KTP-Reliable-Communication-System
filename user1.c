//
// Mini Project 1 Submission
// Group Details:
// Member 1 Name  : Harshit Singhal
// Member 1 Roll  : 23CS10025
//
// CS39006 : Networks Laboratory | Spring 2025-26
// user1.c  — Sender application
// Opens a KTP socket, reads a file in 512-byte chunks,
// and ships every chunk to user2 (the receiver).
// A special "DONE" sentinel is sent at the end so the
// receiver knows the transfer is complete.
// Usage:
//   ./user1 <filename> [src_ip src_port dst_ip dst_port]
// Defaults: src 127.0.0.1:5000  dst 127.0.0.1:5001
 

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <arpa/inet.h>
#include "ksocket.h"

static void fill_addr(struct sockaddr_in *a, const char *ip, int port)
{
    memset(a, 0, sizeof(*a));
    a->sin_family      = AF_INET;
    a->sin_port        = htons((uint16_t)port);
    a->sin_addr.s_addr = inet_addr(ip);
}

int main(int argc, char *argv[])
{
    // ---------- parse arguments ---------- 
    char  filename[256];
    char  src_ip[32]  = "127.0.0.1";
    char  dst_ip[32]  = "127.0.0.1";
    int   src_port    = 5000;
    int   dst_port    = 5001;

    if (argc == 2) {
        strncpy(filename, argv[1], sizeof(filename) - 1);
    } else if (argc == 4) {
        strncpy(filename, argv[1], sizeof(filename) - 1);
        src_port = atoi(argv[2]);
        dst_port = atoi(argv[3]);
    } else if (argc == 6) {
        strncpy(filename, argv[1], sizeof(filename) - 1);
        strncpy(src_ip,  argv[2], sizeof(src_ip)  - 1);
        src_port = atoi(argv[3]);
        strncpy(dst_ip,  argv[4], sizeof(dst_ip)  - 1);
        dst_port = atoi(argv[5]);
    } else {
        fprintf(stderr, "Usage: %s <file> [src_ip src_port dst_ip dst_port]\n",
                argv[0]);
        return 1;
    }

    srand((unsigned)time(NULL));

    // ---------- create KTP socket ---------- 
    int kfd = k_socket(AF_INET, SOCK_KTP, 0);
    if (kfd < 0) {
        k_perror("user1: k_socket");
        return 1;
    }
    printf("[user1] KTP socket %d created\n", kfd);

    // ---------- bind ---------- 
    struct sockaddr_in src_addr, dst_addr;
    fill_addr(&src_addr, src_ip, src_port);
    fill_addr(&dst_addr, dst_ip, dst_port);

    if (k_bind(kfd, &dst_addr, sizeof(dst_addr),
                    &src_addr, sizeof(src_addr)) < 0) {
        k_perror("user1: k_bind");
        return 1;
    }
    printf("[user1] Bound  src=%s:%d  dst=%s:%d\n",
           src_ip, src_port, dst_ip, dst_port);

    // ---------- open file ---------- 
    FILE *fp = fopen(filename, "r");
    if (!fp) {
        perror("user1: fopen");
        return 1;
    }

    // ---------- send file in MSG_SIZE chunks ---------- 
    char  buf[MSG_SIZE];
    int   pkt_no = 0;
    int   nb;

    printf("[user1] Starting transfer of '%s' ...\n", filename);

    while ((nb = (int)fread(buf, 1, MSG_SIZE, fp)) > 0) {
        // spin until there is space in the send buffer 
        while (k_sendto(kfd, buf, nb, 0,
                         &dst_addr, sizeof(dst_addr)) < 0) {
            if (k_errno != ENOSPACE) {
                k_perror("user1: k_sendto fatal");
                fclose(fp);
                return 1;
            }
            usleep(1000);   // back off briefly and retry 
        }
        pkt_no++;
        printf("[user1] packet %d sent (%d bytes)\n", pkt_no, nb);
    }
    fclose(fp);

    // ---------- send termination sentinel ---------- 
    const char *done = "DONE";
    while (k_sendto(kfd, done, (int)strlen(done) + 1, 0,
                     &dst_addr, sizeof(dst_addr)) < 0) {
        if (k_errno != ENOSPACE) {
            k_perror("user1: send DONE");
            break;
        }
        usleep(1000);
    }
    printf("[user1] DONE sentinel sent. Total packets: %d\n", pkt_no);

    // ---------- close ---------- 
    printf("[user1] Closing socket (waiting for ACKs) ...\n");
    if (k_close(kfd) < 0)
        k_perror("user1: k_close");
    else
        printf("[user1] Socket closed cleanly.\n");

    return 0;
}