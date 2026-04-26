//
// Mini Project 1 Submission
// Group Details:
// Member 1 Name  : Harshit Singhal
// Member 1 Roll  : 23CS10025
//
// CS39006 : Networks Laboratory | Spring 2025-26
// user2.c  — Receiver application
// Opens a KTP socket, receives data chunks from user1,
// and writes them to an output file.
// Stops when it sees the "DONE" sentinel from the sender.
// Usage:
//   ./user2 <outfile> [src_ip src_port dst_ip dst_port]
// Defaults: src 127.0.0.1:5001  dst 127.0.0.1:5000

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
    char  outfile[256] = "received_file.txt";
    char  src_ip[32]   = "127.0.0.1";
    char  dst_ip[32]   = "127.0.0.1";
    int   src_port     = 5001;
    int   dst_port     = 5000;

    if (argc == 2) {
        strncpy(outfile, argv[1], sizeof(outfile) - 1);
    } else if (argc == 4) {
        strncpy(outfile, argv[1], sizeof(outfile) - 1);
        src_port = atoi(argv[2]);
        dst_port = atoi(argv[3]);
    } else if (argc == 6) {
        strncpy(outfile, argv[1], sizeof(outfile) - 1);
        strncpy(src_ip,  argv[2], sizeof(src_ip)  - 1);
        src_port = atoi(argv[3]);
        strncpy(dst_ip,  argv[4], sizeof(dst_ip)  - 1);
        dst_port = atoi(argv[5]);
    } else if (argc != 1) {
        fprintf(stderr, "Usage: %s <outfile> [src_ip src_port dst_ip dst_port]\n",
                argv[0]);
        return 1;
    }

    srand((unsigned)time(NULL));

    // ---------- create KTP socket ---------- 
    int kfd = k_socket(AF_INET, SOCK_KTP, 0);
    if (kfd < 0) {
        k_perror("user2: k_socket");
        return 1;
    }
    printf("[user2] KTP socket %d created\n", kfd);

    // ---------- bind (note: src/dst are flipped vs user1) ---------- 
    struct sockaddr_in src_addr, dst_addr;
    fill_addr(&src_addr, src_ip, src_port);
    fill_addr(&dst_addr, dst_ip, dst_port);

    if (k_bind(kfd, &dst_addr, sizeof(dst_addr),
                    &src_addr, sizeof(src_addr)) < 0) {
        k_perror("user2: k_bind");
        return 1;
    }
    printf("[user2] Bound  src=%s:%d  dst=%s:%d\n",
           src_ip, src_port, dst_ip, dst_port);

    // ---------- open output file ---------- 
    FILE *fp = fopen(outfile, "w");
    if (!fp) {
        perror("user2: fopen");
        return 1;
    }
    printf("[user2] Waiting for data, saving to '%s' ...\n", outfile);

    // ---------- receive loop ---------- 
    char buf[MSG_SIZE];
    int  pkt_no    = 0;
    int  total_b   = 0;

    while (1) {
        ssize_t nb;

        // spin until a message is available 
        while ((nb = k_recvfrom(kfd, buf, MSG_SIZE, 0,
                                 &src_addr, sizeof(src_addr))) < 0) {
            if (k_errno != ENOMESSAGE) {
                k_perror("user2: k_recvfrom fatal");
                fclose(fp);
                return 1;
            }
            usleep(2*T);   // wait roughly one timeout period 
        }

        // check for end-of-transfer sentinel 
        if (nb >= 4 && strncmp(buf, "DONE", 4) == 0) {
            printf("[user2] DONE sentinel received.\n");
            // stay alive briefly so the sender gets its final ACK 
            usleep(T);
            break;
        }

        fwrite(buf, 1, (size_t)nb, fp);
        fflush(fp);
        pkt_no++;
        total_b += (int)nb;
        printf("[user2] packet %d received (%zd bytes, total %d)\n",
               pkt_no, nb, total_b);
    }

    fclose(fp);
    printf("[user2] File saved: '%s'  packets=%d  bytes=%d\n",
           outfile, pkt_no, total_b);

    // ---------- close ---------- 
    if (k_close(kfd) < 0)
        k_perror("user2: k_close");
    else
        printf("[user2] Socket closed cleanly.\n");

    return 0;
}