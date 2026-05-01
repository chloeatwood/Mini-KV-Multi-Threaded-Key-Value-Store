/*
 * bench_client.c -- Mini-KV concurrent benchmark client
 *
 * Project 2, CprE 3080, Spring 2026
 *
 * YOU write this file. The scaffolding here is intentionally minimal:
 * an argument parser and nothing else. Your job is to fill in the rest.
 *
 * Usage:
 *   ./bench_client <host> <port> <num_clients> <ops_per_client> <read_pct>
 *
 * Requirements (from the spec):
 *   - Spawn <num_clients> threads.
 *   - Each thread opens its own TCP connection to <host>:<port>.
 *   - Each thread issues <ops_per_client> operations.
 *   - <read_pct> percent of ops are GETs; the rest are PUTs.
 *   - Keys drawn from a small pool (~1000 keys) so GETs actually hit.
 *   - Report total wall-clock time and overall throughput (ops/sec).
 *
 * Hints:
 *   - Use clock_gettime(CLOCK_MONOTONIC, ...) to measure elapsed time.
 *   - Each thread needs its own rand_r() seed to avoid serialization on
 *     the global rand() lock.
 *   - Read the server's reply line-by-line; don't assume one TCP packet
 *     per command.
 */

#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h> 
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>
 
#define KEY_POOL_SIZE 1000
#define MAX_LINE      512



typedef struct {
    const char *host;
    int         port;
    int         ops_per_client;
    int         read_pct;
    /* per-thread results */
    long        ops_completed;
    long        errors;
} thread_arg_t;


static int connect_to_server(const char *host, int port) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%d", port);
 
    struct addrinfo hints, *res, *rp;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family   = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
 
    if (getaddrinfo(host, port_str, &hints, &res) != 0) {
        perror("getaddrinfo");
        return -1;
    }
 
    int fd = -1;
    for (rp = res; rp != NULL; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;  /* -1 on failure */
}


static int read_line(int fd, char *buf, int len) {
    int total = 0;
    while (total < len - 1) {
        char c;
        int n = read(fd, &c, 1);
        if (n <= 0) return n;
        buf[total++] = c;
        if (c == '\n') break;
    }
    buf[total] = '\0';
    return total;
}


static void *worker(void *arg) {
    thread_arg_t *a = (thread_arg_t *)arg;
 
    int fd = connect_to_server(a->host, a->port);
    if (fd < 0) {
        fprintf(stderr, "worker: failed to connect\n");
        a->errors = a->ops_per_client;
        return NULL;
    }
 
    /* Each thread gets its own RNG seed to avoid lock contention on rand() */
    unsigned int seed = (unsigned int)(pthread_self() ^ (uintptr_t)time(NULL));
 
    char cmd[MAX_LINE];
    char reply[MAX_LINE];
 
    for (int i = 0; i < a->ops_per_client; i++) {
        /* Pick a key from the pool */
        int key_id = rand_r(&seed) % KEY_POOL_SIZE;
 
        int is_read = (rand_r(&seed) % 100) < a->read_pct;
 
        int n;
        if (is_read) {
            n = snprintf(cmd, sizeof(cmd), "GET key%d\n", key_id);
        } else {
            n = snprintf(cmd, sizeof(cmd), "PUT key%d val%d 60\n", key_id, key_id);
        }
 
        /* Send command */
        if (write(fd, cmd, n) != n) {
            a->errors++;
            continue;
        }
 
        /* Read one reply line */
        if (read_line(fd, reply, sizeof(reply)) <= 0) {
            a->errors++;
            continue;
        }
 
        a->ops_completed++;
    }
 
    /* Politely close the connection */
    write(fd, "QUIT\n", 5);
    read_line(fd, reply, sizeof(reply));
    close(fd);
 
    return NULL;
}


static void usage(const char *prog) {
    fprintf(stderr,
        "usage: %s <host> <port> <num_clients> <ops_per_client> <read_pct>\n"
        "  host            server hostname or IP\n"
        "  port            server TCP port\n"
        "  num_clients     number of concurrent client threads\n"
        "  ops_per_client  operations each thread issues\n"
        "  read_pct        percentage of ops that are GETs (0-100)\n",
        prog);
}


int main(int argc, char **argv) {
    if (argc != 6) { usage(argv[0]); return 1; }
 
    const char *host   = argv[1];
    int port           = atoi(argv[2]);
    int num_clients    = atoi(argv[3]);
    int ops_per_client = atoi(argv[4]);
    int read_pct       = atoi(argv[5]);
 
    if (port <= 0 || num_clients < 1 || ops_per_client < 1 ||
        read_pct < 0 || read_pct > 100) {
        usage(argv[0]);
        return 1;
    }
 
    printf("bench_client: host=%s port=%d clients=%d ops_each=%d read_pct=%d%%\n",
           host, port, num_clients, ops_per_client, read_pct);
 
    /* Allocate per-thread args */
    thread_arg_t *args = calloc(num_clients, sizeof(thread_arg_t));
    pthread_t    *tids = calloc(num_clients, sizeof(pthread_t));
    if (!args || !tids) { perror("calloc"); return 1; }
 
    for (int i = 0; i < num_clients; i++) {
        args[i].host           = host;
        args[i].port           = port;
        args[i].ops_per_client = ops_per_client;
        args[i].read_pct       = read_pct;
        args[i].ops_completed  = 0;
        args[i].errors         = 0;
    }
 
    /* ---- Start timer ---- */
    struct timespec t_start, t_end;
    clock_gettime(CLOCK_MONOTONIC, &t_start);
 
    /* Spawn threads */
    for (int i = 0; i < num_clients; i++) {
        if (pthread_create(&tids[i], NULL, worker, &args[i]) != 0) {
            perror("pthread_create");
            return 1;
        }
    }
 
    /* Join threads */
    for (int i = 0; i < num_clients; i++)
        pthread_join(tids[i], NULL);
 
    /* ---- Stop timer ---- */
    clock_gettime(CLOCK_MONOTONIC, &t_end);
 
    double elapsed = (t_end.tv_sec  - t_start.tv_sec) +
                     (t_end.tv_nsec - t_start.tv_nsec) / 1e9;
 
    /* Aggregate results */
    long total_ops    = 0;
    long total_errors = 0;
    for (int i = 0; i < num_clients; i++) {
        total_ops    += args[i].ops_completed;
        total_errors += args[i].errors;
    }
 
    double throughput = total_ops / elapsed;
 
    printf("-------- Results --------\n");
    printf("Total ops completed : %ld\n", total_ops);
    printf("Total errors        : %ld\n", total_errors);
    printf("Elapsed time        : %.3f s\n", elapsed);
    printf("Throughput          : %.0f ops/sec\n", throughput);
 
    free(args);
    free(tids);

    return 0;
}
