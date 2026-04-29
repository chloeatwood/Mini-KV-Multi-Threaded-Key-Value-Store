/*
 * kv.h -- Mini-KV server: shared declarations
 *
 * Project 2, CprE 3080, Spring 2026
 *
 * You may modify this file. It is provided as a starting point, not a rigid
 * interface. If your design benefits from additional fields or types, add them.
 */
#ifndef KV_H
#define KV_H
#define _POSIX_C_SOURCE 200809L

#include <stddef.h>
#include <stdint.h>
#include <time.h>
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <pthread.h>

/* -------- Protocol constants (do NOT change) ---------------------------- */
#define MAX_KEY_LEN    256
#define MAX_VAL_LEN    256
#define MAX_LINE_LEN   (MAX_KEY_LEN + MAX_VAL_LEN + 64)  /* + command + ttl */

/* Response strings. Each response is one line ending in '\n'. */
#define RESP_OK        "OK\n"
#define RESP_BYE       "BYE\n"
#define RESP_NOTFOUND  "NOT_FOUND\n"
#define RESP_NOTEXIST  "ERROR Command Does Not Exist\n"

/* -------- Your types go here -------------------------------------------- */

/*
 * TODO (Stage 1): Define your hash-table entry and bucket types.
 *
 * TODO (Stage 2): Define your work-queue type (bounded FIFO of int fds).
 *
 * TODO (Stage 3): Add an rwlock to your table type.
 *
 * TODO (Stage 4): Add expiration timestamp to entries; declare the sweeper
 *                 thread function.
 */

/* -------- Structs ------------------------------------------------------- */
/*Stats*/
typedef struct {
    int keys;
    int hits;
    int misses;
    int puts;
    int dels;
    int active_conns;
    time_t start_time;
} stats_t;

typedef struct kv_node {
    char *key;
    char *value;
    time_t *expiration_time;
    time_t *put_time;
    struct kv_node *next;
} kv_node_t;

typedef struct kv_table {
    kv_node_t **buckets;
    int num_buckets;
    pthread_rwlock_t *bucket_locks; //array of size num_buckets
} kv_table_t;

/* -------- Function prototypes you will likely want ---------------------- */



/* Protocol / connection handling (Stage 1) */
void handle_client(int conn_fd);        /* loop: read line, parse, reply */

/* Hash-table operations (Stage 1, made thread-safe in Stage 3) */
/*   Return 0 on success, -1 on not-found / error. */
/*   You design the full signatures -- these are just suggestions. */
/* int  kv_get(const char *key, char *out_val, size_t out_cap); */
/* int  kv_put(const char *key, const char *val, int ttl_seconds); */
/* int  kv_del(const char *key); */

int kv_put(kv_table_t *t, const char *key, const char *value, char *tll);
char *kv_get(kv_table_t *t, const char *key);
int kv_del(kv_table_t *t, const char *key);
void kv_free(kv_table_t *t);

#endif /* KV_H */
