#ifndef WAL_H
#define WAL_H

#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <fcntl.h>
#include <unistd.h>
#include <pthread.h>
#include "kv.h"

#define WAL_FILE "kv.log"

/* Log file descriptor and its protecting mutex.
 * Declared extern so kvserver.c can define them. */
extern int            wal_fd;
extern pthread_mutex_t wal_lock;

/*
 * wal_open  -- open (or create) the log file for appending.
 *              Call once in main() before spawning threads.
 *              Returns 0 on success, -1 on error.
 */
int wal_open(const char *path);

/*
 * wal_append_put -- append a PUT record to the log.
 *                   put_time is the time() value used for expiration_time.
 *                   ttl == 0 means no expiration.
 */
void wal_append_put(const char *key, const char *value, int ttl, time_t put_time);

/*
 * wal_append_del -- append a DEL record to the log.
 */
void wal_append_del(const char *key);

/*
 * wal_replay -- read the log from the beginning and reconstruct the hash
 *               table.  Expired TTL entries are silently dropped.
 *               Call once in main() BEFORE spawning any threads.
 *               Returns number of entries replayed (>= 0), or -1 on error.
 */
int wal_replay(const char *path, kv_table_t *t);

/*
 * wal_close -- flush and close the log file.
 *              Call during shutdown after all threads have been joined.
 */
void wal_close(void);

#endif /* WAL_H */