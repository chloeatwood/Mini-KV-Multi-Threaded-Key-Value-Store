/*
 * kvserver.c -- Mini-KV server entry point
 *
 * Project 2, CprE 3080, Spring 2026
 *
 * Build: run `make` in this directory. See the provided Makefile.
 */

#include "kv.h"
#include "queue.h"
#include "wal.h"

/* -------- Globals ------------------------------------------------------- */

/* Set to 1 by SIGINT/SIGTERM handler to trigger clean shutdown */
static volatile sig_atomic_t g_shutdown = 0;

/* Server-wide statistics — protected by stats_lock */
static stats_t stats;

/* The shared hash table — accessed by all worker threads and the sweeper */
static kv_table_t *hashTable;

/* Bounded FIFO queue — main thread enqueues fds, workers dequeue them */
static queue_t fifoQueue;

/* Mutex protecting all fields of stats_t */
pthread_mutex_t stats_lock;

/*
 * sigint_handler - Signal handler for SIGINT and SIGTERM
 *
 * Sets g_shutdown to 1, which causes the accept loop and sweeper loop
 * to exit on their next iteration. Uses sig_atomic_t for async-signal safety.
 */
static void sigint_handler(int sig) {
    (void)sig;
    g_shutdown = 1;
}

/* -------- Socket helpers ------------------------------------------------ */

/*
 * make_listen_socket - Create and bind a TCP listening socket
 *
 * Creates a socket, sets SO_REUSEADDR so the port can be reused
 * immediately after restart, binds to the given port on all interfaces,
 * and calls listen with a backlog of 64.
 *
 * Returns the file descriptor on success, or -1 on any error.
 */
static int make_listen_socket(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket");
        return -1;
    }
    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt");
        close(fd);
        return -1;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons((uint16_t)port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(fd);
        return -1;
    }
    if (listen(fd, 64) < 0) {
        perror("listen");
        close(fd);
        return -1;
    }
    return fd;
}

/* -------- Usage --------------------------------------------------------- */

static void usage(const char *prog) {
    fprintf(stderr,
        "usage: %s <port> <num_workers> <num_buckets> [sweeper_interval_ms]\n"
        "   port                TCP port to listen on (1-65535)\n"
        "   num_workers         number of worker threads (>=1)\n"
        "   num_buckets         hash-table bucket count (>=1)\n"
        "   sweeper_interval_ms default 500\n",
        prog);
}

/* -------- Worker thread ------------------------------------------------- */

/*
 * workerFunction - Entry point for each worker thread
 *
 * Loops forever dequeuing connection fds from the shared work queue.
 * A dequeued value of -1 is the shutdown sentinel — the thread exits cleanly.
 *
 * For each real connection fd, increments active_conns, handles the client
 * to completion, decrements active_conns, then closes the fd.
 */
void *workerFunction(void *arg){
    (void)arg;

    while (1){
        /* Block until a connection fd (or shutdown sentinel) is available */
        int conn_fd = dequeue(&fifoQueue);

        /* -1 is the shutdown sentinel enqueued by main after g_shutdown is set */
        if(conn_fd == -1){
            break;
        }

        pthread_mutex_lock(&stats_lock);
        stats.active_conns++;
        pthread_mutex_unlock(&stats_lock);

        /* Serve this client to completion (handles all commands until QUIT/disconnect) */
        handle_client(conn_fd);

        pthread_mutex_lock(&stats_lock);
        stats.active_conns--;
        pthread_mutex_unlock(&stats_lock);

        close(conn_fd);
    }

    return NULL;
}

/* -------- Sweeper thread ------------------------------------------------ */

/*
 * sweeper_thread_function - Background TTL expiration thread
 *
 * Wakes up every interval_ms milliseconds and scans the hash table for
 * expired entries. Processes one bucket at a time, holding only that
 * bucket's write lock during each scan — this keeps the freeze window
 * small and allows workers to serve other buckets concurrently.
 *
 * Checks g_shutdown after each sleep so it exits promptly on Ctrl-C.
 * The extra check after nanosleep avoids a full sweep pass on shutdown.
 */
void *sweeper_thread_function(void *arg) {
    int interval_ms = *(int *)arg;
    
    while (!g_shutdown) {
        /* Sleep for the configured interval before each sweep pass */
        struct timespec ts = { 
            interval_ms / 1000,               /* whole seconds */
            (interval_ms % 1000) * 1000000L   /* remaining nanoseconds */
        };
        nanosleep(&ts, NULL);

        /* Re-check shutdown after waking — avoids unnecessary sweep on exit */
        if(g_shutdown){
            break;
        }

        /* Scan one bucket at a time, releasing the lock between buckets.
         * This means the sweep is not atomic across the whole table, but
         * it prevents workers from stalling for the entire sweep duration. */
        for (int i = 0; i < hashTable->num_buckets; i++) {

            /* Acquire write lock for this bucket only */
            pthread_rwlock_wrlock(&hashTable->bucket_locks[i]);

            kv_node_t *current = hashTable->buckets[i];
            kv_node_t *prev = NULL;
            time_t now = time(NULL);

            while (current) {
                kv_node_t *next = current->next;  /* save next before possible free */

                /* expiration_time == 0 means no TTL was set — never expires */
                if (current->expiration_time != 0 && current->expiration_time <= now) {
                    /* Unlink the expired node from the chain */
                    if (prev == NULL)
                        hashTable->buckets[i] = next;
                    else
                        prev->next = next;

                    free(current->key);
                    free(current->value);
                    free(current);

                    /* Decrement key count — sweeper deletions still affect stats */
                    pthread_mutex_lock(&stats_lock);
                    stats.keys--;
                    pthread_mutex_unlock(&stats_lock);

                    /* prev stays the same — it still points to the last live node */
                } else {
                    prev = current;
                }
                current = next;
            }

            /* Release this bucket's lock before moving to the next */
            pthread_rwlock_unlock(&hashTable->bucket_locks[i]);
        }
    }
    return NULL;
}

/* -------- Client connection handler ------------------------------------- */

/*
 * handle_client - Serve a single client connection to completion
 *
 * Reads commands line by line from conn_fd and dispatches to the
 * appropriate hash table operation. Continues until the client sends
 * QUIT, closes the connection, or a read error occurs.
 *
 * Supported commands: GET, PUT, DEL, STATS, QUIT.
 * Any unrecognized command receives a RESP_NOTEXIST response.
 */
void handle_client(int conn_fd){
    char buffer[MAX_LINE_LEN];

    while(1){
        int n = read(conn_fd, buffer, sizeof(buffer) - 1);

        /* n == 0 means client closed connection; n < 0 means error */
        if(n <= 0){
            printf("Client Disconnected\n");
            break;
        }

        /* Null-terminate and strip trailing newline/carriage-return */
        if(n > 0){
            buffer[n] = '\0';
            buffer[strcspn(buffer, "\r\n")] = 0;
        }

        /* Tokenize the command line — strtok_r is thread-safe */
        char *saveptr;
        char *cmd = strtok_r(buffer, " ", &saveptr);

        if(!cmd){
            continue;
        }

        if(strcmp(cmd, "QUIT") == 0){
            /* Client requested clean disconnect */
            write(conn_fd, RESP_BYE, strlen(RESP_BYE));
            break;

        }else if(strncmp(cmd, "PUT", strlen("PUT")) == 0){
            /* PUT <key> <value> [ttl]
             * Inserts or updates a key. TTL is optional — omitting it means
             * the entry never expires. Appends to WAL before responding. */

            char *key   = strtok_r(NULL, " ", &saveptr);
            char *value = strtok_r(NULL, " ", &saveptr);
            char *ttl   = strtok_r(NULL, " ", &saveptr);

            if(!key || !value){
                write(conn_fd, "ERROR: Malformed PUT\n", 21);
                continue;
            }

            /* ttl remains NULL if not provided — kv_put treats NULL as no expiration */

            /* Capture put timestamp before inserting, for WAL replay accuracy */
            time_t now = time(NULL);
            int ttl_int = ttl ? atoi(ttl) : 0;

            int result = kv_put(hashTable, key, value, ttl);

            if(result == 1){
                /* New key inserted — log to WAL, then update stats */
                wal_append_put(key, value, ttl_int, now);
                pthread_mutex_lock(&stats_lock);
                stats.keys++;
                stats.puts++;
                pthread_mutex_unlock(&stats_lock);
                write(conn_fd, RESP_OK, strlen(RESP_OK));
            }else if(result == 0){
                /* Existing key updated — log to WAL, increment puts only */
                wal_append_put(key, value, ttl_int, now);
                pthread_mutex_lock(&stats_lock);
                stats.puts++;
                pthread_mutex_unlock(&stats_lock);
                write(conn_fd, RESP_OK, strlen(RESP_OK));
            }else{
                /* Allocation error in kv_put */
                write(conn_fd, "PUT DID NOT WORK... WHAT NOW\n", 29);
            }

        }else if(strncmp(cmd, "GET", strlen("GET")) == 0){
            /* GET <key>
             * Returns VALUE <value> if found and not expired,
             * or NOT_FOUND otherwise. Expired keys are lazily deleted. */

            char *key = strtok_r(NULL, " ", &saveptr);

            if(!key){
                write(conn_fd, "ERROR: Malformed GET\n", 22);
                continue;
            }

            char *value = kv_get(hashTable, key);

            if(value){
                char response[512];
                snprintf(response, sizeof(response), "VALUE %s\n", value);
                free(value);  /* kv_get returns a heap-allocated copy */
                pthread_mutex_lock(&stats_lock);
                stats.hits++;
                pthread_mutex_unlock(&stats_lock);
                write(conn_fd, response, strlen(response));
            }else{
                pthread_mutex_lock(&stats_lock);
                stats.misses++;
                pthread_mutex_unlock(&stats_lock);
                write(conn_fd, RESP_NOTFOUND, strlen(RESP_NOTFOUND));
            }

        }else if(strncmp(cmd, "DEL", strlen("DEL")) == 0){
            /* DEL <key>
             * Removes the key if it exists. Appends to WAL on success. */

            char *key = strtok_r(NULL, " ", &saveptr);

            if(!key){
                write(conn_fd, "ERROR: Malformed DEL\n", 22);
                continue;
            }

            if(kv_del(hashTable, key) == 0){
                /* Key found and deleted — log to WAL, update stats */
                wal_append_del(key);
                pthread_mutex_lock(&stats_lock);
                stats.dels++;
                stats.keys--;
                pthread_mutex_unlock(&stats_lock);
                write(conn_fd, RESP_OK, strlen(RESP_OK));
            }else{
                write(conn_fd, RESP_NOTFOUND, strlen(RESP_NOTFOUND));
            }

        }else if(strcmp(cmd, "STATS") == 0){
            /* STATS
             * Returns a snapshot of all server statistics. All fields are
             * read under the stats_lock to get a consistent snapshot. */

            time_t currentTime = time(NULL);
            int uptime = (int)(currentTime - stats.start_time);

            char response[512];
            int keys, hits, misses, puts, dels, active;

            /* Snapshot all stats atomically under the lock */
            pthread_mutex_lock(&stats_lock);
            keys   = stats.keys;
            hits   = stats.hits;
            misses = stats.misses;
            puts   = stats.puts;
            dels   = stats.dels;
            active = stats.active_conns;
            pthread_mutex_unlock(&stats_lock);

            snprintf(response, sizeof(response),
                "STATS keys=%d hits=%d misses=%d puts=%d dels=%d active_conns=%d uptime_s=%d\n",
                keys, hits, misses, puts, dels, active, uptime
            );

            write(conn_fd, response, strlen(response));

        }else{
            /* Unrecognized command */
            write(conn_fd, RESP_NOTEXIST, strlen(RESP_NOTEXIST));
        }

        /* Clear buffer before next read to avoid stale data bleed-through */
        memset(buffer, '\0', sizeof(buffer));
    }

    return;
}

/* -------- Main ---------------------------------------------------------- */

int main(int argc, char **argv) {
    if (argc < 4 || argc > 5) {
        usage(argv[0]);
        return 1;
    }
    int port        = atoi(argv[1]);
    int num_workers = atoi(argv[2]);
    int num_buckets = atoi(argv[3]);
    int sweeper_ms  = (argc == 5) ? atoi(argv[4]) : 500;

    /* --- Initialize hash table with per-bucket rwlocks --- */
    hashTable = malloc(sizeof(kv_table_t));
    hashTable->num_buckets  = num_buckets;
    hashTable->buckets      = calloc(num_buckets, sizeof(kv_node_t *));
    hashTable->bucket_locks = malloc(num_buckets * sizeof(pthread_rwlock_t));
    for (int i = 0; i < num_buckets; i++)
        pthread_rwlock_init(&hashTable->bucket_locks[i], NULL);

    /* --- Initialize statistics counters --- */
    stats.keys        = 0;
    stats.hits        = 0;
    stats.misses      = 0;
    stats.puts        = 0;
    stats.dels        = 0;
    stats.active_conns = 0;
    stats.start_time  = time(NULL);

    pthread_mutex_init(&stats_lock, NULL);

    /* --- Initialize the bounded work queue (capacity = 2 * num_workers) --- */
    InitializeQueue(&fifoQueue, 2 * num_workers);

    /* --- WAL: replay existing log to rebuild state after a restart --- */
    const char *wal_path = "kv.wal";

    /* wal_replay inserts all non-expired entries from the log into hashTable */
    if (wal_replay(wal_path, hashTable) < 0) {
        fprintf(stderr, "Failed to replay WAL\n");
        return 1;
    }

    /* Count replayed keys so stats.keys reflects the recovered state */
    int count = 0;
    for (int i = 0; i < hashTable->num_buckets; i++) {
        kv_node_t *cur = hashTable->buckets[i];
        while (cur) {
            count++;
            cur = cur->next;
        }
    }
    stats.keys = count;

    /* Open WAL in append mode for new operations going forward */
    if (wal_open(wal_path) < 0) {
        fprintf(stderr, "Failed to open WAL\n");
        return 1;
    }

    /* Validate arguments after WAL setup so we don't open files needlessly */
    if (port <= 0 || port > 65535 || num_workers < 1 ||
        num_buckets < 1 || sweeper_ms <= 0) {
        usage(argv[0]);
        return 1;
    }

    /* --- Install signal handlers for clean shutdown --- */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigint_handler;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    /* Ignore SIGPIPE so writes to closed sockets return EPIPE instead of
     * killing the server process */
    signal(SIGPIPE, SIG_IGN);

    /* --- Create listening socket --- */
    int listen_fd = make_listen_socket(port);
    if (listen_fd < 0) return 1;

    fprintf(stderr,
        "kvserver: listening on port %d "
        "(workers=%d, buckets=%d, sweeper=%dms)\n",
        port, num_workers, num_buckets, sweeper_ms);

    /* --- Spawn worker thread pool --- */
    pthread_t workers[num_workers];
    for(int i = 0; i < num_workers; i++){
        if(pthread_create(&workers[i], NULL, workerFunction, NULL) != 0){
            perror("pthread_create worker");
            return 1;
        }
    }

    /* --- Spawn background TTL sweeper thread --- */
    pthread_t sweeper_thread;
    if(pthread_create(&sweeper_thread, NULL, sweeper_thread_function, &sweeper_ms) != 0){
        perror("pthread_create sweeper");
        return 1;
    }

    /* --- Accept loop: runs until SIGINT/SIGTERM sets g_shutdown --- */
    while(!g_shutdown){

        int conn = accept(listen_fd, NULL, NULL);
        if(conn < 0){
            if(errno == EINTR){
                /* Signal interrupted accept — check g_shutdown and loop */
                continue;
            }else{
                perror("accept");
                break;
            }
        }

        /* Hand the new connection fd to a worker via the bounded queue.
         * Blocks here if all workers are busy and the queue is full. */
        enqueue(&fifoQueue, conn);
    }

    /* --- Shutdown sequence --- */

    close(listen_fd);

    /* Send one shutdown sentinel (-1) per worker so each thread exits
     * its dequeue loop cleanly */
    for(int i = 0; i < num_workers; i++){
        enqueue(&fifoQueue, -1);
    }

    /* Wait for all workers to finish their current connections */
    for(int i = 0; i < num_workers; i++){
        pthread_join(workers[i], NULL);
    }

    /* Wait for the sweeper to exit its loop */
    pthread_join(sweeper_thread, NULL);

    /* Free all remaining hash table memory and destroy bucket locks */
    kv_free(hashTable);

    /* Destroy queue mutex/CVs and free the items array */
    queueFree(&fifoQueue);

    /* Flush and close the WAL file */
    wal_close();

    return 0;
}