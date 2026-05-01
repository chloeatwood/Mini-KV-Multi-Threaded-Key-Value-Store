/*
 * kvserver.c -- Mini-KV server entry point
 *
 * Project 2, CprE 3080, Spring 2026
 *
 * Starter scaffolding: this file gives you a working TCP listener and an
 * argument parser. Everything else -- accept loop, protocol, hash table,
 * thread pool, RW locking, TTL sweeper -- is yours to write.
 *
 * Build: run `make` in this directory. See the provided Makefile.
 */

#include "kv.h"
#include "queue.h"
#include "wal.h"

/* -------- Globals ------------------------------------------------------- */

static volatile sig_atomic_t g_shutdown = 0;
static stats_t stats;
static kv_table_t *hashTable;
static queue_t fifoQueue;
pthread_mutex_t stats_lock;

static void sigint_handler(int sig) {
    (void)sig;
    g_shutdown = 1;
}

/* -------- Socket helpers ------------------------------------------------ */

/* Create a listening TCP socket bound to the given port. Returns fd or -1. */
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

/* -------- Entry point --------------------------------------------------- */

static void usage(const char *prog) {
    fprintf(stderr,
        "usage: %s <port> <num_workers> <num_buckets> [sweeper_interval_ms]\n"
        "   port                TCP port to listen on (1-65535)\n"
        "   num_workers         number of worker threads (>=1)\n"
        "   num_buckets         hash-table bucket count (>=1)\n"
        "   sweeper_interval_ms default 500\n",
        prog);
}


void *workerFunction(void *arg){
    (void)arg;

    while (1){
        int conn_fd = dequeue(&fifoQueue);

        if(conn_fd == -1){
            break;
        }

        pthread_mutex_lock(&stats_lock);
        stats.active_conns++;
        pthread_mutex_unlock(&stats_lock);
        handle_client(conn_fd);
        pthread_mutex_lock(&stats_lock);
        stats.active_conns--;
        pthread_mutex_unlock(&stats_lock);
        close(conn_fd);
    }

    return NULL;
}

void *sweeper_thread_function(void *arg) {
    int interval_ms = *(int *)arg;
    
    while (!g_shutdown) {
        // Sleep first
        struct timespec ts = { 
            interval_ms / 1000, 
            (interval_ms % 1000) * 1000000L 
        };
        nanosleep(&ts, NULL);

        if(g_shutdown){
            break;
        }

        // Scan one bucket at a time, releasing lock between each
        for (int i = 0; i < hashTable->num_buckets; i++) {
            pthread_rwlock_wrlock(&hashTable->bucket_locks[i]);  // per-bucket lock

            kv_node_t *current = hashTable->buckets[i];
            kv_node_t *prev = NULL;
            time_t now = time(NULL);

            while (current) {
                kv_node_t *next = current->next;
                if (current->expiration_time != 0 && current->expiration_time <= now) {
                    if (prev == NULL)
                        hashTable->buckets[i] = next;
                    else
                        prev->next = next;

                    free(current->key);
                    free(current->value);
                    free(current);

                    pthread_mutex_lock(&stats_lock);
                    stats.keys--;
                    pthread_mutex_unlock(&stats_lock);
                } else {
                    prev = current;
                }
                current = next;
            }

            pthread_rwlock_unlock(&hashTable->bucket_locks[i]);
        }
    }
    return NULL;
}

/* -------- Handling the Client Connection --------------------------------- */

void handle_client(int conn_fd){
    char buffer[MAX_LINE_LEN];

    while(1){
        int n = read(conn_fd, buffer, sizeof(buffer) - 1);

        if(n <= 0){
            printf("Client Disconnected\n");
            break;
        }


        if( n > 0){
            buffer[n] = '\0';
            buffer[strcspn(buffer, "\r\n")] = 0;
            //printf("Client says: %s\n", buffer);
        }

        char *saveptr;
        char *cmd = strtok_r(buffer, " ", &saveptr);

        if(!cmd){
            continue;
        }

        if(strcmp(cmd, "QUIT") == 0){
            //Send back to client BYE
            write(conn_fd, RESP_BYE, strlen(RESP_BYE));
            break;
        }else if(strncmp(cmd, "PUT", strlen("PUT")) == 0){
            //Send back to client OK on successor NOT_FOUND on failure
            //printf("Client says PUT\n");

            //Write Functionality
            
            char *key = strtok_r(NULL, " ", &saveptr);
            char *value = strtok_r(NULL, " ", &saveptr);
            char *ttl = strtok_r(NULL, " ", &saveptr);

            //printf("TTL: %s\n", ttl);

            if(!key || !value){
                write(conn_fd, "ERROR: Malformed PUT\n", 21);
                continue;
            }

            if(!ttl){
                ttl = NULL;
            }

            time_t now = time(NULL);
            int ttl_int = ttl ? atoi(ttl) : 0;

            int result = kv_put(hashTable, key, value, ttl);

            if(result == 1){
                wal_append_put(key, value, ttl_int, now);
                //new key inserted so increment keys and puts
                pthread_mutex_lock(&stats_lock);
                stats.keys++;
                stats.puts++;
                pthread_mutex_unlock(&stats_lock);
                write(conn_fd, RESP_OK, strlen(RESP_OK));
            }else if(result == 0){
                wal_append_put(key, value, ttl_int, now);
                //Updated already existing key so only increment puts
                pthread_mutex_lock(&stats_lock);
                stats.puts++;
                pthread_mutex_unlock(&stats_lock);
                write(conn_fd, RESP_OK, strlen(RESP_OK));
            }else{
                //Twas an error. Don't increment anything
                write(conn_fd, "PUT DID NOT WORK... WHAT NOW\n", 29);
            }
            
        }else if(strncmp(cmd, "GET", strlen("GET")) == 0){
            //Send back to client VALUE ...
            //Send back to client NOT_FOUND on failure
            //printf("Client says GET: \n");

            //READ functionality

            char *key = strtok_r(NULL, " ", &saveptr);

            if(!key){
                write(conn_fd, "ERROR: Malformed GET\n", 22);
                continue;
            }

            char *value = kv_get(hashTable, key);

            if(value){
                char response[512];
                snprintf(response, sizeof(response), "VALUE %s\n", value);
                free(value);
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
            //Send back to client OK or NOT_FOUND
            //printf("Client says DEL: \n");


            //WRITE functionality

            char *key = strtok_r(NULL, " ", &saveptr);

            if(!key){
                write(conn_fd, "ERROR: Malformed DEL\n", 22);
                continue;
            }

            if(kv_del(hashTable, key) == 0){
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
            //Send back to client STATS key=2 hits=1 misses=1 puts=2...
            //printf("Client says STATS: \n");

            //MUST UPDATE MULTI-THREAD SAFE

            time_t currentTime = time(NULL);
            int uptime = (int)(currentTime - stats.start_time);

            char response[512];

            int keys, hits, misses, puts, dels, active;

            pthread_mutex_lock(&stats_lock);
            keys = stats.keys;
            hits = stats.hits;
            misses = stats.misses;
            puts = stats.puts;
            dels = stats.dels;
            active = stats.active_conns;
            pthread_mutex_unlock(&stats_lock);

            snprintf(response, sizeof(response),
                "STATS keys=%d hits=%d misses=%d puts=%d dels=%d active_conns=%d uptime_s=%d\n",
                keys, hits, misses, puts, dels, active, uptime
            );

            write(conn_fd, response, strlen(response));
        }else{
            write(conn_fd, RESP_NOTEXIST, strlen(RESP_NOTEXIST));
        }

        memset(buffer, '\0', sizeof(buffer));
    }

    return;
}

int main(int argc, char **argv) {
    if (argc < 4 || argc > 5) {
        usage(argv[0]);
        return 1;
    }
    int port         = atoi(argv[1]);
    int num_workers  = atoi(argv[2]);
    int num_buckets  = atoi(argv[3]);
    int sweeper_ms   = (argc == 5) ? atoi(argv[4]) : 500;

    //Initializing Hash Table
    hashTable = malloc(sizeof(kv_table_t));
    hashTable->num_buckets = num_buckets;
    hashTable->buckets = calloc(num_buckets, sizeof(kv_node_t *));
    hashTable->bucket_locks = malloc(num_buckets * sizeof(pthread_rwlock_t));
    for (int i = 0; i < num_buckets; i++)
        pthread_rwlock_init(&hashTable->bucket_locks[i], NULL);

    //Initializing STATS
    stats.keys = 0;
    stats.hits = 0;
    stats.misses = 0;
    stats.puts = 0;
    stats.dels = 0;
    stats.active_conns = 0;
    stats.start_time = time(NULL);

    //STATS lock
    pthread_mutex_init(&stats_lock, NULL);

    //Initialize Queue
    InitializeQueue(&fifoQueue, 2 * num_workers);

    //Initialize WAL
    const char *wal_path = "kv.wal";

    /* Replay existing log to rebuild state */
    if (wal_replay(wal_path, hashTable) < 0) {
        fprintf(stderr, "Failed to replay WAL\n");
        return 1;
    }

    int count = 0;
    for (int i = 0; i < hashTable->num_buckets; i++) {
        kv_node_t *cur = hashTable->buckets[i];
        while (cur) {
            count++;
            cur = cur->next;
        }
    }
    stats.keys = count;

    /* Open WAL for appending */
    if (wal_open(wal_path) < 0) {
        fprintf(stderr, "Failed to open WAL\n");
        return 1;
    }

    if (port <= 0 || port > 65535 || num_workers < 1 ||
        num_buckets < 1 || sweeper_ms <= 0) {
        usage(argv[0]);
        return 1;
    }

    /* Install Ctrl-C handler for clean shutdown. */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigint_handler;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    /* Ignore SIGPIPE: writes to closed sockets should fail with EPIPE, not
     * kill the server. */
    signal(SIGPIPE, SIG_IGN);

    int listen_fd = make_listen_socket(port);
    if (listen_fd < 0) return 1;

    fprintf(stderr,
        "kvserver: listening on port %d "
        "(workers=%d, buckets=%d, sweeper=%dms)\n",
        port, num_workers, num_buckets, sweeper_ms);


    pthread_t workers[num_workers];
    for(int i = 0; i < num_workers; i++){
        //create thread
        if(pthread_create(&workers[i], NULL, workerFunction, NULL) != 0){
            printf("pthread create\n");
            return 1;
        }

    }

    pthread_t sweeper_thread;
    if(pthread_create(&sweeper_thread, NULL, sweeper_thread_function, &sweeper_ms) != 0){
        printf("sweeper thread creation failed\n");
        return 1;
    }

    /* ================================================================
     *
     * TODO (Stage 2): Initialize work queue + spawn worker threads.
     *                 The accept loop now enqueues conn fds instead of
     *                 calling handle_client directly.
     *
     * TODO (Stage 3): Initialize the hash table's rwlock before the accept
     *                 loop starts.
     *
     * TODO (Stage 4): Spawn the sweeper thread; join it on shutdown.
     *
     * TODO (shutdown): drain queue, join all threads, free everything.
     * ================================================================ */

     //TODO: (Stage 1): Sequential accept loop
     while(!g_shutdown){

        printf("At start of while loop\n");

        int conn = accept(listen_fd, NULL, NULL);
        if(conn < 0){
            if(errno == EINTR){
                printf("Ctrl - C Detected. Exiting \n");
                continue;
            }else{
                perror("Error - accept\n");
                break;
            }
        }       

        if(conn >= 0){
            printf("Client is connected, enqueing fd=%d\n", conn);
            enqueue(&fifoQueue, conn);                                              
            //stats.active_conns++;
            //enqueue(&fifoQueue, conn);
            //stats.active_conns--;
            //close(conn);
            //enqueue(&fifoQueue, conn);
            //printf("Client is disconnected\n");
        }

        printf("Restarting loop\n");
     }

    close(listen_fd);

    for(int i = 0 ; i < num_workers; i++){
        enqueue(&fifoQueue, -1);
    }

    for(int i = 0; i < num_workers; i++){
        pthread_join(workers[i], NULL);
    }

    pthread_join(sweeper_thread, NULL);

    kv_free(hashTable);
    queueFree(&fifoQueue);

    wal_close();

    return 0;
}
