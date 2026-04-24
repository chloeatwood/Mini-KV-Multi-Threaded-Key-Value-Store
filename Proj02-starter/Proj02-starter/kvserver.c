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

#include "kv.h"

/* -------- Globals ------------------------------------------------------- */

static volatile sig_atomic_t g_shutdown = 0;
static stats_t stats;
static kv_table_t *hashTable;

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

void kv_free(kv_table_t *t){
    for(int i = 0; i < t->num_buckets; i++){
        kv_node_t *current = t->buckets[i];
        while(current){
            kv_node_t *tmp = current;
            current = current->next;
            free(tmp->key);
            free(tmp->value);
            free(tmp);
        }
    }

    free(t->buckets);
    free(t);
}

/* -------- Hash Table Functionalities ---------------------------- */

/*Hash Function*/
unsigned long hashFunc(const char *str){
    unsigned long hash = 5381;
    int c;

    while((c = *str++)){
        hash = ((hash << 5) + hash) + c;
    }

    return hash;
}

/**
 *Put function
 * Return 1 if new key added
 * Return 0 is key updated
 * Return -1 upon error
 */
int kv_put(kv_table_t *t, const char *key, const char *value){
    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;
    kv_node_t *current = t->buckets[index];

    //Check if key exists
    while(current){
        if(strcmp(current->key, key) == 0){
            free(current->value);
            current->value = strdup(value);
            return 0;
        }

        current = current->next;
    }

    //If key does not already exists
    kv_node_t *node = malloc(sizeof(kv_node_t));
    //Error occured
    if(!node){
        return -1;
    }

    node->key = strdup(key);
    node->value = strdup(value);

    //ERROR check
    if(!node->key || !node->value){
        free(node->key);
        free(node->value);
        free(node);
        return -1;
    }

    node->next = t->buckets[index];
    t->buckets[index] = node;

    return 1;
}

/*Get function*/
char *kv_get(kv_table_t *t, const char *key){
    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;
    kv_node_t *current = t->buckets[index];

    while(current){
        if(strcmp(current->key, key) == 0){
            return current->value;
        }
        current = current->next;
    }

    return NULL;
   
}

/*delete function*/
int kv_del(kv_table_t *t, const char *key){
    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;
    kv_node_t *current = t->buckets[index];
    kv_node_t *prev = NULL;

    while(current){
        if(strcmp(current->key, key) == 0){
            //If head
            if(prev == NULL){
                t->buckets[index] = current->next;
            }

            //If not head
            else{
                prev->next = current->next;
            }

            free(current->key);
            free(current->value);
            free(current);
            return 0;
        }
        prev = current;
        current = current ->next;

    }

    return -1;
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

        char *cmd = strtok(buffer, " ");

        if(!cmd){
            continue;
        }

        if(strcmp(cmd, "QUIT") == 0){
            //Send back to client BYE
            break;
        }else if(strncmp(cmd, "PUT", strlen("PUT")) == 0){
            //Send back to client OK on successor NOT_FOUND on failure
            //printf("Client says PUT\n");
            
            char *key = strtok(NULL, " ");
            char *value = strtok(NULL, " ");

            if(!key || !value){
                write(conn_fd, "ERROR: Malformed PUT\n", 21);
                continue;
            }

            int result = kv_put(hashTable, key, value);

            if(result == 1){
                //new key inserted so increment keys and puts
                stats.keys++;
                stats.puts++;
                write(conn_fd, RESP_OK, strlen(RESP_OK));
            }else if(result == 0){
                //Updated already existing key so only increment puts
                stats.puts++;
                write(conn_fd, RESP_OK, strlen(RESP_OK));
            }else{
                //Twas an error. Don't increment anything
                write(conn_fd, "PUT DID NOT WORK... WHAT NOW\n", 29);
            }
            
        }else if(strncmp(cmd, "GET", strlen("GET")) == 0){
            //Send back to client VALUE ...
            //Send back to client NOT_FOUND on failure
            //printf("Client says GET: \n");

            char *key = strtok(NULL, " ");

            if(!key){
                write(conn_fd, "ERROR: Malformed GET\n", 22);
                continue;
            }

            char *value = kv_get(hashTable, key);

            if(value){
                char response[512];
                snprintf(response, sizeof(response), "VALUE %s\n", value);
                stats.hits++;
                write(conn_fd, response, strlen(response));
            }else{
                stats.misses++;
                write(conn_fd, RESP_NOTFOUND, strlen(RESP_NOTFOUND));
            }

        }else if(strncmp(cmd, "DEL", strlen("DEL")) == 0){
            //Send back to client OK or NOT_FOUND
            //printf("Client says DEL: \n");

            char *key = strtok(NULL, " ");

            if(!key){
                write(conn_fd, "ERROR: Malformed DEL\n", 22);
                continue;
            }

            if(kv_del(hashTable, key) == 0){
                stats.dels++;
                stats.keys--;
                write(conn_fd, RESP_OK, strlen(RESP_OK));
            }else{
                write(conn_fd, RESP_NOTFOUND, strlen(RESP_NOTFOUND));
            }

        }else if(strcmp(cmd, "STATS") == 0){
            //Send back to client STATS key=2 hits=1 misses=1 puts=2...
            //printf("Client says STATS: \n");

            time_t currentTime = time(NULL);
            int uptime = (int)(currentTime - stats.start_time);

            char response[512];

            snprintf(response, sizeof(response),
                "STATS keys=%d hits=%d misses=%d puts=%d dels=%d active_conns=%d uptime_s=%d\n",
                stats.keys,
                stats.hits,
                stats.misses,
                stats.puts,
                stats.dels,
                stats.active_conns,
                uptime
            );

            write(conn_fd, response, strlen(response));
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

    //Initializing STATS
    stats.keys = 0;
    stats.hits = 0;
    stats.misses = 0;
    stats.puts = 0;
    stats.dels = 0;
    stats.active_conns = 0;
    stats.start_time = time(NULL);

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

    /* ================================================================
     * TODO (Stage 1): Sequential accept loop.
     *   while (!g_shutdown) {
     *       int conn = accept(listen_fd, NULL, NULL);
     *       if (conn < 0) { ...handle EINTR on signal, else perror... }
     *       handle_client(conn);
     *       close(conn);
     *   }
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
            printf("Client is connected\n");
            stats.active_conns++;
            handle_client(conn);
            stats.active_conns--;
            close(conn);
            printf("Client is disconnected\n");
        }

        printf("Restarting loop\n");
     }

    close(listen_fd);
    kv_free(hashTable);
    return 0;
}
