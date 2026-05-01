#define _POSIX_C_SOURCE 200809L
#include "kv.h"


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
int kv_put(kv_table_t *t, const char *key, const char *value, char *ttl) {
    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;
    int new_ttl = ttl ? atoi(ttl) : 0;

    pthread_rwlock_wrlock(&t->bucket_locks[index]);

    kv_node_t *current = t->buckets[index];

    // Check if key exists
    while (current) {
        if (strcmp(current->key, key) == 0) {
            free(current->value);
            current->value = strdup(value);
            time_t now = time(NULL);
            current->put_time = now;
            current->expiration_time = (new_ttl > 0) ? now + new_ttl : 0;
            pthread_rwlock_unlock(&t->bucket_locks[index]);
            return 0;
        }
        current = current->next;
    }

    // Key does not exist, insert new node
    kv_node_t *node = malloc(sizeof(kv_node_t));
    if (!node) {
        pthread_rwlock_unlock(&t->bucket_locks[index]);
        return -1;
    }

    node->key = strdup(key);
    node->value = strdup(value);

    if (!node->key || !node->value) {
        free(node->key);
        free(node->value);
        free(node);
        pthread_rwlock_unlock(&t->bucket_locks[index]);
        return -1;
    }

    time_t now = time(NULL);
    node->put_time = now;
    node->expiration_time = (new_ttl > 0) ? now + new_ttl : 0;
    node->next = t->buckets[index];
    t->buckets[index] = node;

    pthread_rwlock_unlock(&t->bucket_locks[index]);
    return 1;
}
/*Get function*/
char *kv_get(kv_table_t *t, const char *key) {
    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;

    pthread_rwlock_rdlock(&t->bucket_locks[index]);
    kv_node_t *current = t->buckets[index];

    while (current) {
        if (strcmp(current->key, key) == 0) {
            time_t now = time(NULL);
            if (current->expiration_time != 0 && current->expiration_time <= now) {
                // Upgrade to write lock to delete inline
                pthread_rwlock_unlock(&t->bucket_locks[index]);
                pthread_rwlock_wrlock(&t->bucket_locks[index]);

                // Re-scan after re-locking (node may have been deleted by sweeper)
                kv_node_t *cur2 = t->buckets[index];
                kv_node_t *prev = NULL;
                while (cur2) {
                    if (strcmp(cur2->key, key) == 0) {
                        if (prev) prev->next = cur2->next;
                        else t->buckets[index] = cur2->next;
                        free(cur2->key);
                        free(cur2->value);
                        free(cur2);
                        break;
                    }
                    prev = cur2;
                    cur2 = cur2->next;
                }

                pthread_rwlock_unlock(&t->bucket_locks[index]);
                return NULL;
            }

            char *result = strdup(current->value);
            pthread_rwlock_unlock(&t->bucket_locks[index]);
            return result;
        }
        current = current->next;
    }

    pthread_rwlock_unlock(&t->bucket_locks[index]);
    return NULL;
}


/*delete function*/
int kv_del(kv_table_t *t, const char *key) {
    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;

    pthread_rwlock_wrlock(&t->bucket_locks[index]);

    kv_node_t *current = t->buckets[index];
    kv_node_t *prev = NULL;

    while (current) {
        if (strcmp(current->key, key) == 0) {
            if (prev == NULL)
                t->buckets[index] = current->next;
            else
                prev->next = current->next;

            free(current->key);
            free(current->value);
            free(current);

            pthread_rwlock_unlock(&t->bucket_locks[index]);
            return 0;
        }
        prev = current;
        current = current->next;
    }

    pthread_rwlock_unlock(&t->bucket_locks[index]);
    return -1;
}


void kv_free(kv_table_t *t) {
    for (int i = 0; i < t->num_buckets; i++) {
        kv_node_t *current = t->buckets[i];
        while (current) {
            kv_node_t *tmp = current;
            current = current->next;
            free(tmp->key);
            free(tmp->value);
            free(tmp);
        }
        pthread_rwlock_destroy(&t->bucket_locks[i]);
    }
    free(t->bucket_locks);
    free(t->buckets);
    free(t);
}