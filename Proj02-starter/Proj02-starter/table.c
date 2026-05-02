#define _POSIX_C_SOURCE 200809L
#include "kv.h"

/* -------- Hash Table Functionalities ---------------------------- */

/*
 * hashFunc - djb2 hash algorithm
 * Converts a string key into an unsigned long hash value.
 * Used to determine which bucket a key belongs to.
 */
unsigned long hashFunc(const char *str){
    unsigned long hash = 5381;
    int c;

    while((c = *str++)){
        /* hash * 33 + c */
        hash = ((hash << 5) + hash) + c;
    }

    return hash;
}

/*
 * kv_put - Insert or update a key-value pair in the hash table
 *
 * If the key already exists, its value and TTL are updated.
 * If the key does not exist, a new node is inserted at the head of the bucket.
 *
 * ttl: optional expiration time in seconds. NULL or 0 means no expiration.
 *
 * Returns:
 *   1  if a new key was inserted
 *   0  if an existing key was updated
 *  -1  on memory allocation error
 */
int kv_put(kv_table_t *t, const char *key, const char *value, char *ttl) {
    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;

    /* Parse TTL — 0 means no expiration */
    int new_ttl = ttl ? atoi(ttl) : 0;

    /* Acquire write lock for this bucket — excludes all other readers/writers */
    pthread_rwlock_wrlock(&t->bucket_locks[index]);

    kv_node_t *current = t->buckets[index];

    /* Scan the bucket chain to check if the key already exists */
    while (current) {
        if (strcmp(current->key, key) == 0) {
            /* Key found — update value and reset expiration time */
            free(current->value);
            current->value = strdup(value);

            time_t now = time(NULL);
            current->put_time = now;
            /* expiration_time = 0 means no expiration */
            current->expiration_time = (new_ttl > 0) ? now + new_ttl : 0;

            pthread_rwlock_unlock(&t->bucket_locks[index]);
            return 0;
        }
        current = current->next;
    }

    /* Key not found — allocate a new node */
    kv_node_t *node = malloc(sizeof(kv_node_t));
    if (!node) {
        /* Allocation failed — release lock and signal error */
        pthread_rwlock_unlock(&t->bucket_locks[index]);
        return -1;
    }

    node->key = strdup(key);
    node->value = strdup(value);

    /* Check that both strdup calls succeeded */
    if (!node->key || !node->value) {
        free(node->key);
        free(node->value);
        free(node);
        pthread_rwlock_unlock(&t->bucket_locks[index]);
        return -1;
    }

    /* Set timestamps */
    time_t now = time(NULL);
    node->put_time = now;
    node->expiration_time = (new_ttl > 0) ? now + new_ttl : 0;

    /* Insert at head of bucket chain (O(1) insertion) */
    node->next = t->buckets[index];
    t->buckets[index] = node;

    pthread_rwlock_unlock(&t->bucket_locks[index]);
    return 1;
}

/*
 * kv_get - Retrieve the value for a given key
 *
 * Acquires a read lock so multiple concurrent GETs on different keys
 * in the same bucket can still proceed. If the key is found but expired,
 * upgrades to a write lock and deletes it inline (lazy expiration).
 *
 * Returns a heap-allocated copy of the value (caller must free),
 * or NULL if the key does not exist or has expired.
 */
char *kv_get(kv_table_t *t, const char *key) {
    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;

    /* Acquire read lock — allows concurrent GETs on this bucket */
    pthread_rwlock_rdlock(&t->bucket_locks[index]);

    kv_node_t *current = t->buckets[index];

    while (current) {
        if (strcmp(current->key, key) == 0) {
            time_t now = time(NULL);

            /* Check if the entry has expired */
            if (current->expiration_time != 0 && current->expiration_time <= now) {
                /*
                 * Key is expired. We need to delete it, but we only hold
                 * a read lock. Release it and reacquire as a write lock.
                 */
                pthread_rwlock_unlock(&t->bucket_locks[index]);
                pthread_rwlock_wrlock(&t->bucket_locks[index]);

                /*
                 * Re-scan from the head after upgrading the lock —
                 * the sweeper may have already deleted this node between
                 * our unlock and re-lock, so we cannot use the old pointer.
                 */
                kv_node_t *cur2 = t->buckets[index];
                kv_node_t *prev = NULL;
                while (cur2) {
                    if (strcmp(cur2->key, key) == 0) {
                        /* Unlink the expired node from the chain */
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

            /* Key exists and is not expired — return a copy of the value */
            char *result = strdup(current->value);
            pthread_rwlock_unlock(&t->bucket_locks[index]);
            return result;
        }
        current = current->next;
    }

    /* Key not found in this bucket */
    pthread_rwlock_unlock(&t->bucket_locks[index]);
    return NULL;
}

/*
 * kv_del - Remove a key-value pair from the hash table
 *
 * Acquires a write lock for the bucket, finds the node, unlinks it
 * from the chain, and frees its memory.
 *
 * Returns:
 *   0  if the key was found and deleted
 *  -1  if the key was not found
 */
int kv_del(kv_table_t *t, const char *key) {
    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;

    /* Acquire write lock — excludes all concurrent readers and writers */
    pthread_rwlock_wrlock(&t->bucket_locks[index]);

    kv_node_t *current = t->buckets[index];
    kv_node_t *prev = NULL;

    while (current) {
        if (strcmp(current->key, key) == 0) {
            /* Unlink the node from the chain */
            if (prev == NULL)
                t->buckets[index] = current->next; /* removing head */
            else
                prev->next = current->next;        /* removing mid/tail */

            free(current->key);
            free(current->value);
            free(current);

            pthread_rwlock_unlock(&t->bucket_locks[index]);
            return 0;
        }
        prev = current;
        current = current->next;
    }

    /* Key not found */
    pthread_rwlock_unlock(&t->bucket_locks[index]);
    return -1;
}

/*
 * kv_free - Free all memory associated with the hash table
 *
 * Called on server shutdown. Iterates every bucket, frees all nodes,
 * destroys each bucket's rwlock, then frees the lock array, bucket array,
 * and the table struct itself.
 *
 * Should only be called after all worker and sweeper threads have been
 * joined — no locking is needed here since no other threads are running.
 */
void kv_free(kv_table_t *t) {
    for (int i = 0; i < t->num_buckets; i++) {
        /* Free all nodes in this bucket */
        kv_node_t *current = t->buckets[i];
        while (current) {
            kv_node_t *tmp = current;
            current = current->next;
            free(tmp->key);
            free(tmp->value);
            free(tmp);
        }

        /* Destroy the rwlock for this bucket */
        pthread_rwlock_destroy(&t->bucket_locks[i]);
    }

    free(t->bucket_locks);
    free(t->buckets);
    free(t);
}