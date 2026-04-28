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
int kv_put(kv_table_t *t, const char *key, const char *value){

    //aquire lock
    pthread_rwlock_wrlock(&t->lock);

    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;
    kv_node_t *current = t->buckets[index];

    //Check if key exists
    while(current){
        if(strcmp(current->key, key) == 0){
            free(current->value);
            current->value = strdup(value);
            //bye bye lock
            pthread_rwlock_unlock(&t->lock);
            return 0;
        }

        current = current->next;
    }

    //If key does not already exists
    kv_node_t *node = malloc(sizeof(kv_node_t));
    //Error occured
    if(!node){
        //bye bye lock
        pthread_rwlock_unlock(&t->lock);
        return -1;
    }

    node->key = strdup(key);
    node->value = strdup(value);

    //ERROR check
    if(!node->key || !node->value){
        free(node->key);
        free(node->value);
        free(node);
        //bye bye lock
        pthread_rwlock_unlock(&t->lock);
        return -1;
    }

    node->next = t->buckets[index];
    t->buckets[index] = node;

    //bye bye lock
    pthread_rwlock_unlock(&t->lock);
    return 1;
}

/*Get function*/
char *kv_get(kv_table_t *t, const char *key){
    //heloo lock
    pthread_rwlock_rdlock(&t->lock);

    unsigned long h = hashFunc(key);
    int index = h % t->num_buckets;
    kv_node_t *current = t->buckets[index];

    while(current){
        if(current->key == NULL){
            printf("NULL key found in bucket %d!\n", index);
            //bye bye lock
            pthread_rwlock_unlock(&t->lock);
            return NULL;
        }
        if(strcmp(current->key, key) == 0){
            char *result = strdup(current->value);
            //bye bye lock
            pthread_rwlock_unlock(&t->lock);
            return result;
        }
        current = current->next;
    }

    //bye bye lock
    pthread_rwlock_unlock(&t->lock);
    return NULL;
   
}

/*delete function*/
int kv_del(kv_table_t *t, const char *key){
    //Welcome lock
    pthread_rwlock_wrlock(&t->lock);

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
            //Bye bye lock
            pthread_rwlock_unlock(&t->lock);
            return 0;
        }
        prev = current;
        current = current ->next;

    }

    //Bye bye lock
    pthread_rwlock_unlock(&t->lock);
    return -1;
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
    pthread_rwlock_destroy(&t->lock);
    free(t);
}