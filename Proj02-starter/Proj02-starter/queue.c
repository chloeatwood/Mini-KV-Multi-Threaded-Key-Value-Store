#include "kv.h"
#include "queue.h"



void InitializeQueue(queue_t *q, int itemAmount) {
    q->front    = 0;
    q->count    = 0;
    q->items    = malloc(itemAmount * sizeof(int));
    q->maxSize  = itemAmount;
    pthread_mutex_init(&q->lock, NULL);
    pthread_cond_init(&q->not_empty, NULL);
    pthread_cond_init(&q->not_full, NULL);
}

int isEmpty(queue_t *q) {
    return q->count == 0;
}

int isFull(queue_t *q) {
    return q->count == q->maxSize;
}

void enqueue(queue_t *q, int value) {
    pthread_mutex_lock(&q->lock);

    while (isFull(q)){
        pthread_cond_wait(&q->not_full, &q->lock);
    }

    int rear = (q->front + q->count) % q->maxSize;  // wrap around
    q->items[rear] = value;
    q->count++;
    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);
}

int dequeue(queue_t *q) {
    pthread_mutex_lock(&q->lock);

    while (isEmpty(q)){
        pthread_cond_wait(&q->not_empty, &q->lock);
    }

    int val = q->items[q->front];
    q->front = (q->front + 1) % q->maxSize;         // wrap around
    q->count--;
    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);
    return val;
}

int peak(queue_t *q){
    if(isEmpty(q)){
        printf("Queue is empty\n");
        return -1;
    }

    return q->items[q->front];
}

void printQueue(queue_t *q){
    if(isEmpty(q)){
        printf("Queue is empty\n");
        return;
    }

    printf("Current Queue: ");
    for(int i = q->front; i < q->count; i++){
        printf("%d ", q->items[i]);
    }

    printf("\n");
}

void queueFree(queue_t *q){
    free(q->items);
    q->items = NULL;
    q->front = 0;
    q->count = 0;
    q->maxSize = 0;
    pthread_mutex_destroy(&q->lock);
    pthread_cond_destroy(&q->not_empty);
    pthread_cond_destroy(&q->not_full);
}