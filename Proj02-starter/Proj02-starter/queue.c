#include "kv.h"
#include "queue.h"

/*
 * InitializeQueue - Set up a bounded FIFO work queue
 *
 * Allocates the internal items array, sets front and count to 0,
 * and initializes the mutex and two condition variables used for
 * producer-consumer synchronization.
 *
 * itemAmount: maximum number of items the queue can hold at once.
 * We use 2 * num_workers as the capacity so the main thread can
 * stay slightly ahead of the workers without blocking too often.
 */
void InitializeQueue(queue_t *q, int itemAmount) {
    q->front    = 0;
    q->count    = 0;
    q->items    = malloc(itemAmount * sizeof(int));
    q->maxSize  = itemAmount;
    pthread_mutex_init(&q->lock, NULL);
    pthread_cond_init(&q->not_empty, NULL);  /* signaled when an item is added */
    pthread_cond_init(&q->not_full, NULL);   /* signaled when an item is removed */
}

/*
 * isEmpty - Return 1 if the queue has no items, 0 otherwise.
 * Must be called with q->lock held.
 */
int isEmpty(queue_t *q) {
    return q->count == 0;
}

/*
 * isFull - Return 1 if the queue has reached capacity, 0 otherwise.
 * Must be called with q->lock held.
 */
int isFull(queue_t *q) {
    return q->count == q->maxSize;
}

/*
 * enqueue - Add a value to the rear of the queue (producer side)
 *
 * Blocks the calling thread if the queue is full, waiting on the
 * not_full condition variable until a worker dequeues an item.
 *
 * Uses modular arithmetic to wrap the rear index around the circular
 * buffer, avoiding the need to shift elements.
 *
 * Signals not_empty after inserting so any blocked worker wakes up.
 */
void enqueue(queue_t *q, int value) {
    pthread_mutex_lock(&q->lock);

    /* Block while full — main thread waits here if workers are busy */
    while (isFull(q)){
        pthread_cond_wait(&q->not_full, &q->lock);
    }

    /* Compute rear index using circular buffer arithmetic */
    int rear = (q->front + q->count) % q->maxSize;
    q->items[rear] = value;
    q->count++;

    /* Wake up one waiting worker thread */
    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);
}

/*
 * dequeue - Remove and return the front value from the queue (consumer side)
 *
 * Blocks the calling worker thread if the queue is empty, waiting on
 * the not_empty condition variable until the main thread enqueues something.
 *
 * Advances front with wrap-around and signals not_full so the main
 * thread can unblock if it was waiting to enqueue.
 *
 * Returns the dequeued integer (a connection fd, or -1 for shutdown sentinel).
 */
int dequeue(queue_t *q) {
    pthread_mutex_lock(&q->lock);

    /* Block while empty — worker waits here for new connections */
    while (isEmpty(q)){
        pthread_cond_wait(&q->not_empty, &q->lock);
    }

    int val = q->items[q->front];

    /* Advance front with wrap-around */
    q->front = (q->front + 1) % q->maxSize;
    q->count--;

    /* Wake up the main thread if it was blocked waiting to enqueue */
    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);

    return val;
}

/*
 * peak - Return the front value without removing it
 *
 * Not thread-safe on its own — does not acquire the lock.
 * Used only for debugging; not called in the concurrent server path.
 *
 * Returns -1 if the queue is empty.
 */
int peak(queue_t *q){
    if(isEmpty(q)){
        printf("Queue is empty\n");
        return -1;
    }
    return q->items[q->front];
}

/*
 * printQueue - Print all current items in the queue for debugging
 *
 * Not thread-safe — does not acquire the lock.
 * Should only be called when no other threads are accessing the queue.
 */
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

/*
 * queueFree - Release all resources associated with the queue
 *
 * Frees the items array, resets all fields to safe zero values,
 * and destroys the mutex and both condition variables.
 *
 * Should only be called after all threads that use the queue have
 * been joined — no locking is needed here.
 */
void queueFree(queue_t *q){
    free(q->items);
    q->items   = NULL;
    q->front   = 0;
    q->count   = 0;
    q->maxSize = 0;
    pthread_mutex_destroy(&q->lock);
    pthread_cond_destroy(&q->not_empty);
    pthread_cond_destroy(&q->not_full);
}