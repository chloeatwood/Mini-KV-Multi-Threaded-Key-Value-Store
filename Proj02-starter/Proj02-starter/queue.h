#ifndef QUEUE_H
#define QUEUE_H

typedef struct {
    int *items;
    int  front;
    int  count;
    int  maxSize;
    pthread_mutex_t lock;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} queue_t;

void InitializeQueue(queue_t *q, int itemAmount);
int  isEmpty(queue_t *q);
int  isFull(queue_t *q);
void enqueue(queue_t *q, int value);
int dequeue(queue_t *q);
int  peak(queue_t *q);
void printQueue(queue_t *q);
void queueFree(queue_t *q);

#endif