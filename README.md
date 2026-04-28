# CPRE-3080-Project2

## Build and run instructions

## Stages Completed

### Stage 1 - Sequencial TCP Server
Stage 1 has been completed and tested

### Stage 2 - Thread Pool and Bounded Work Queue
Stage 2 has been completed and tested

### Stage 3 - Reader-Writer Locking
Stage 3 has been coded. Need to test thuroughly and answer the questions on it. 

Testing plan:
1) ./kvserver 9000 8 1024 500
2) Run in terminal - will hammer with concurrent clients
for i in $(seq 1 20); do
    (echo -e "PUT key$((i % 10)) value$i\nGET key$((i % 10))\nQUIT" | nc localhost 9000) &
done
wait
echo "All done"
3) Verify data consistency:
echo -e "PUT animal dog\nQUIT" | nc localhost 9000

# Many concurrent GETs - all should return VALUE dog
for i in $(seq 1 10); do
    (echo -e "GET animal\nQUIT" | nc localhost 9000) &
done
wait

### Stage 4 - TTL Sweeper and STATS

### Bonus Stage - Persistence

## Design Questions

### Why did you use a single RW lock, and what are the tradeoffs versus bucket-level (or finer) locking? You will be asked this at the viva

### how does your sweeper avoid (a) freezing the server during sweeps, and (b) races where a GET in flight observes a key the sweeper is deleting?


## Design-Decisions Writup

### Lock Granularity

### Worker Pool Sizing

### Sweeper Coordination