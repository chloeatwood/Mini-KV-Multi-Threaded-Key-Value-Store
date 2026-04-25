# CPRE-3080-Project2

## Build and run instructions

## Stages Completed

### Stage 1 - Sequencial TCP Server
Stage 1 has been completed and tested

### Stage 2 - Thread Pool and Bounded Work Queue
Stage 2 has been completed and tested

### Stage 3 - Reader-Writer Locking

### Stage 4 - TTL Sweeper and STATS

### Bonus Stage - Persistence

## Design Questions

### Why did you use a single RW lock, and what are the tradeoffs versus bucket-level (or finer) locking? You will be asked this at the viva

### how does your sweeper avoid (a) freezing the server during sweeps, and (b) races where a GET in flight observes a key the sweeper is deleting?


## Design-Decisions Writup

### Lock Granularity

### Worker Pool Sizing

### Sweeper Coordination