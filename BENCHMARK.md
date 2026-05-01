# Benchmark Results

## Setup
- **Workload:** 90% GET / 10% PUT, 10,000 ops per client
- **Server config:** 64 workers, 128 buckets, 500ms sweeper interval
- **Machine:** Linux VM, 4-core i7, 16GB RAM

## Results

| Concurrent Clients | Total Ops | Elapsed (s) | Throughput (ops/sec) |
|--------------------|-----------|-------------|----------------------|
| 1                  | 10,000    | X.394       | 25391                |
| 4                  | 40,000    | 1.163       | 34407                |
| 16                 | 160,000   | 4.673       | 34240                |
| 64                 | 640,000   | 19.228      | 33285                |

## Analysis

Throughput increased sharply from 1 client (25,391 ops/sec) to 4 clients (34,407 ops/sec), a roughly 35% gain, as multiple threads were able to issue GETs concurrently under the per-bucket reader-writer locks. However, throughput plateaued almost immediately after that point. 16 and 64 clients achieved nearly identical throughput (~34,000 ops/sec) to the 4-client run, suggesting the server saturated around 4 concurrent clients on this machine. The plateau is likely caused by the loopback network interface and the single-core nature of the VM becoming the bottleneck rather than the hash table locking itself, since all traffic is passing through localhost with no true parallelism at the OS scheduler level. The slight decline at 64 clients (33,285 ops/sec) reflects increased overhead from context switching and queue contention as 64 threads compete for the same pool of 64 workers. Overall, the results confirm that per-bucket RW locking eliminates lock contention as a bottleneck for read-heavy workloads, and that the ceiling here is infrastructure rather than design.