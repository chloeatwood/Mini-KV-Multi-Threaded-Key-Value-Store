# CPRE-3080-Project2

## Build and run instructions
Step 1) Navigate to the appropriate folder and run:

Step 2) make

Step 3) ./kvserver <port> <num_workers> <num_buckets> [sweeper_interval_ms]

Example of step 3: ./kvserver 9000 4 128 500

## Stages Completed

### Stage 1 - Sequencial TCP Server
Stage 1 has been completed and tested. The server listens on a TCP port and handles one client at a time in a simple accept loop, parsing commands (PUT, GET, DEL, STATS, QUIT) and responding appropriately.

### Stage 2 - Thread Pool and Bounded Work Queue
Stage 2 has been completed and tested. A fixed-size thread pool is spawned at startup. The main accept loop enqueues incoming connection file descriptors into a bounded FIFO queue. Worker threads block on dequeue and handle clients as connections arrive. Sending -1 into the queue signals workers to exit cleanly on shutdown.

### Stage 3 - Reader-Writer Locking
Stage 3 has been completed and tested. Per-bucket reader-writer locks allow concurrent reads across different buckets while serializing writes within the same bucket.

#### Testing Method:

Terminal 1) valgrind --leak-check=full --show-leak-kinds=all ./kvserver 9000 4 128

Terminal 2) printf "PUT stable myvalue 60\nGET stable\nQUIT\n" | nc localhost 9000

Terminal 3) for i in $(seq 1 200); do
    (printf "PUT key$i val$i 5\nGET key$i\nQUIT\n" | nc localhost 9000) &
done
wait

Terminal 4) printf "GET stable\nQUIT\n" | nc localhost 9000

### Stage 4 - TTL Sweeper and STATS
Stage 4 has been completed and tested. A background sweeper thread periodically scans all buckets and evicts expired keys. TTL expiry is also enforced lazily on GET. STATS reports live counters protected by a mutex.

### Bonus Stage - Persistence
The bonus stage has been completed and tested. The server uses a write-ahead log (WAL) to persist all successful PUT and DEL operations so that state can be recovered after a restart.

The WAL is implemented as an append-only file (`kv.wal`). Each successful PUT or DEL operation is written to the log before responding to the client. A global mutex (`wal_lock`) ensures that multiple worker threads append to the log safely without interleaving writes. This guarantees that all acknowledged operations are durable.

#### Log Format:
- `PUT <key> <value> <ttl> <put_time>`
- `DEL <key>`

The `put_time` is stored as a Unix timestamp so TTL expiration can be correctly recomputed during replay.

#### Replay Behavior:
On server startup, the WAL is replayed before accepting connections. Each entry is processed in order:
- PUT operations restore key-value pairs.
- DEL operations remove keys.
- Expired entries (based on `put_time + ttl`) are skipped.
- Non-expired entries are restored with a recomputed remaining TTL.

After replay, the total number of keys is recomputed and stored in `stats.keys`.

#### Testing Method:

Terminal 1: ./kvserver 9000 4 128

Terminal 2: printf "PUT a 1\nPUT b 2 5\nDEL a\nQUIT\n" | nc localhost 9000

(Stop server)

Terminal 1: ./kvserver 9000 4 128 

Terminal 2: printf "GET a\nGET b\nQUIT\n" | nc localhost 9000


Expected:
- `GET a` → `NOT_FOUND`  
- `GET b` → `VALUE 2` (if TTL not expired)

#### Limitations:
- The WAL file grows indefinitely (no compaction).
- No `fsync()` is used, so some recent writes may be lost on a crash.
- Replay time increases as the log grows.

## Design Questions

### Why did you use a single RW lock, and what are the tradeoffs versus bucket-level (or finer) locking? You will be asked this at the viva
This implementation uses per-bucket RW locks rather than a single global lock. Each bucket in the hash table has its own pthread_rwlock_t, so threads operating on different buckets never block each other.

The tradeoff is complexity vs. throughput. A single global RW lock is simpler. Only one lock to initialize, acquire, and destroy. However, it serializes all writes across the entire table even when they touch completely different keys. Per-bucket locking prevents this. With per-bucket locks two threads write to keys that hash to different buckets get proceed simultaneously. The downside is memory overhead (one lock per bucket) and slightly more complex initialization and cleanup code.

### How does your sweeper avoid (a) freezing the server during sweeps, and (b) races where a GET in flight observes a key the sweeper is deleting?
(a) The sweeper acquires and releases each bucket's write lock one at a time, rather than holding a global lock for the entire sweep. This means it only blocks threads that happen to be accessing that specific bucket, and only for the duration of scanning that one bucket. All other buckets remain accessible throughout the sweep.

(b) Both the sweeper and kv_get acquire the same per-bucket write lock before touching a node. If the sweeper deletes a node while a GET is waiting on the lock, the GET will re-scan the bucket after acquiring the lock and simply not find the key, returning NOT_FOUND cleanly. If a GET finds an expired key first, it releases its read lock, acquires the write lock, and re-scans before freeing. So kv_get handles the case where the sweeper already freed the node between the unlock and re-lock.

## Design-Decisions Writup

### Lock Granularity
The hash table uses one pthread_rwlock_t per bucket. Multiple readers can hold a bucket's read lock simultaneously, so concurrent GETs on the same bucket proceed in parallel. A writer (PUT, DEL, or an expiring GET) takes an exclusive write lock on just its bucket, leaving all other buckets unaffected. This gives good throughput under read-heavy workloads while keeping correctness simple.

### Worker Pool Sizing
The thread pool size is provided as a command-line argument (num_workers). The bounded queue capacity is set to 2 * num_workers, which provides a small buffer so the accept loop is never immediately blocked by a full queue under burst load, while also applying back-pressure so the server does not accept unbounded connections it cannot service promptly.

### Sweeper Coordination
The sweeper runs as a dedicated background thread on a configurable millisecond interval. It sleeps first, then sweeps, and checks g_shutdown after waking so it exits promptly when the server shuts down rather than sleeping through the shutdown signal. Keys with expiration_time == 0 are treated as non-expiring and are skipped by the sweeper. Expired key counts are reflected immediately in STATS via the shared stats.keys counter, protected by stats_lock.