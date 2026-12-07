# redis-lite: a Redis-compatible in-memory database in C++20

A from-scratch database server that speaks the Redis wire protocol (RESP2). It has a single-threaded
event loop on `kqueue`, four data types with key expiry, two persistence mechanisms with crash
recovery, and leader-follower replication with partial resync and failover.

It is a learning project built to be read: the header files carry the design explanations
(`include/rl/`), and every claim below is backed by a test or a measurement you can re-run.

```
make demo          # start a master + replica, crash the master, fail over: watch it all happen
make check         # 56 C++ unit tests + 74 integration tests (real processes, kill -9, network faults)
make bench         # throughput / latency / cost-of-each-feature benchmarks
make asan-integration   # the whole integration suite against an AddressSanitizer + UBSan build
```

Requirements: a C++20 compiler (built and tested with Apple clang 21 on macOS/arm64), `make`, and
Python 3 for the tests and tools (standard library only: nothing to install).

## What it does

| Area | Features |
|---|---|
| **Protocol** | RESP2 requests (multibulk and inline), incremental parsing across arbitrary TCP packet splits, binary-safe values, pipelining, strict limits on every length |
| **Data types** | strings, lists, hashes, sets; 63 commands (`SET` with `NX/XX/EX/PX/EXAT/PXAT/KEEPTTL`, `INCR` family, `LPUSH/RPOP count`, `HSET`, `SADD/SPOP`, `KEYS` with Redis-style globs, `EXPIRE` family, ...) |
| **Expiry** | lazy (checked on access) + active (time-ordered sweep, bounded per tick); absolute deadlines |
| **Event loop** | one thread; `kqueue` with a portable `poll()` fallback; backpressure for slow readers; output-buffer limits; connection limits |
| **Persistence** | append-only log with `always`/`everysec`/`no` fsync; replay with torn-tail recovery; log rewrite in a forked child; checksummed point-in-time snapshots (`SAVE`, `BGSAVE`) |
| **Replication** | asynchronous leader-follower; full resync (snapshot) and partial resync (offset + backlog ring buffer); `WAIT` for tunable durability; `REPLICAOF` / `REPLICAOF NO ONE` failover; replicas never expire keys on their own |
| **Operations** | `INFO` (server, clients, stats, persistence, replication, keyspace), `CONFIG GET`, graceful shutdown on `SIGTERM`/`SIGINT` |

```
        clients                         redis-lite process
   ┌─────────────────┐       ┌───────────────────────────────────────────────┐
   │ redis-cli, apps │──TCP──▶  event loop (kqueue / poll), ONE thread       │
   └─────────────────┘       │   ├─ RESP parser ─▶ command table ─▶ Database │
                             │   ├─ propagate: AOF buffer ─▶ disk (fsync)    │
        replicas ◀──TCP──────┤   │             replication stream + backlog  │
   (PSYNC, REPLCONF ACK)     │   └─ timers: expiry sweep, child reaping      │
                             │                                               │
                             │   fork() ─▶ child: snapshot / AOF rewrite     │
                             └───────────────────────────────────────────────┘
```

### Try it by hand

```bash
build/redis-lite --port 6380 --appendonly yes &       # prints LISTENING 6380
printf 'SET greeting "hello world"\r\nGET greeting\r\nINCR counter\r\n' | nc localhost 6380
```
(Inline commands work with `nc`/`telnet`. I have not been able to test against the real `redis-cli`
or `redis-benchmark`: Redis is not installed on the development machine. The wire format is plain
RESP2 and is tested byte-for-byte, but compatibility with those exact tools is unverified.)

## Results

Apple M5 (10 cores), loopback, `-O2`. The load generator (`rl-bench`, bundled) runs on the **same
machine** as the server with one thread per client, so these numbers are conservative and vary about
±10% between runs. Real Redis is not installed here, so **nothing below is a comparison with Redis**;
each table compares redis-lite against itself under different settings.

| Measurement | Result |
|---|---|
| 1 client, no pipelining | ~71,000 req/s, median latency 14 µs |
| 50 clients, no pipelining (SET / GET) | ~193,000 / ~204,000 req/s, p99 ≈ 0.45 ms |
| 50 clients, pipeline 256 (SET / GET) | **~1.96 M / ~4.77 M req/s** |
| 500 clients, GET | ~198,000 req/s, p99 3.7 ms |
| 128 KB values, GET | ~74,000 req/s ≈ 9.8 GB/s |
| AOF `everysec` / `always` cost (SET) | −4% / −8% (*see caveat*) |
| Replication to 1 / 3 replicas, master throughput | −7% / −6%, replicas fully caught up |
| **`kqueue` vs `poll`, 5,000 idle connections** | **212,000 vs 49,000 req/s (4.3×)**, p50 202 µs vs 984 µs |
| **BGSAVE, 1M keys: time the server is blocked** | **6 ms (fork) vs 286 ms for synchronous SAVE (46× less)** |

Caveats worth knowing: (1) macOS `fsync` does not flush the drive's own cache, so `appendfsync
always` looks much cheaper here than on Linux, where it typically costs an order of magnitude;
(2) with no idle connections `poll` is as fast as or slightly faster than `kqueue`, whose advantage
appears when connections are many and mostly idle; (3) the pipelined numbers measure the server's
ceiling, the unpipelined numbers are bounded by loopback system calls and the client threads.
Full tables: run `make bench`.

## How it is tested

| Layer | What | Count |
|---|---|---|
| Unit | protocol parser (fuzzed over *every* chunking of the input), glob matcher vs a reference, key store vs a model, every command's exact reply **and** what it replicates, snapshot/AOF corruption (every single-byte flip and every truncation is detected), replication-backlog ring buffer vs a model, both poller backends | 56 |
| Integration | real server processes over TCP: protocol edge cases, 200 concurrent clients, slow readers, limits, expiry, `kill -9` crash recovery, torn and corrupt files, AOF rewrite under concurrent writes, snapshots, replication (full/partial resync, failover, WAIT, stalled links) | 74 |
| Differential fuzz | 30,000 random commands × 3 seeds, plus replay-after-crash, compared reply-by-reply with an independent Python model | 4 of the 74 |
| Chaos | 3 writers (≈45,000 commands/s) while the network is severed and stalled, replicas crash, `BGSAVE`/`BGREWRITEAOF` run; afterwards every replica must equal the master exactly | 5 of the 74 |
| Sanitizers | all unit tests and the whole integration suite pass with AddressSanitizer + UBSan | – |

Properties checked: **no acknowledged write is lost on `kill -9`** (`appendfsync always`, under
concurrent load); a damaged snapshot or log is **rejected, never half-loaded**; **replicas converge**
to the master's exact dataset after partitions and crashes.

## Layout

```
include/rl/  common util resp store commands poller snapshot aof backlog server   (headers explain the design)
src/         the implementation; server*.cpp = core / persistence / replication / commands
apps/        server_main.cpp (redis-lite)   bench_main.cpp (rl-bench load generator)
tests/       C++ unit tests (tiny built-in harness)          tests/integration/  Python end-to-end suite
tools/       rlclient.py harness.py proxy.py (fault-injecting TCP proxy) model.py benchmark.py demo.py
```

## Limitations (honest list)

* **Not Redis.** No clustering, Lua, transactions, pub/sub, sorted sets, streams, ACLs/auth, TLS,
  `maxmemory` eviction, or chained replication. Single database (index 0). IPv4 only.
* **Single-threaded**: one slow command (`KEYS *` on a huge set) stalls every client, and one core is
  the ceiling. A full resync serializes the dataset in the event loop (real Redis forks for this too).
* **Replication is asynchronous**: a write acknowledged by the master can be lost on failover unless
  the client used `WAIT` (demonstrated in `test_unreplicated_writes_are_lost_on_failover_unless_you_wait`).
  Failover is manual (`REPLICAOF NO ONE`); there is no automatic election, and after a promotion the
  other replicas do a full resync (no partial resync across a failover).
* **Durability caveats**: `fsync` runs on the event-loop thread (real Redis uses a background thread
  for `everysec`); on macOS it does not force the drive cache (`F_FULLFSYNC` is not used).
* Tested on macOS/arm64 with Apple clang only. It should build on Linux (the `poll` backend is
  portable), but that is **unverified**; Windows is unsupported (POSIX sockets, `fork`).
* Benchmarks come from one machine with the client on the same host. No comparison with real Redis.
* The Redis-compatibility claim is "implements the same RESP2 protocol and command semantics as
  documented"; it is not verified against Redis's own test suite or client libraries.

## Possible extensions

`epoll` backend for Linux; background-thread `fsync`; automatic failover (a sentinel process using
replication offsets and a quorum vote); chained replication; sorted sets (skip list); `maxmemory`
with approximated LRU; incremental rehashing to remove resize pauses.
