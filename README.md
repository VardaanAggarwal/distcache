# distcache

`distcache` is a high-performance, distributed, in-memory key-value cache built in Go. It features an O(1) LRU eviction engine, lazy & proactive TTL expiration, consistent hashing with virtual nodes for multi-node clusters, and a custom text protocol over TCP.

---

## Key Features

- **O(1) LRU Eviction Engine:** Implemented using a doubly-linked list and hash map.
- **Thread-Safe & Concurrent:** Fine-grained `sync.RWMutex` locking for read-heavy workloads.
- **Dual Expiration Strategy:**
  - **Lazy Expiration:** Expired keys are evicted on access (`GET`).
  - **Proactive Background Reaper:** Asynchronous goroutine periodically sweeps expired keys to prevent memory bloat.
- **Consistent Hashing (`internal/cluster`):**
  - **150 Virtual Nodes per physical node** for uniform key distribution (< 5% variance).
  - **Minimal Key Movement:** ~20% key redistribution when scaling cluster nodes.
- **Goroutine-per-Connection TCP Server:** Custom text protocol (`SET`, `GET`, `DEL`, `KEYS`, `PING`, `INFO`).
- **Benchmarked Performance:** **119,000+ ops/sec** with sub-millisecond p50 latency over TCP.

---

## System Architecture

```mermaid
graph TD
    Client[Client / Application] -->|TCP / Custom Protocol| ClusterClient[Cluster Client Router]
    ClusterClient -->|Consistent Hashing| Ring[Hash Ring (150 VNodes/Node)]
    
    Ring -->|Hash: key-1| Node1["Distcache Server 1 (:7171)"]
    Ring -->|Hash: key-2| Node2["Distcache Server 2 (:7172)"]
    Ring -->|Hash: key-3| Node3["Distcache Server 3 (:7173)"]

    subgraph Node Architecture
        Node1 --> Lock[sync.RWMutex]
        Lock --> LRU[LRU Engine (Doubly Linked List + Map)]
        Lock --> TTL[TTL Map + Reaper Goroutine]
    end
```

---

## Performance Benchmarks

Tested on Apple M-series (50 concurrent worker connections, 10,000 operations over TCP):

| Metric | Result |
|:---|:---|
| **Throughput** | **119,055 ops/sec** |
| **p50 Latency** | **296 µs** |
| **p95 Latency** | **1.10 ms** |
| **p99 Latency** | **1.41 ms** |

---

## Quickstart

### 1. Build Binaries
```bash
make build
```

### 2. Run Server
```bash
./bin/distcache-server --port 7171 --max-keys 10000
```

### 3. Connect via Interactive CLI
```bash
./bin/distcache-cli --port 7171
```

### 4. Run Benchmark
```bash
./bin/distcache-bench -n 10000 -c 50
```

---

## Protocol Commands

```text
SET key value [ttl_seconds]   → +OK
GET key                       → $value | (nil)
DEL key                       → +OK | -ERR key not found
KEYS                          → 1) key1 \n 2) key2
PING                          → +PONG
INFO                          → Server metrics (keys, hits, misses, hit_rate)
```

---

## Testing & Race Detection

```bash
make test
```
All unit tests pass with zero race conditions (`go test -race`).
