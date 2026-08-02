# distcache

[![Go Version](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat&logo=go)](https://golang.org)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Zero Dependencies](https://img.shields.io/badge/Dependencies-Zero-success)](go.mod)

`distcache` is a low-latency, distributed, in-memory key-value cache engine built from scratch in Go using standard library primitives. It features an $O(1)$ LRU eviction engine, dual TTL expiration (lazy + proactive background reaper), consistent hashing with 150 virtual nodes per physical instance, and a custom text protocol over TCP.

---

## ⚡ Performance Benchmarks

Engineered for high throughput and sub-millisecond p50 latency under concurrent loads.

*Tested on Apple M-series (50 concurrent worker threads, 10,000 TCP operations):*

| Metric | Result |
|:---|:---|
| **Throughput** | **119,055 ops/sec** |
| **p50 Latency** | **296 µs** |
| **p95 Latency** | **1.10 ms** |
| **p99 Latency** | **1.41 ms** |
| **Data Race Safety** | **0 race conditions (`go test -race`)** |

---

## 🏗️ Architecture

```mermaid
graph TD
    Client["Client / Application"] -->|TCP Text Protocol| Router["Cluster Client Router"]
    Router -->|Consistent Hashing| Ring["CRC32 Hash Ring (150 VNodes/Node)"]
    
    Ring -->|Hash: key-1| Node1["Distcache Server 1 (:7171)"]
    Ring -->|Hash: key-2| Node2["Distcache Server 2 (:7172)"]
    Ring -->|Hash: key-3| Node3["Distcache Server 3 (:7173)"]

    subgraph Node Storage Architecture
        Node1 --> Lock["sync.RWMutex"]
        Lock --> LRU["LRU Engine: Doubly Linked List + Map"]
        Lock --> TTL["TTL Map + Asynchronous Reaper Routine"]
    end
```

---

## 🛠️ Key Technical Implementations

1. **$O(1)$ LRU Eviction Engine (`internal/cache`):**
   - Combines a doubly-linked list for access ordering with a Go map for constant-time lookups.
   - Uses sentinel `head` and `tail` nodes to eliminate nil-pointer checks during node promotion/eviction.

2. **Consistent Hashing Ring (`internal/cluster`):**
   - Implements virtual nodes (default: 150 vnodes/node) using `crc32.ChecksumIEEE`.
   - Ensures uniform key distribution across servers with `< 5%` variance and `~20%` key redistribution when scaling node capacity.

3. **Dual Expiration Strategy:**
   - **Lazy Expiration:** Expired keys are checked and deleted on access (`GET`).
   - **Proactive Background Reaper:** Asynchronous goroutine periodically sweeps expired keys via `time.Ticker` to prevent memory accumulation.

4. **Goroutine-per-Connection TCP Server (`internal/server`):**
   - Custom line-oriented protocol (`SET`, `GET`, `DEL`, `KEYS`, `PING`, `INFO`).
   - Non-blocking server loop with clean graceful shutdown via channel signaling.

---

## 💻 Quickstart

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

**CLI Demo Session:**
```text
distcache> SET user:101 "Vardaan Aggarwal" 60
+OK
distcache> GET user:101
$Vardaan Aggarwal
distcache> INFO
# Stats
keys: 1
hits: 1
misses: 0
evictions: 0
hit_rate: 100.0%
```

### 4. Run Benchmark Suite
```bash
./bin/distcache-bench -n 10000 -c 50
```

---

## 🧪 Testing & Safety

Run full test suite across all internal packages with data race detection enabled:

```bash
make test
```

---

## 📄 Protocol Specification

| Command | Syntax | Response Format |
|:---|:---|:---|
| **`SET`** | `SET key value [ttl_seconds]` | `+OK` |
| **`GET`** | `GET key` | `$value` or `(nil)` |
| **`DEL`** | `DEL key` | `+OK` or `-ERR key not found` |
| **`KEYS`** | `KEYS` | `1) key1 \n 2) key2` |
| **`PING`** | `PING` | `+PONG` |
| **`INFO`** | `INFO` | Key metrics output |

---

## 📜 License

Distributed under the MIT License. See [`LICENSE`](LICENSE) for details.
