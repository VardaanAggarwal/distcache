# distcache

[![Go Version](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat&logo=go)](https://golang.org)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Zero Dependencies](https://img.shields.io/badge/Dependencies-Zero-success)](go.mod)

`distcache` is a low-latency, distributed, in-memory key-value cache engine built from scratch in Go using standard library primitives. It features an $O(1)$ LRU eviction engine, dual TTL expiration (lazy + proactive background reaper), consistent hashing with 150 virtual nodes per physical instance, and a custom text protocol over TCP.

---

## ⚡ Performance Benchmarks

Engineered for high throughput and sub-millisecond p50 latency under concurrent loads.

*One node on an Apple M1 laptop, over loopback: 50 concurrent clients, 10,000 `SET` operations per run. Ranges are the lowest and highest result across repeated runs, with other apps open:*

| Metric | Result |
|:---|:---|
| **Throughput** (16 runs) | **124K–244K ops/sec** |
| **p50 Latency** (10 runs) | **32–250 µs** |
| **p95 Latency** (10 runs) | **0.10–1.09 ms** |
| **p99 Latency** (16 runs) | **0.49–2.94 ms** |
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
   - Custom line-oriented protocol (`SET`, `GET`, `DEL`, `TTL`, `KEYS`, `PING`, `INFO`).
   - Graceful shutdown closes the listener *and* every in-flight connection.

5. **N-Way Replication & Failover (`internal/cluster`):**
   - Each key is stored on the next `N` **distinct physical nodes** clockwise on the ring.
   - Writes fan out in parallel and succeed on a configurable write quorum.
   - Reads walk the replica set in ring order and fail over transparently.
   - Background prober re-admits recovered nodes without a client restart.
   - Read repair heals replicas that missed a write, preserving remaining TTL.

---

## 🔁 Replication, Failover & Consistency

Run the whole story end to end — 3 nodes in one process, a deliberate node kill, and recovery:

```bash
go run ./cmd/clusterdemo
```

```text
[1] Write a key — it lands on every replica
   replica set (ring order): [:49520 :49525 :49528]
     :49520 -> hit  user-42-token
     :49525 -> hit  user-42-token
     :49528 -> hit  user-42-token

[2] Kill the primary — reads fail over to a replica
   GET session:abc123 -> "user-42-token"  ✅ served from a surviving replica
   healthy nodes now: [:49525 :49528]

[3] Writes still succeed while degraded (quorum = 1)
[4] Revive the dead node — the prober re-admits it
[5] Read repair — the revived node is healed on read
```

### Design notes

**Replica selection must skip duplicate physical nodes.** With 150 vnodes per node, the next
several ring positions after a key very often belong to the *same* machine — so naively taking
the next `N` vnodes would "replicate" a key onto one box three times and provide no redundancy
at all. `HashRing.GetNodes` walks the ring collecting distinct physical nodes.

**One connection per node, serialised.** The protocol is line-oriented with no request IDs, so
two goroutines sharing a connection could interleave commands and each read back the other's
reply. Each `nodeConn` therefore holds a mutex across the whole request/response pair.
Request IDs and pipelining are the natural next step if a single node became the bottleneck.

**One transparent retry before declaring a node down.** A pooled TCP connection can be closed
by the peer while idle, and that only surfaces as an error on next use. Without the retry,
every idle timeout would look like a node failure and trigger a pointless failover.

**Read repair carries the TTL.** Repair reads the source replica's remaining TTL with the `TTL`
command before writing back. Repairing without it would resurrect the key as immortal on the
replicas — a repair that silently breaks expiry is worse than no repair.

### Consistency model — stated honestly

This is an **AP** system, and the trade-offs are deliberate:

| Property | Status |
|:---|:---|
| Write durability | Quorum-acknowledged, configurable (`W=1` by default) |
| Conflict resolution | Last-writer-wins per replica, by arrival order |
| Consensus | ❌ None — no Raft/Paxos, no vector clocks |
| Anti-entropy | ❌ None — a key never read again stays divergent |
| Membership | ❌ Static — the node list is configured, not gossiped |

For a **cache**, where the fallback on a miss is to recompute from the source of truth, this is
the right trade. It would not be acceptable for a datastore. Gossip-based membership, hinted
handoff and Merkle-tree anti-entropy are the next things to build.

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
| **`TTL`** | `TTL key` | `*seconds`, `*-1` (no expiry), or `(nil)` |
| **`KEYS`** | `KEYS` | `1) key1 \n 2) key2` |
| **`PING`** | `PING` | `+PONG` |
| **`INFO`** | `INFO` | Key metrics output |

---

## 📜 License

Distributed under the MIT License. See [`LICENSE`](LICENSE) for details.
