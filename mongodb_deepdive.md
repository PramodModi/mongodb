# MongoDB Deep Dive
### Internals, Storage Engines, ACID, Transactions, Sharding, Replication & More

---

## Table of Contents
1. [Architecture Overview](#1-architecture-overview)
2. [WiredTiger — The Storage Engine](#2-wiredtiger--the-storage-engine)
3. [Document Storage — BSON](#3-document-storage--bson)
4. [ACID Transactions — Deep Dive](#4-acid-transactions--deep-dive)
5. [Replication](#5-replication)
6. [Sharding](#6-sharding)
7. [Is MongoDB Columnar?](#7-is-mongodb-columnar)
8. [MongoDB vs Other NoSQL Databases](#8-mongodb-vs-other-nosql-databases)
9. [Change Streams](#9-change-streams)
10. [Performance Patterns & Gotchas](#10-performance-patterns--gotchas)
11. [Quick Reference Summary](#11-quick-reference-summary)

---

## 1. Architecture Overview

MongoDB is a document-oriented NoSQL database that stores data as BSON (Binary JSON) documents in collections. Its architecture is built around a pluggable storage engine model, a flexible query engine, and distributed systems primitives for horizontal scale.

### 1.1 Core Components

| Component | Role |
|-----------|------|
| **Query Engine** | Parses, plans, and optimizes queries. Generates query plans via the query planner (WiredTiger-aware) and uses statistics to pick the best index. |
| **Storage Engine Interface** | Abstraction layer separating the query engine from physical storage. Ships with WiredTiger (default since 3.2), historically MMAPv1 (removed 4.2), and In-Memory engine. |
| **Oplog** | Capped collection in `local` database on every replica set member. Records all write operations as idempotent operations. Backbone of replication. |
| **Journal** | WiredTiger's Write-Ahead Log (WAL). Ensures durability of writes before they're applied to data files. |
| **Catalog** | Tracks collections, indexes, and their mapping to WiredTiger internal tables. Stored as BSON documents in `catalog.wt`. |

### 1.2 High-Level Stack

```
┌─────────────────────────────────────────┐
│           Client / Driver               │
├─────────────────────────────────────────┤
│         Wire Protocol (OP_MSG)          │
├─────────────────────────────────────────┤
│           Query Engine                  │
│   (Parser → Planner → Executor)         │
├─────────────────────────────────────────┤
│     Storage Engine Interface (KV API)   │
├─────────────────────────────────────────┤
│         WiredTiger Engine               │
│  B-Trees │ MVCC │ Cache │ Journal       │
├─────────────────────────────────────────┤
│         OS / File System                │
└─────────────────────────────────────────┘
```

---

## 2. WiredTiger — The Storage Engine

WiredTiger (WT) is a high-performance, MVCC-based storage engine originally developed as an independent project (acquired by MongoDB in 2014). It is the default and primary storage engine.

### 2.1 Data Model Inside WiredTiger

WT stores data in B-trees (for collections and indexes) or LSM trees (optional, less common). Each collection maps to a B-tree stored in a `.wt` file. The catalog maps MongoDB collection namespaces → WT table URIs.

```
Collection:  db.orders           → table:collection-5-17293847234
Index:       db.orders.status_1  → table:index-6-17293847234
```

### 2.2 MVCC — Multi-Version Concurrency Control

WiredTiger implements **document-level MVCC**. Every write creates a new version of the document with a timestamp. Older versions are retained until no active snapshot requires them. Conceptually similar to PostgreSQL's heap MVCC but at the document level.

**Read Snapshot:** Each reader gets a consistent snapshot by reading the latest committed version at or before their read timestamp. Readers never block writers; writers never block readers.

**Commit Timestamps:** WiredTiger uses a Hybrid Logical Clock (HLC) to assign timestamps. MongoDB ties these to the oplog timestamp, enabling point-in-time reads.

**Visibility Rules:** A version is visible to transaction T if its commit timestamp ≤ T's read timestamp. Uncommitted versions are invisible to other transactions — standard SI behavior.

```
Timeline:
  T_write1 commits at ts=100   → version v1
  T_write2 commits at ts=150   → version v2

  T_read with read_ts=120 sees v1 (ts=100 ≤ 120)
  T_read with read_ts=160 sees v2 (ts=150 ≤ 160)
  T_write3 uncommitted         → invisible to all readers
```

### 2.3 B-Tree Internals

WiredTiger uses a page-based B-tree. Pages are the unit of I/O and caching.

| Page Type | Contents |
|-----------|----------|
| **Internal pages** | Keys + pointers to child pages. Drive tree navigation. |
| **Leaf pages** | Actual document data (on-disk format) + update lists (in-memory delta chain for MVCC). |
| **Overflow pages** | Large values exceeding a single page boundary. |

Each leaf page maintains an **update list** — a linked list of modifications made to documents since the last checkpoint. This is how MVCC versions are tracked in memory before reconciliation writes them to disk.

```
Leaf Page (on-disk image from last checkpoint)
  └── Update List (in-memory, newest first)
        ├── v3: {status: "shipped"} @ ts=200 (uncommitted T_active)
        ├── v2: {status: "processing"} @ ts=150 (committed)
        └── v1: {status: "pending"} @ ts=100 (committed, in base page)
```

### 2.4 Checkpointing

WiredTiger performs a checkpoint every **60 seconds** (configurable) or when the journal reaches a threshold. A checkpoint is a consistent snapshot of the entire database written to disk, making data files self-consistent without the journal.

**Checkpoint process:**
1. Walk the B-tree, find dirty pages
2. Reconcile dirty pages — apply update lists to create clean page images
3. Write clean pages to disk
4. Update root page pointer **atomically**
5. Old checkpoint root remains valid until new one is complete (crash-safe)

**Why this matters:** Recovery after crash replays the journal only from the last checkpoint — not the beginning of time. Startup is fast even with terabytes of data.

```
Disk State:
  checkpoint_N    (stable, complete)
  checkpoint_N+1  (in-progress or just committed)
  journal/        (WAL entries since checkpoint_N)

On crash recovery:
  1. Find last valid checkpoint (checkpoint_N)
  2. Replay journal entries since checkpoint_N
  3. B-trees restored to consistent state
```

### 2.5 Write-Ahead Log (Journal)

WiredTiger's journal is a WAL stored in the `/journal` directory. Every write is first written to the journal before being applied to the in-memory B-tree. The journal is written sequentially and fsynced:
- Every **100ms** by default (background)
- **Immediately** on commit when `writeConcern: {j: true}`

**Journal entry contents:** operation type, collection/index URI, modified BSON or key-value, commit timestamp.

**`j: true` writeConcern:** Forces fsync of the journal before acknowledging to client. Guarantees the write survives a hard crash — this is the durability knob.

**Recovery path:**
```
Crash → restart
  → replay journal entries since last checkpoint
  → B-trees restored to consistent state
  → open for business
```

### 2.6 WiredTiger Cache

WiredTiger maintains its own in-memory cache, **independent of the OS page cache**.

- **Default size:** 50% of RAM minus 1 GB, minimum 256 MB
- **Not** the Linux page cache — disabling transparent huge pages is recommended

| Cache Entry Type | Description |
|-----------------|-------------|
| **Clean pages** | Read from disk, unmodified. Can be evicted freely. |
| **Dirty pages** | Modified since last checkpoint. Must be reconciled before eviction. |
| **Update lists** | Per-page MVCC chains. Can grow large under write-heavy workloads. |

**Eviction policy:** LRU-like with a dedicated eviction server thread. Additional eviction threads spin up when cache pressure exceeds thresholds:

```
< 80% full   → no eviction
80–95% full  → background eviction threads active
> 95% full   → application threads stall to evict
              (this is the #1 source of P99 latency spikes in production)
```

**Block manager** handles disk block allocation. Maintains a free block list for space reuse. Manual compaction: `db.runCommand({compact: 'collection'})`.

---

## 3. Document Storage — BSON

MongoDB stores documents as **BSON (Binary JSON)** — a binary encoding that extends JSON with typed fields: Date, ObjectId, Binary, Decimal128, Regex, and more.

### 3.1 BSON Wire Format

A BSON document = 4-byte total size + type-key-value elements + null terminator byte.

```
\x1b\x00\x00\x00   ← total document size (27 bytes)
\x02               ← type: string (0x02)
name\x00           ← field name (C-string, null-terminated)
\x07\x00\x00\x00   ← string value length (7 bytes)
Pramod\x00         ← string value + null
\x00               ← document terminator
```

BSON is **random-access efficient** — you can skip elements to find a field without parsing the entire document. Critical for projection queries where you only need a subset of fields.

### 3.2 Document Storage on Disk

In WiredTiger, each document is stored as a key-value pair:

- **Key:** The `_id` field value (or internal RecordId)
- **Value:** The full BSON document

Documents within a page are compressed together (not individually) using **snappy** (default), **zlib**, or **zstd** compression.

### 3.3 RecordId and Clustered Collections

Each document has an internal **RecordId** (not the same as `_id`).

- **Standard collection:** RecordId is an internal 64-bit integer. Secondary indexes store `(indexed_key, RecordId)` tuples — index lookup → RecordId → collection B-tree fetch (2-tree traversal, similar to InnoDB non-covering index).
- **Clustered collection (MongoDB 5.3+):** RecordId IS the `_id`. Documents are physically ordered by `_id` on disk. Huge I/O win for range queries on `_id`. Similar to InnoDB's clustered primary key.

### 3.4 Index Types and Storage

| Index Type | Description | Notes |
|------------|-------------|-------|
| Single-field | `{field: 1}` or `{field: -1}` | Basic ascending/descending |
| Compound | `{a: 1, b: 1, c: -1}` | ESR rule applies |
| Multikey | Array field indexed | One entry per array element |
| Text | Full-text inverted index | Separate text index per collection |
| Geospatial | `2dsphere` (GeoJSON) or `2d` (legacy) | Geohash-based |
| Hashed | Hash of field value | Required for hash shard key |
| Partial | Index with filter expression | Smaller, faster for subset queries |
| Sparse | Only indexes docs with field present | Doesn't index null/missing |
| TTL | Auto-delete docs after expiry | Background thread, approximate |
| Wildcard | `{"$**": 1}` — indexes all fields | Flexible schema, larger index |

**Covered queries:** If all projected fields are in the index, MongoDB skips the collection B-tree fetch entirely — single-tree traversal only.

---

## 4. ACID Transactions — Deep Dive

MongoDB was historically ACID only at the single-document level. Multi-document ACID transactions were introduced in **MongoDB 4.0** (replica sets) and extended to **sharded clusters in 4.2**.

### 4.1 Single-Document Atomicity

MongoDB's document model encourages embedding related data. Single-document writes (`updateOne`, `insertOne`, `deleteOne`) are always ACID — no explicit transaction needed. This is still the recommended design pattern for performance.

### 4.2 Multi-Document ACID Transactions

#### Atomicity

All writes within a transaction are **buffered in-memory** (WiredTiger update list) until commit. On commit, all changes are applied atomically. On abort (or timeout — default 60 seconds), all buffered changes are discarded. The oplog entry for a committed multi-document transaction is written as a single `opApplyOps` entry, ensuring atomic replication.

#### Consistency

MongoDB enforces JSON Schema validation at the collection level. Unique index constraints are enforced — violation causes transaction abort. Referential integrity is application-level (no foreign keys).

#### Isolation — Snapshot Isolation (SI)

MongoDB uses **Snapshot Isolation**. Each transaction gets a read timestamp assigned at start (or at first read). All reads within the transaction see a consistent snapshot at that timestamp.

**Write-Write conflicts:** If T1 and T2 both write to the same document and T1 commits first, T2 receives a `WriteConflict` error on its next write attempt. T2 must retry. MongoDB drivers automatically retry transactions on WriteConflict.

```
T1: read doc_A → modify doc_A → commit (ts=200) ✓
T2: read doc_A → modify doc_A → WRITE CONFLICT → retry
                                    ↑
                         T1 already committed at ts=200
                         T2's modification conflicts
```

**⚠️ Write Skew is possible:** MongoDB SI is NOT Serializable. Write skew anomaly:

```
T1: reads (balance_A=500, balance_B=500) → withdraws 400 from A → commits
T2: reads (balance_A=500, balance_B=500) → withdraws 400 from B → commits
Result: A=100, B=100 (total=200, started at 1000) ← Correct? Depends on invariant.
If invariant is A+B >= 600, both transactions saw total=1000, both committed, violated.
```

For serializability, use application-level locking (`findAndModify` to acquire a sentinel document lock).

**Causally Consistent Sessions:** MongoDB provides causal consistency across operations via causality tokens (`operationTime`, `clusterTime`) exchanged between client and server. Guarantees: read-your-own-writes, monotonic reads, monotonic writes.

#### Durability

Controlled by `writeConcern` at the transaction level. `{w: 'majority', j: true}` is the strongest: acknowledged only after a majority of replica members have journaled the commit. Survives any single node failure.

### 4.3 Transaction Execution — Step by Step

```javascript
session.startTransaction({ readConcern: 'snapshot', writeConcern: {w:'majority', j:true} })
// Server assigns read timestamp = latest stable snapshot timestamp

db.accounts.updateOne({_id: 'A'}, {$inc: {balance: -100}})
// Write buffered in WT update list — NOT applied to B-tree yet
// If doc already locked by concurrent txn → WriteConflict error thrown

db.accounts.updateOne({_id: 'B'}, {$inc: {balance: +100}})
// Same — buffered in update list

session.commitTransaction()
// 1. WT applies all buffered writes atomically with commit timestamp
// 2. Oplog entry written (single opApplyOps document)
// 3. Wait for majority of replicas to apply + journal (w:majority, j:true)
// 4. Acknowledge to client
```

### 4.4 ReadConcern Levels

| ReadConcern | Behavior | Use Case |
|-------------|----------|----------|
| `local` | Read primary's current state. May read data that rolls back if primary crashes before replication. | Fastest, weakest guarantee |
| `available` | Like `local` but can return orphaned docs during chunk migration. Never use in production. | Sharded cluster edge cases only |
| `majority` | Read only data acknowledged by majority. Prevents reading data that could be rolled back. | Most common safe read |
| `linearizable` | Reflects all writes completed before read starts. Requires primary contact. May wait. Implies majority. | Strongest consistency, highest latency |
| `snapshot` | Consistent snapshot from transaction start timestamp. Only for transactions. | Multi-document transactions |

### 4.5 Non-ACID Operations

| Operation | Atomicity Level | Risk |
|-----------|-----------------|------|
| `insertOne / updateOne / deleteOne` | Full document ACID | None |
| `bulkWrite` without transaction | Per-operation atomic | Partial writes on failure |
| `updateMany / deleteMany` without transaction | Per-document atomic | Concurrent readers see intermediate state |
| `insertMany` with `ordered: false` | Per-document atomic | Holes in insert sequence on error |

---

## 5. Replication

MongoDB uses **Replica Sets** as the fundamental unit of replication and HA. Typically: 1 primary + 2 secondaries (or 4 secondaries + 1 arbiter for odd vote count).

### 5.1 Oplog — The Replication Engine

The oplog (`local.oplog.rs`) is a **capped collection** recording every write in an idempotent, replayable form.

**Oplog entry structure:**

```javascript
{
  ts: Timestamp(1693000001, 1),  // seconds + ordinal (HLC-based)
  t:  NumberLong(5),             // election term
  op: 'u',                       // i=insert, u=update, d=delete, c=command, n=noop
  ns: 'ecommerce.orders',        // namespace
  ui: UUID('...'),               // collection UUID (survives rename)
  o:  { $v: 2, diff: { u: { status: 'shipped' } } },  // operation
  o2: { _id: ObjectId('...') },  // query (for updates)
  wall: ISODate('...')           // wall clock time
}
```

**Oplog is idempotent:** Replaying an entry multiple times produces the same result as applying once. Critical for crash recovery during replication.

**Oplog window:** Since it's capped, old entries are overwritten. If a secondary falls behind more than the oplog window, it needs a full initial sync. Size for 24–72 hours of write volume minimum.

### 5.2 Replication Mechanics

Secondaries maintain a **long-running tailing cursor** against the primary's oplog.

```
Primary writes
  → WiredTiger B-tree
  → local.oplog.rs (capped collection)
      ↓ (tailing cursor)
  Secondary fetches oplog batches
  → Writes to its own oplog
  → Apply threads apply ops to WiredTiger (parallel per-document ordering)
  → lastApplied timestamp advances
```

**Parallel batch writer:** Operations on different documents are applied in parallel. Operations on the same document are applied in order (document-level ordering guarantee). Implemented via a prepare→apply→commit pipeline that groups ops by document key.

### 5.3 Elections and Raft

MongoDB's election protocol is Raft-based with modifications.

| Raft Property | MongoDB Implementation |
|--------------|----------------------|
| **Terms** | `t` field in oplog. Each election increments term. One vote per term per node. |
| **Log matching** | Candidate wins only if its oplog ≥ majority voters' oplog (compared by `(term, timestamp)`). Prevents stale node from winning. |
| **Leader lease** | Primary periodically pings secondaries. If no quorum responds, steps down. |
| **Pre-vote** | Candidate checks it can win before incrementing term (reduces unnecessary elections). |

**Majority writes and rollback:**

```
3-node replica set: Primary P, Secondaries S1, S2

Scenario (w:1 write — dangerous):
  P accepts write W at ts=300 (not yet replicated)
  P crashes
  S1 elected as new primary (hasn't seen W)
  Old P restarts, detects oplog divergence
  → Rolls back W to /rollback directory
  → W is LOST

Scenario (w:majority write — safe):
  P accepts write W, replicates to S1
  Both P and S1 have W (majority of 3)
  P crashes
  S1 wins election (has W in oplog, matches log requirement)
  → W survives
```

### 5.4 Read Preferences

| Mode | Reads From | Tradeoff |
|------|-----------|----------|
| `primary` (default) | Always primary | Consistent, higher primary load |
| `primaryPreferred` | Primary if available, else secondary | Reads during primary failover |
| `secondary` | Any secondary | Possibly stale, reduces primary load |
| `secondaryPreferred` | Secondary if available, else primary | Best for read scaling |
| `nearest` | Lowest network latency member | Geo-distributed read optimization |

---

## 6. Sharding

MongoDB's sharding horizontally partitions data across multiple **shards** (each shard is a replica set). Three components: **mongos routers**, **Config Server Replica Set (CSRS)**, and **data shards**.

### 6.1 Architecture

```
Client
  ↓
mongos (stateless router, multiple instances)
  ├── reads cluster metadata from CSRS cache
  └── routes queries to shard(s)

CSRS (Config Server Replica Set)
  ├── cluster metadata: chunk → shard mapping
  ├── database/collection configs
  └── balancer lock

Shard 1 (Replica Set)    Shard 2 (Replica Set)    Shard N (Replica Set)
  [chunk 1-100]            [chunk 101-200]           [chunk 201-N]
```

### 6.2 Shard Keys and Partitioning

The shard key divides the data space into **chunks** (default max 128 MB). Each chunk assigned to one shard. The **balancer** migrates chunks to maintain even distribution.

#### Range Sharding

Adjacent shard key values → same chunk. Efficient for range queries (1–2 shards). Susceptible to hotspots with monotonically increasing keys (ObjectId, timestamps, auto-increment).

```
Shard key: { created_at: 1 }

Chunk 1: [MinKey, 2024-01-01) → Shard A
Chunk 2: [2024-01-01, 2024-06-01) → Shard B
Chunk 3: [2024-06-01, MaxKey) → Shard C

Problem: All new inserts go to Chunk 3 → Shard C hotspot
```

#### Hash Sharding

Shard key is hashed (MD5-based). Even distribution across shards — no hotspots. But range queries become scatter-gather.

```
Shard key: { _id: "hashed" }

hash(ObjectId("aaa")) = 0x3F2A → Shard B
hash(ObjectId("aab")) = 0xC1B3 → Shard A
hash(ObjectId("aac")) = 0x7E44 → Shard C
→ Uniform distribution regardless of insert pattern
```

#### Zone Sharding

Tag ranges of shard key values to specific shards. Used for data locality (EU data on EU shards), tiered storage, or manual balancing.

```
Shard key: { region: 1, _id: 1 }
Zone "EU":  region IN ["DE", "FR", "UK"] → EU shards
Zone "US":  region IN ["US", "CA"]       → US shards
```

### 6.3 Query Routing

| Query Type | Routing | Cost |
|-----------|---------|------|
| **Targeted** | Includes shard key → mongos routes to specific shard(s) | O(1) shards |
| **Scatter-gather** | No shard key → mongos fans out to ALL shards | O(n shards) |
| **Broadcast + merge** | Complex aggregation ($lookup, $group non-shard-key) → split pipeline: shard pipeline + merger on mongos | O(n shards) + merge cost |

```javascript
// Targeted (shard key = { customerId: 1 })
db.orders.find({ customerId: 'C123' })   // → 1 shard

// Scatter-gather
db.orders.find({ status: 'pending' })    // → all shards, merge results

// Range scan on shard key
db.orders.find({ customerId: { $gte: 'C100', $lte: 'C200' } })
// → may hit 1–3 shards depending on chunk boundaries
```

### 6.4 Chunk Migration

```
Balancer detects imbalance → initiates migration

1. Source shard begins cloning chunk data to destination shard
2. Ongoing writes during migration tracked in source's migration mod log
3. Destination applies mod log to catch up to source
4. Critical section (brief write lock on chunk):
   - Final sync of mod log
   - CSRS metadata updated: chunk now on destination
5. Source starts async range deleter (removes orphaned docs)
```

During migration, reads are correctly routed via CSRS metadata. Orphan docs on source are not returned because mongos uses authoritative metadata. `readConcern: majority` reads are safe during migration.

### 6.5 Cross-Shard Transactions — 2PC

```
mongos coordinates 2-Phase Commit:

Phase 1 — Prepare:
  mongos → Shard A: "prepare txn T123"
  mongos → Shard B: "prepare txn T123"
  Each shard:
    - Buffers all writes
    - Acquires document locks
    - Persists prepare record to oplog
    - Votes: yes/no

Phase 2 — Commit or Abort:
  All voted yes → mongos: "commit T123" → shards apply writes
  Any voted no  → mongos: "abort T123"  → shards discard buffers

Transaction Coordinator (TC):
  - First shard to receive a write becomes TC
  - TC decision persisted to config.transactions before Phase 2
  - If TC crashes → recovered from storage → Phase 2 re-executed
  - Guarantees fault-tolerant commit
```

Cross-shard transactions are higher latency than single-shard (extra round trip for Phase 1). Design your shard key to colocate related documents on the same shard when possible.

---

## 7. Is MongoDB Columnar?

**No. MongoDB is fundamentally row/document-oriented.**

Each BSON document is stored as a contiguous unit on disk. All fields of a document are stored together. This contrasts with columnar stores (Parquet, Redshift, BigQuery, ClickHouse) where each column is stored separately.

### Row vs Column Storage

```
Row-oriented (MongoDB):
  Doc1: { name:"Alice", age:30, city:"NYC", salary:90000 }
  Doc2: { name:"Bob",   age:25, city:"SFO", salary:80000 }
  Doc3: { name:"Carol", age:35, city:"CHI", salary:95000 }
  → All fields stored contiguously per document

Columnar (Parquet/Redshift):
  name column:   [Alice, Bob, Carol]
  age column:    [30, 25, 35]
  city column:   [NYC, SFO, CHI]
  salary column: [90000, 80000, 95000]
  → Each column stored separately, same-type values compressed together
```

**Implications:**
- MongoDB OLTP (read/write entire documents): ✅ Excellent
- MongoDB OLAP (aggregate `salary` across 100M docs): ❌ Reads entire documents for 1 column → 10–100x more I/O than columnar

### WiredTiger Page Compression

WiredTiger compresses **pages** (groups of documents), not individual columns. Snappy/zstd works on byte patterns but is not column-aware. Columnar stores achieve 10–100x better compression because identical values in a column (e.g., status: "active" repeated 1M times) compress trivially.

### Exception: Time-Series Collections (MongoDB 5.0+)

MongoDB's only columnar pivot. Time-series collections use a **bucketing strategy**:

```
Measurements with same (meta, time_bucket) → stored in one bucket document
Within bucket: field values stored in column-like compressed format
  - Delta encoding for timestamps
  - Bitpacking for numeric values
  - Dictionary encoding for repeated strings
```

This is significantly more efficient for IoT/metrics workloads — 5–10x compression improvement, 60–80% reduction in document count. But it is a **specialized collection type**, not the general storage model.

**Bottom line:** Use MongoDB for OLTP. For large-scale analytics, use ClickHouse, BigQuery, Redshift, or DuckDB. MongoDB Atlas has a columnar store integration (Atlas Data Federation / Federated Query) for analytical workloads.

---

## 8. MongoDB vs Other NoSQL Databases

### 8.1 Comparison Matrix

| Database | Model | Consistency | Transactions | Sharding | Best For |
|----------|-------|------------|--------------|----------|----------|
| **MongoDB** | Document (BSON) | Strong (tunable) | Multi-doc ACID (4.0+) | Auto range/hash | General OLTP, flexible schema |
| **Cassandra** | Wide-column (SSTable) | Eventual (tunable AP) | LWT (single-partition CAS only) | Consistent hash ring | Write-heavy, time-series, global multi-region |
| **DynamoDB** | Document + KV | Strong or eventual | Transactions (2PC, 100-item limit) | Automatic (opaque) | Serverless, AWS-native, predictable scale |
| **Redis** | KV + data structures | Strong (single-node) | MULTI/EXEC (optimistic) | Hash slots (Redis Cluster) | Caching, sessions, pub-sub, leaderboards |
| **Neo4j** | Graph (nodes + edges) | Strong (ACID) | Full ACID (Cypher) | Manual federation | Connected data, pathfinding, recommendations |
| **Elasticsearch** | Document (inverted index) | Eventual (near-RT) | None | Index shards | Full-text search, log analytics |
| **HBase** | Wide-column (LSM) | Strong (row-level) | Single-row ACID | Region-based | Hadoop ecosystem, huge sparse tables |
| **ClickHouse** | Columnar | Eventual (async replication) | Limited | Distributed tables | OLAP, analytics at scale |

### 8.2 MongoDB vs Cassandra — Deep Comparison

These are frequently compared but architecturally very different.

#### CAP Theorem Positioning

```
MongoDB:   CP — Consistency + Partition tolerance
           (Primary steps down during partition if it can't reach quorum)

Cassandra: AP — Availability + Partition tolerance
           (Accepts writes on any node during partition, resolves conflicts later)
```

#### Write Model

| | MongoDB (WiredTiger) | Cassandra |
|-|---------------------|-----------|
| Structure | B-tree with update lists | LSM tree (MemTable → SSTable) |
| Write path | Update page in cache, journal WAL | Append to MemTable + CommitLog |
| Read path | B-tree traversal, MVCC version check | MemTable → SSTable merge read |
| Deletes | In-place (MVCC tombstone) | Tombstone (resolved at compaction) |
| Compaction | Page reconciliation at checkpoint | SSTable compaction (expensive) |
| Random writes | B-tree random I/O (mitigated by cache) | Sequential (LSM converts to sequential) |

#### Consistency Model

```
Cassandra tunable consistency (quorum levels):
  ONE   — fastest, weakest (may read stale)
  QUORUM — ceil(RF/2 + 1) nodes must agree
  ALL   — all replicas must respond

Cassandra QUORUM read + QUORUM write achieves "strong consistency"
BUT: last-write-wins (LWW) based on wall clock → clock skew = data loss

MongoDB w:majority, readConcern:majority:
  Strict majority-based quorum, no LWW conflicts,
  Raft-based leader election prevents split-brain
```

#### Transactions

```
MongoDB:   Full ACID multi-document transactions
           (any collection, any shard, 60s timeout, 16MB limit)

Cassandra: Lightweight Transactions (LWT) only
           - Uses Paxos consensus
           - Single partition only (same partition key)
           - ~5-10x slower than normal writes
           - No multi-partition transactions
```

#### Leaderless vs Leader-Based

```
Cassandra (leaderless):
  + Any node accepts writes → lower write latency
  + Multi-region active-active naturally
  - LWW conflict resolution → last write wins (can lose data)
  - Repairs needed (nodetool repair) for eventual consistency
  - No global ordering of writes

MongoDB (leader-based):
  + Strong consistency out of the box
  + Total ordering of writes via oplog
  - All writes must reach primary → primary is bottleneck
  - Primary failover = 10-30s downtime window
  - Multi-region active-active requires Application-Level routing
```

### 8.3 MongoDB vs DynamoDB

| | MongoDB | DynamoDB |
|-|---------|----------|
| Query language | Rich aggregation pipeline, $lookup, text, geo | Primary key + GSI only; PartiQL for complex |
| Schema | Flexible, schema validation optional | Flexible (but access patterns drive design) |
| Operations | Self-managed or Atlas (managed) | Fully serverless managed |
| Transactions | ACID, 16MB limit | ACID, 100-item limit |
| Indexes | Rich (compound, text, geo, wildcard, partial) | Primary key + up to 20 GSI + 5 LSI |
| Cost model | Compute + storage (predictable) | Per RCU/WCU (spiky workload = expensive) |
| Change streams | Change Streams (oplog-based) | DynamoDB Streams |
| Global tables | Atlas multi-region (complex) | Native global tables (active-active) |

### 8.4 MongoDB vs Elasticsearch

These are sometimes compared for search use cases.

```
MongoDB:
  - Text search via $text operator and text indexes
  - Inverted index stored as a WiredTiger B-tree
  - Limited relevance scoring (basic TF-IDF)
  - Good for: simple keyword search within an OLTP application

Elasticsearch:
  - Purpose-built inverted index (Lucene)
  - Advanced relevance scoring (BM25, vector similarity)
  - Powerful full-text query DSL (match, fuzzy, phrase, facets)
  - Near-real-time (NRT) search (1s refresh lag)
  - Not ACID, not for primary data store
  - Good for: search-first applications, log analytics (ELK stack)
```

**Common pattern:** MongoDB as primary store + Elasticsearch as search index, synced via Change Streams.

---

## 9. Change Streams

Change Streams are MongoDB's **CDC (Change Data Capture)** mechanism — a real-time stream of change events from the oplog, with resume tokens for exactly-once delivery.

```javascript
// Collection-level change stream
const pipeline = [{ $match: { operationType: { $in: ['insert', 'update'] } } }];
const stream = collection.watch(pipeline, { fullDocument: 'updateLookup' });

stream.on('change', (event) => {
  console.log(event.operationType);      // insert / update / delete / replace
  console.log(event.fullDocument);       // current document state
  console.log(event.updateDescription); // delta: { updatedFields, removedFields }
  console.log(event._id);               // resume token
});

// Resume after restart (exactly-once)
const stream = collection.watch(pipeline, { resumeAfter: lastResumeToken });
```

**Internals:** Change streams open an aggregation pipeline that tails the oplog and translates raw oplog entries into user-friendly change event documents. The resume token = oplog timestamp of last processed event.

**Sharded cluster change streams:** mongos coordinates across all shards, merging events in oplog timestamp order → globally consistent ordered stream.

**At-least-once vs exactly-once:** Change streams provide at-least-once delivery. For exactly-once, persist the resume token atomically with your processing result (e.g., in the same MongoDB transaction if writing back to MongoDB).

---

## 10. Performance Patterns & Gotchas

### 10.1 Index Design — ESR Rule

**Equality → Sort → Range** is the canonical MongoDB index design rule.

```
Query: db.users.find({status:'active', age:{$gte:25}}).sort({name:1})

Bad index:  {age:1, status:1, name:1}
  → Range on age first = many entries to scan for sort

Good index: {status:1, name:1, age:1}
  → Equality: status filters to small set
  → Sort: name already ordered in index = no in-memory sort
  → Range: age scanned within the filtered+sorted subset
```

### 10.2 Aggregation Pipeline Optimization

The query planner optimizer rewrites pipeline stages automatically:

```javascript
// MongoDB optimizer rewrites this:
db.orders.aggregate([
  { $group: { _id: "$customerId", total: { $sum: "$amount" } } },
  { $match: { total: { $gt: 1000 } } },
  { $sort: { total: -1 } },
  { $limit: 10 }
])

// Into this (pushes $match before $group where possible):
// [$match on shard key if available] → [$group] → [$match on total] → [$sort+$limit=Top-K]

// $limit is pushed before $sort for Top-K optimization:
// Instead of sorting ALL documents then taking top 10,
// maintains a min-heap of size 10 → O(n log k) vs O(n log n)
```

### 10.3 WiredTiger Cache Pressure — #1 Production Issue

**Symptoms:** P99 latency spikes to seconds, `serverStatus.wiredTiger.cache` dirty bytes growing, eviction threads at 100%.

**Causes:**
- Working set > WT cache size
- Long-running transactions with many dirty pages
- Compaction running concurrently
- `updateMany` on millions of documents

**Solutions:**
```bash
# Increase WT cache (add to mongod.conf)
storage:
  wiredTiger:
    engineConfig:
      cacheSizeGB: 20  # Set explicitly instead of relying on 50% default

# Tune eviction thresholds (advanced)
storage:
  wiredTiger:
    engineConfig:
      configString: "eviction=(threads_min=4,threads_max=8)"
```

**Monitoring:**
```javascript
db.serverStatus().wiredTiger.cache
// Watch: "bytes currently in the cache" vs "maximum bytes configured"
// Watch: "pages evicted by application threads" > 0 → you have a problem
// Watch: "unmodified pages evicted" vs "modified pages evicted"
```

### 10.4 Write Amplification in Long Transactions

Long-running transactions cause update list growth in WiredTiger cache:

```
Transaction touches 10,000 documents over 45 seconds:
  → 10,000 update list entries in WT cache
  → Each entry holds the old + new BSON
  → Cache pressure → aggressive eviction → latency spikes for concurrent ops

MongoDB enforces 60s timeout (transactionLifetimeLimitSeconds) for this reason.
```

**Pattern:** Keep transactions short. For bulk operations needing atomicity, use the `ordered` bulkWrite pattern with application-level retry logic rather than one giant transaction.

### 10.5 Shard Key Anti-Patterns

```
Anti-pattern 1: Monotonically increasing key (ObjectId, timestamp)
  → All inserts to last chunk on one shard → hotspot
  Fix: Use hash sharding or compound shard key with hashed component

Anti-pattern 2: Low cardinality shard key (e.g., status: "active"/"inactive")
  → Only 2 possible chunks max → can never balance
  Fix: Add another field to compound shard key for higher cardinality

Anti-pattern 3: Array field as shard key
  → Multikey indexes cannot be shard keys
  Fix: Use a scalar field or a sub-document field

Anti-pattern 4: Shard key that forces scatter-gather for all queries
  → Every query hits all shards
  Fix: Choose shard key that matches your most common query predicate
```

### 10.6 Explain Plan Reading

```javascript
db.collection.find({status:'active', created:{$gt: ISODate('...')}})
  .explain('executionStats')

// Key fields to check:
{
  queryPlanner: {
    winningPlan: {
      stage: "FETCH",            // COLLSCAN = no index (bad), IXSCAN = index used (good)
      inputStage: {
        stage: "IXSCAN",
        indexName: "status_1_created_1",
        direction: "forward",
        indexBounds: { ... }
      }
    }
  },
  executionStats: {
    nReturned: 150,              // docs returned
    totalKeysExamined: 155,      // index keys scanned (should be close to nReturned)
    totalDocsExamined: 150,      // docs fetched (0 = covered query)
    executionTimeMillis: 3       // wall time
  }
}
// Red flags:
//   totalKeysExamined >> nReturned → poor index selectivity
//   totalDocsExamined >> nReturned → large in-memory filter after index scan
//   stage: "COLLSCAN"            → missing index
//   stage: "SORT"                → in-memory sort (missing sort in index)
```

---

## 11. Quick Reference Summary

| Topic | Key Detail |
|-------|-----------|
| **Storage Engine** | WiredTiger (default) — B-tree, MVCC, page-based I/O |
| **Document Format** | BSON — binary JSON with typed fields, stored as K-V in WT B-tree |
| **Journal (WAL)** | Sequential writes to `/journal`, fsynced every 100ms or on `j:true` commit |
| **Cache** | WT cache — 50% RAM by default, LRU eviction, separate from OS page cache |
| **Checkpoint** | Every 60s — consistent snapshot of B-tree written to disk |
| **MVCC** | Document-level MVCC, HLC timestamps, update lists per page |
| **Transactions** | ACID multi-doc (4.0+), Snapshot Isolation, WriteConflict on contention |
| **Isolation Level** | Snapshot Isolation — **NOT Serializable**, write skew possible |
| **ReadConcern** | `local` / `majority` / `linearizable` / `snapshot` — latency vs consistency tradeoff |
| **WriteConcern** | `w:1` (fast, lossy) / `w:majority` (safe) / `j:true` (durable on crash) |
| **Replication** | Replica Set, Raft-based elections, oplog tailing, majority write concern |
| **Oplog** | Capped collection in `local.oplog.rs`, idempotent entries, HLC timestamps |
| **Sharding** | Range or hash partitioning, mongos router, CSRS metadata |
| **Cross-shard txn** | 2PC with durable coordinator, higher latency than single-shard |
| **Columnar?** | No — row/document-oriented. Columnar behavior only in time-series collections. |
| **vs Cassandra** | MongoDB: CP, B-tree, full ACID. Cassandra: AP, LSM, no multi-partition txn |
| **vs DynamoDB** | MongoDB: richer queries, self-op or Atlas. DynamoDB: serverless, AWS-native |
| **Change Streams** | CDC from oplog, resume tokens, at-least-once delivery |
| **#1 Production Issue** | WiredTiger cache eviction pressure → P99 latency spikes |
| **ESR Rule** | Index design: Equality fields → Sort fields → Range fields |

---

*MongoDB version references: 4.0 (multi-doc ACID), 4.2 (sharded ACID), 5.0 (time-series), 5.3 (clustered collections), 7.0+ (current stable)*
