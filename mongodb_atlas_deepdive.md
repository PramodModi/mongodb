# MongoDB Atlas — Complete Deep Dive
### Fully Managed Cloud Database Platform: Architecture, Services, Internals & AI

---

## Table of Contents
1. [What Is Atlas? The Platform Philosophy](#1-what-is-atlas-the-platform-philosophy)
2. [Organizational Structure: Orgs → Projects → Clusters](#2-organizational-structure-orgs--projects--clusters)
3. [Cluster Tiers & Infrastructure](#3-cluster-tiers--infrastructure)
4. [Multi-Cloud, Multi-Region Deployments](#4-multi-cloud-multi-region-deployments)
5. [Networking & Security](#5-networking--security)
6. [Atlas Search — Apache Lucene Inside MongoDB](#6-atlas-search--apache-lucene-inside-mongodb)
7. [Atlas Vector Search — HNSW, ANN, RAG](#7-atlas-vector-search--hnsw-ann-rag)
8. [Search Nodes — Dedicated Search Infrastructure](#8-search-nodes--dedicated-search-infrastructure)
9. [Auto-Scaling: Reactive & Predictive](#9-auto-scaling-reactive--predictive)
10. [Backups, PITR & Disaster Recovery](#10-backups-pitr--disaster-recovery)
11. [Atlas Stream Processing](#11-atlas-stream-processing)
12. [Atlas Data Federation & Online Archive](#12-atlas-data-federation--online-archive)
13. [Atlas Charts](#13-atlas-charts)
14. [Monitoring, Observability & Alerts](#14-monitoring-observability--alerts)
15. [Atlas CLI, Terraform & IaC](#15-atlas-cli-terraform--iac)
16. [Atlas for Agentic AI & RAG Pipelines](#16-atlas-for-agentic-ai--rag-pipelines)
17. [Well-Architected Framework: 5 Pillars](#17-well-architected-framework-5-pillars)
18. [Quick Reference](#18-quick-reference)

---

## 1. What Is Atlas? The Platform Philosophy

MongoDB Atlas is a **fully managed, multi-cloud database platform** launched in 2016. By 2024 it represents ~70% of MongoDB Inc.'s revenue. It is not just a hosted MongoDB — it is a converged data platform that layers managed infrastructure on top of MongoDB and adds:

- Full-text search (Apache Lucene)
- Vector search (HNSW-based ANN)
- Stream processing (Apache Flink-based)
- Online archival to object storage
- Data federation across heterogeneous sources
- Charts and BI tooling
- Edge computing support

The core thesis: **eliminate the need for a separate search engine, a separate vector database, a separate stream processor, and a separate archive tier** — converge all these into one platform where operational data, search indexes, and vector embeddings live together and stay synchronized automatically.

```
┌─────────────────────────────────────────────────────────────────────┐
│                       MongoDB Atlas Platform                        │
├──────────────┬──────────────┬──────────────┬────────────────────────┤
│  Operational │   Full-Text  │   Vector     │   Stream               │
│  Database    │   Search     │   Search     │   Processing           │
│  (WiredTiger)│  (Lucene/    │  (HNSW/      │   (Flink-based)        │
│              │   mongot)    │   mongot)    │                        │
├──────────────┴──────────────┴──────────────┴────────────────────────┤
│  Data Federation │ Online Archive │ Charts │ Edge Server            │
├──────────────────────────────────────────────────────────────────────┤
│  Multi-Cloud: AWS  │  Google Cloud  │  Azure                        │
└──────────────────────────────────────────────────────────────────────┘
```

**Key differentiator vs self-managed MongoDB:** Atlas manages OS patching, MongoDB version upgrades, replica set configuration, failover, backups, certificate rotation, and scaling. You define what you want, Atlas reconciles the actual state to match.

---

## 2. Organizational Structure: Orgs → Projects → Clusters

Atlas has a three-level hierarchy that maps to access control, billing, and network isolation boundaries.

```
Organization (Org)
  ├── Billing is aggregated at this level
  ├── Users & Teams defined here
  ├── Org-wide roles (Org Owner, Org Member, etc.)
  │
  └── Project (1 or many per Org)
        ├── Network peering / Private Link per project
        ├── IP access lists per project
        ├── Database users scoped per project
        ├── Alerts & monitoring per project
        │
        └── Cluster (1 or many per Project)
              ├── Replica Set or Sharded Cluster
              ├── Cloud provider + region(s)
              ├── Tier: M0 (free) → M10 → M200+ (dedicated)
              └── All data + indexes + change streams
```

**Design guidance:**
- One project per environment (dev/staging/prod) — this enforces network and IAM isolation.
- One project per application or bounded context if you want clean billing separation.
- Multiple clusters per project is fine for separating workloads (OLTP vs analytics) within the same network boundary.
- Service accounts (introduced 2024) provide programmatic org-level access across projects — preferred over API keys for automation.

---

## 3. Cluster Tiers & Infrastructure

### 3.1 Tier Overview

Every Atlas cluster is a **minimum 3-node replica set** (for HA). The tier determines vCPU, RAM, default storage, and max connections.

| Tier | RAM | vCPU | Default Storage | Max Connections | Notes |
|------|-----|------|----------------|----------------|-------|
| **M0** | Shared | Shared | 512 MB | 500 | Free tier. Not for production. |
| **Flex** (M2/M5) | Shared | Shared | 2–5 GB | 500 | Low-cost, shared infra. Replacing M2/M5. |
| **M10** | 2 GB | 2 | 10 GB | 1,500 | Burstable CPU. Dev/test only. |
| **M20** | 4 GB | 2 | 20 GB | 3,000 | Burstable CPU. Low-traffic prod. |
| **M30** | 8 GB | 2 | 40 GB | 3,000 | First true production tier. |
| **M40** | 16 GB | 4 | 80 GB | 6,000 | Standard production. |
| **M50** | 32 GB | 8 | 160 GB | 16,000 | High-memory workloads. |
| **M60** | 64 GB | 16 | 320 GB | 32,000 | Large datasets. |
| **M80** | 128 GB | 32 | 750 GB | 96,000 | Very large. |
| **M200** | 256 GB | 64 | 3 TB | 128,000 | Largest standard tier. |
| **M400 NVMe** | 512 GB | 64 | Local NVMe SSD | 128,000 | Low-latency I/O intensive. |

**Important tier behaviors:**
- M10 and M20 run on **burstable CPU infrastructure** — sustained load causes CPU throttling. Never run real production workloads here long-term.
- M30+ gets dedicated, non-burstable CPU. First real production tier.
- WiredTiger cache sizing by tier: **M30 and below get 25% of RAM** for WT cache; **M40+ get 50%+ of RAM**. This is critical — an M30 with 8 GB RAM only has ~2 GB WT cache.
- Storage ratio enforced: M10–M40 = 60:1 disk-to-RAM. M50+ = 120:1. So to run 3 TB disk on M50 (32 GB RAM), the math works: 3072 GB / 32 GB = 96:1 (within M50's 120:1 limit).

### 3.2 Node Types Per Cluster

Within a cluster, you can have different node roles:

```
Electable nodes (3 or 5):
  → Can become primary. Participate in elections. Hold full data.
  → Default configuration.

Read-only nodes (optional, 0+):
  → Cannot become primary. Never vote. Always secondary.
  → For read scaling — route read-heavy queries here.
  → Can be in a different region.

Analytics nodes (optional, 0+):
  → Read-only secondary. Tagged for analytical workloads.
  → Use readPreference: { mode: 'secondary', tagSets: [{ nodeType: 'ANALYTICS' }] }
  → Isolated from OLTP traffic — analytics queries don't compete with app.

Hidden nodes (M10+):
  → Invisible to drivers (not in replica set topology returned to clients).
  → Used for backups, analytics, or other dedicated workloads.
```

### 3.3 NVMe Storage Option

For latency-sensitive, high-throughput workloads on AWS, Atlas offers NVMe clusters (M40 NVMe, M50 NVMe, etc.) backed by locally attached NVMe SSDs instead of EBS. Characteristics:
- Significantly lower I/O latency and higher IOPS than EBS-backed clusters
- Storage size is fixed per tier (cannot be independently scaled)
- Backup uses cloud backup (snapshots); hourly backup limited to once per 12 hours
- Not eligible for storage auto-scaling (fixed local disk)

### 3.4 Storage and IOPS Configuration

```
Storage configuration options (M10+):
  - General Purpose SSD (default): EBS gp3 on AWS. Delivers baseline IOPS 99% of time.
  - Provisioned IOPS (M30+, AWS only): EBS io1/io2. Delivers provisioned IOPS 99.9% of time.
    → Use when P90 latency consistency matters more than burst capacity.

IOPS range: Tied to storage size.
  Example: M30 with 40 GB = 120 IOPS default, up to 3000 provisioned.
           M50 with 1 TB  = 3000 IOPS default, up to 16000 provisioned.

Low CPU variants (suffix -Low):
  → Half the vCPUs of the General tier at the same storage/RAM.
  → For memory-bound workloads with low CPU demand (e.g., large read cache).
  → Example: M40-Low = 2 vCPUs vs M40 General = 4 vCPUs.
```

---

## 4. Multi-Cloud, Multi-Region Deployments

### 4.1 Single-Region (Standard)

3 electable nodes in 3 availability zones within one region. RPO=0 (no data loss) if majority writeConcern used. RTO=10–30 seconds (election + failover).

```
AWS us-east-1:
  ├── Node 1 (Primary) — us-east-1a
  ├── Node 2 (Secondary) — us-east-1b
  └── Node 3 (Secondary) — us-east-1c
```

### 4.2 Multi-Region (Single Cloud)

Nodes spread across multiple regions. Enables regional failover — survive a full region outage. Primary election respects region priority.

```
AWS:
  ├── 3 electable nodes — us-east-1 (preferred primary region)
  ├── 2 electable nodes — us-west-2 (failover)
  └── 0+ read-only nodes — eu-west-1 (read scaling for EU)

Election priority: us-east-1 nodes have higher priority.
After us-east-1 fails:
  → us-west-2 nodes elect new primary (~15s)
  → EU read-only nodes continue serving reads (readPreference: secondary)
```

### 4.3 Multi-Cloud (Cross-Cloud Replication)

Atlas is the **only managed MongoDB service** that supports replicating data across AWS, Azure, and Google Cloud natively — within the same replica set.

```
Replica Set spanning 3 clouds:
  ├── 3 nodes on AWS us-east-1    (primary region)
  ├── 2 nodes on Azure eastus     (secondary)
  └── 2 nodes on GCP us-east1    (tertiary)

Use case: Avoid vendor lock-in. Survive full cloud provider outage.
Tradeoff: Cross-cloud replication latency (inter-cloud network) is higher than same-cloud.
w:majority writes must propagate across that latency before acknowledging.
```

### 4.4 Global Clusters (Zone-Based Sharding)

For globally distributed applications that need data locality — e.g., GDPR requires EU customer data stays in EU.

```
Global Cluster with 2 zones:
  Zone "Americas":
    ├── 3 nodes in AWS us-east-1
    └── 2 nodes in AWS us-west-2

  Zone "Europe":
    ├── 3 nodes in Azure westeurope
    └── 2 nodes in GCP europe-west1

Shard key: { region: 1, _id: 1 }
Zone mapping:
  region: "US" | "CA" | "BR" → Americas zone
  region: "DE" | "FR" | "UK" → Europe zone

Result: EU customer documents physically reside in EU nodes.
Cross-zone queries (analytics) routed by mongos but usually avoided.
```

### 4.5 Election Behavior Across Regions

In a multi-region cluster, the primary is placed based on **member priority**. Atlas lets you set priority per region. If the primary region goes down, a secondary region with the next-highest priority wins the election — provided it has the votes (needs quorum of all electable nodes).

**Critical gotcha:** If you have 3 nodes in region A and 2 in region B, and region A loses connectivity to region B, region A has the quorum (3 of 5 votes) and keeps the primary. Region B's 2 nodes step down (can't form quorum) and stop accepting writes. This is the correct CP behavior — you never have a split-brain, but region B is unavailable for writes during the partition.

---

## 5. Networking & Security

### 5.1 Network Isolation Options

| Option | Mechanism | Use Case |
|--------|-----------|----------|
| **IP Access List** | Allowlist of CIDR blocks/IPs | Basic. Fine for dev. Not enterprise grade. |
| **VPC Peering** | Peer Atlas VPC with your AWS/GCP/Azure VNet | Traffic stays in cloud backbone. No internet. |
| **Private Endpoint (PrivateLink)** | One-way endpoint into Atlas from your VPC | Most secure. No peering needed. No CIDR conflicts. |
| **Private Endpoint + PrivateLink** | AWS PrivateLink / Azure Private Link / GCP PSC | Recommended for production. |

**Private Endpoint architecture:**
```
Your VPC                            Atlas VPC
  ├── App Servers                     ├── mongod (Primary)
  │     │                             ├── mongod (Secondary)
  │     │ Private IP                  └── mongod (Secondary)
  │     ▼                                       ▲
  ├── Private Endpoint NIC ───────────────────► PrivateLink Service
  │   (in your subnet, your IP)                 (Atlas managed)
  └── No internet traversal
```

Key property: Traffic from your VPC to Atlas uses private IPs through the cloud backbone. The Atlas cluster does not need to be in your network — PrivateLink creates a one-directional injection point. You don't peer networks, you don't expose CIDR blocks, and there's no route table pollution.

### 5.2 Authentication & Authorization

**Database Users (not Atlas users):** Separate from Atlas UI users. Database users authenticate to the MongoDB database layer.

Authentication mechanisms:
- SCRAM-SHA-256 (default) — username/password
- X.509 certificates — mutual TLS, certificate stored in Atlas
- AWS IAM authentication — EC2/Lambda roles authenticate without static credentials
- LDAP / Active Directory integration (M10+)

**RBAC — Built-in Roles:**

| Role | Permissions |
|------|------------|
| `atlasAdmin` | Full cluster admin |
| `readWriteAnyDatabase` | Read/write all DBs |
| `readAnyDatabase` | Read all DBs |
| `dbAdmin` | Admin on specific DB |
| `read` / `readWrite` | On specific DB |
| Custom roles | Granular privileges on specific collections, actions |

**Temporary credentials:** Atlas can issue short-lived X.509 credentials for database users — rotating automatically. Preferred over long-lived static passwords.

### 5.3 Encryption

| Layer | Detail |
|-------|--------|
| **Encryption in transit** | TLS 1.2+ mandatory for all connections. Cannot be disabled. |
| **Encryption at rest** | AES-256. Enabled by default using cloud provider keys (AWS KMS, Azure Key Vault, GCP KMS). |
| **Customer-Managed Keys (CMK)** | Bring Your Own Key (BYOK). Atlas encrypts with your key from your KMS. If key revoked → cluster enters terminal state → data inaccessible. |
| **Queryable Encryption (QE)** | MongoDB 7.0+. Field-level encryption where encrypted data is searchable. Uses Client-Side Field Level Encryption (CSFLE). Data encrypted client-side, never decrypted on server. Only client with the key can read. |

**Queryable Encryption internals:** QE uses a combination of deterministic encryption (for equality queries) and randomized encryption (for high-security fields). The encrypted field value is stored alongside encrypted metadata that lets MongoDB evaluate predicates without seeing the plaintext. The server sees ciphertext; the client performs encryption/decryption. Atlas never has access to plaintext for QE-protected fields.

### 5.4 Auditing

Atlas provides database-level audit logs for M10+ clusters. Every authentication attempt, collection operation, and admin command can be logged to:
- Atlas (view in UI)
- AWS S3 / Azure Blob / GCP Cloud Storage (push-based export)
- Third-party SIEM via Atlas log forwarding

Audit filter is configurable — avoid logging high-volume read operations to keep log volume manageable.

---

## 6. Atlas Search — Apache Lucene Inside MongoDB

### 6.1 Architecture: mongot

Atlas Search is powered by **mongot** — a Java process running Apache Lucene, co-located on every node of the Atlas cluster.

```
Each Atlas cluster node:
  ┌─────────────────────────────────┐
  │           Atlas Node            │
  │  ┌────────────┐  ┌───────────┐  │
  │  │  mongod    │  │  mongot   │  │
  │  │(WiredTiger)│  │ (Lucene)  │  │
  │  │            │  │           │  │
  │  │  oplog ────────► Change   │  │
  │  │            │  │  Listener │  │
  │  │            │  │     │     │  │
  │  │            │  │  Lucene   │  │
  │  │            │  │  Indexes  │  │
  │  └────────────┘  └───────────┘  │
  └─────────────────────────────────┘
```

**Sync mechanism:** mongot tails the oplog via an internal change stream. Every insert/update/delete in mongod is replicated to the Lucene index by mongot with a slight lag (near-real-time, typically milliseconds to low seconds). On dedicated Search Nodes (see Section 8), mongot runs on separate compute from mongod.

**Query execution path:**

```
Client
  → mongod (receives $search aggregation stage)
  → mongod sends query to mongot (local IPC or network to search node)
  → mongot executes Lucene query → returns (document_ids, scores)
  → mongod fetches full documents from WiredTiger by _id
  → mongod applies remaining pipeline stages ($project, $limit, etc.)
  → Result returned to client
```

### 6.2 Index Definition

A Search index is defined in JSON — separate from MongoDB indexes (which are WiredTiger B-trees). Search indexes build incrementally as data changes.

```json
{
  "name": "default",
  "definition": {
    "mappings": {
      "dynamic": true,
      "fields": {
        "title": {
          "type": "string",
          "analyzer": "lucene.english",
          "searchAnalyzer": "lucene.standard",
          "multi": {
            "keywordAnalyzer": {
              "type": "string",
              "analyzer": "lucene.keyword"
            }
          }
        },
        "price": {
          "type": "number"
        },
        "category": {
          "type": "stringFacet"
        },
        "location": {
          "type": "geo"
        },
        "createdAt": {
          "type": "date"
        }
      }
    }
  }
}
```

`dynamic: true` — any field not explicitly mapped is auto-indexed using default analyzers. Good for development, expensive for large diverse documents. In production, set `dynamic: false` and explicitly map only the fields you search.

### 6.3 Analyzers

An analyzer defines the text processing pipeline: input text → tokens → index/query.

```
Input: "MongoDB Atlas Vector-Search"
       │
       ▼
  [Character Filter]  →  e.g., htmlStrip, mapping ("&" → "and")
       │
       ▼
  [Tokenizer]         →  standard: ["MongoDB", "Atlas", "Vector", "Search"]
                          whitespace: ["MongoDB", "Atlas", "Vector-Search"]
                          nGram: ["Mo", "Mon", "Mong", ...]
       │
       ▼
  [Token Filters]     →  lowercase:    ["mongodb", "atlas", "vector", "search"]
                          stopword:     ["mongodb", "atlas", "vector", "search"] (no stopwords here)
                          stemming:     ["mongodb", "atla", "vector", "search"]
                          edgeGram:     ["m", "mo", "mon", "mong", ...] (for autocomplete)
       │
       ▼
  Lucene Inverted Index: { "mongodb": [doc1], "atlas": [doc1, doc3], ... }
```

Built-in analyzers:

| Analyzer | Behavior | Use Case |
|----------|----------|----------|
| `lucene.standard` | Whitespace + lowercase + punctuation removal | General text |
| `lucene.english` | Standard + English stemming + stopwords | English content search |
| `lucene.keyword` | No tokenization — entire field as one token | Exact match, sorting |
| `lucene.simple` | Lowercase + letter tokenization only | Simple text |
| `lucene.whitespace` | Splits on whitespace only | Code, IDs |
| Custom | Compose charFilters + tokenizer + tokenFilters | Full control |

### 6.4 Query Operators

Atlas Search queries are aggregation pipeline stages: `$search` or `$searchMeta`.

```javascript
// Full-text search with compound operators
db.products.aggregate([
  {
    $search: {
      index: "default",
      compound: {
        must: [
          { text: { query: "laptop", path: "name", fuzzy: { maxEdits: 1 } } }
        ],
        should: [
          { text: { query: "gaming", path: ["name", "description"], score: { boost: { value: 2 } } } },
          { near: { path: "createdAt", origin: new Date(), pivot: 2592000000 } }
        ],
        filter: [
          { range: { path: "price", gte: 500, lte: 2000 } },
          { text: { query: "US", path: "region", analyzer: "lucene.keyword" } }
        ],
        mustNot: [
          { text: { query: "refurbished", path: "condition" } }
        ]
      },
      highlight: { path: "description" },
      count: { type: "total" }
    }
  },
  { $project: { name: 1, price: 1, score: { $meta: "searchScore" }, highlights: { $meta: "searchHighlights" } } },
  { $limit: 20 }
])
```

**Autocomplete** uses edge-gram tokenization at index time, allowing prefix matching:
```javascript
{ $search: { autocomplete: { query: "mon", path: "name", fuzzy: { maxEdits: 1 } } } }
// Matches "MongoDB", "Monitor", "Money", etc.
```

**Facets** (using `$searchMeta`):
```javascript
db.products.aggregate([
  {
    $searchMeta: {
      facet: {
        operator: { text: { query: "laptop", path: "name" } },
        facets: {
          categoryFacet: { type: "string", path: "category" },
          priceFacet: { type: "number", path: "price", boundaries: [0,500,1000,2000,5000] }
        }
      }
    }
  }
])
// Returns: { count: { total: 1547 }, facet: { categoryFacet: [...buckets], priceFacet: [...buckets] } }
```

### 6.5 Relevance Scoring

Atlas Search uses Lucene's **BM25** scoring by default (replaced TF-IDF since Lucene 8+). BM25 is a probabilistic relevance model that accounts for term frequency saturation and document length normalization.

```
BM25 score for document d given query term t:
  score(d,t) = IDF(t) × (TF(t,d) × (k1+1)) / (TF(t,d) + k1 × (1 - b + b × |d|/avgdl))

  IDF(t)  = log((N - n(t) + 0.5) / (n(t) + 0.5) + 1)  [inverse document frequency]
  TF(t,d) = occurrences of t in d                        [term frequency]
  k1      = 1.2 (term freq saturation — diminishing returns)
  b       = 0.75 (length normalization)
  |d|     = document length in tokens
  avgdl   = average document length in collection
```

You can override and customize scoring:
```javascript
{ text: { query: "...", path: "title", score: { boost: { value: 3.0 } } } }  // multiply by 3
{ text: { query: "...", path: "title", score: { constant: { value: 5.0 } } } }  // fixed score
{ text: { query: "...", path: "title", score: { function: { multiply: [ { score: "relevance" }, { path: "popularityScore" } ] } } } }  // custom function
```

---

## 7. Atlas Vector Search — HNSW, ANN, RAG

### 7.1 Core Concept

Vector search finds documents whose stored embeddings are closest to a query embedding in high-dimensional space. Instead of exact keyword matching, it captures semantic similarity.

```
Traditional Search:
  Query: "automobile engine repair"
  Matches: documents containing those exact words

Vector Search:
  Query: "automobile engine repair"
  → Embed query → [0.23, -0.41, 0.87, ... 1536 dims]
  → Find closest stored embeddings
  Matches: "car motor maintenance", "vehicle drivetrain fix", etc.
  → Semantic understanding, not keyword matching
```

### 7.2 HNSW — The Index Algorithm

Atlas Vector Search uses **HNSW (Hierarchical Navigable Small World)** graphs for Approximate Nearest Neighbor (ANN) search. HNSW is the gold standard for vector search — it provides sub-linear query time with high recall.

```
HNSW Graph Structure:
  Layer 2 (sparse): ●─────────────────────●
                         long-range links
  Layer 1 (medium): ●──────●─────●────────●
  Layer 0 (dense):  ●─●─●──●─●─●─●──●─●──●
                    All vectors, short-range links

Query process:
  1. Start at random entry point in top layer
  2. Greedily walk toward query vector (take neighbor closest to query)
  3. When no neighbor is closer → descend one layer
  4. Repeat until Layer 0
  5. Beam search at Layer 0 → collect top-K candidates
  Result: ANN — approximate but ~95% as accurate as brute-force, orders of magnitude faster
```

**HNSW construction parameters (exposed in Atlas):**

```json
{
  "type": "vectorSearch",
  "fields": [{
    "type": "vector",
    "path": "embedding",
    "numDimensions": 1536,
    "similarity": "cosine",
    "hnsw": {
      "m": 16,              // max connections per node per layer
                            // ↑ m = better recall, more memory, slower build
      "efConstruction": 64  // size of dynamic candidate list during build
                            // ↑ efConstruction = better quality graph, slower build
    }
  }]
}
```

### 7.3 Similarity Metrics

| Metric | Formula | When to Use |
|--------|---------|-------------|
| `cosine` | cos(θ) = (A·B)/(‖A‖×‖B‖) | Normalized embeddings (most text/image models). Measures angle, not magnitude. |
| `dotProduct` | A·B | When embeddings are already L2-normalized. Mathematically equivalent to cosine when normalized. Faster. |
| `euclidean` | √Σ(aᵢ−bᵢ)² | When magnitude matters. Less common for text embeddings. |

### 7.4 ANN vs ENN

| | ANN (Approximate NN) | ENN (Exact NN) |
|-|---------------------|----------------|
| Algorithm | HNSW graph traversal | Brute-force, scans all vectors |
| Recall | ~90–95% vs ENN | 100% |
| Latency | Sub-linear — O(log N) | Linear — O(N) |
| Use case | Production (millions+ vectors) | Testing, small datasets, offline evaluation |
| MongoDB param | `exact: false` (default) | `exact: true` |

```javascript
// ANN query (production)
db.articles.aggregate([
  {
    $vectorSearch: {
      index: "vector_index",
      path: "embedding",
      queryVector: [0.23, -0.41, 0.87, /* ... 1536 dims */],
      numCandidates: 150,  // HNSW ef parameter — how many candidates to explore
                           // Recommended: 10–20× the limit value
                           // ↑ numCandidates = ↑ recall, ↑ latency
      limit: 10,           // Number of results to return
      filter: { category: "technology", publishedAt: { $gte: ISODate("2024-01-01") } }
    }
  },
  {
    $project: {
      title: 1,
      score: { $meta: "vectorSearchScore" }  // 0.0 to 1.0 similarity score
    }
  }
])
```

### 7.5 Hybrid Search (Vector + Full-Text)

The most powerful pattern for RAG — combine semantic similarity with keyword precision:

```javascript
db.articles.aggregate([
  // Step 1: Vector search → get top semantic candidates
  {
    $vectorSearch: {
      index: "vector_index",
      path: "embedding",
      queryVector: embeddingOfQuery,
      numCandidates: 200,
      limit: 20
    }
  },
  { $addFields: { vectorScore: { $meta: "vectorSearchScore" } } },
  { $addFields: { _id_str: { $toString: "$_id" } } },

  // Step 2: Full-text search with $search (in separate pipeline branch via $unionWith)
  // Merge via RRF (Reciprocal Rank Fusion)

  // OR use Atlas Search $search with knnBeta operator + text operator
  // in a single $search stage (hybrid search in one stage — available in Atlas Search)
])
```

**Reciprocal Rank Fusion (RRF):** Atlas supports RRF natively for hybrid search. Given rank r from each system:
```
RRF_score = Σ 1 / (k + rank_in_system)   [k=60 typically]
```
This merges rankings from vector search and full-text search into a unified score without needing to normalize scores across systems.

### 7.6 Vector Quantization (Atlas 2024)

For large-scale deployments (billions of vectors), storing full float32 vectors is expensive. Atlas supports **binary quantization** — compressing each float32 (4 bytes) to 1 bit:

```
Original 1536-dim float32 vector: 1536 × 4 = 6,144 bytes per document
After binary quantization:        1536 / 8  = 192 bytes per document (32× reduction)

Tradeoff: ~95% recall vs full precision. For most production use cases, acceptable.
```

Also supports scalar quantization (float32 → int8), balancing compression and recall.

### 7.7 Automated Embedding (2025)

Atlas introduced **Automated Embedding** — one-click vector search where Atlas calls an external embedding model (Voyage AI, OpenAI, etc.) automatically when you insert/update documents. No separate embedding pipeline to manage:

```
Insert document → Atlas triggers embedding API → stores embedding → indexes in HNSW
                  (background, near-real-time)
```

---

## 8. Search Nodes — Dedicated Search Infrastructure

### 8.1 The Problem With Shared Compute

When mongot runs on the same node as mongod (shared architecture), vector and full-text search queries compete with OLTP queries for CPU and RAM. A large vector search can saturate CPU and cause OLTP latency spikes.

### 8.2 Search Node Architecture

Search Nodes are **separate compute instances** running only mongot, connected to the database nodes over the Atlas private network.

```
Before Search Nodes (shared):
  ┌──────────────────────────┐
  │   Atlas Node (mongod)    │
  │   + mongot (Lucene/HNSW) │ ← Search workload competes with OLTP
  │   CPU: 60% OLTP          │
  │         40% search       │
  └──────────────────────────┘

After Search Nodes (dedicated):
  ┌─────────────────┐      ┌──────────────────────────┐
  │  Database Node  │      │     Search Node           │
  │  mongod only    │ ◄──► │     mongot only           │
  │  CPU: OLTP      │      │     CPU: search queries   │
  │  100% dedicated │      │     Memory: search indexes│
  └─────────────────┘      └──────────────────────────┘
```

Benefits measured in practice:
- 40–60% decrease in query latency for search workloads
- Complete OLTP isolation — search load cannot affect OLTP P99
- Scale search nodes independently from database nodes
- Memory-optimized search nodes for vector-heavy workloads

### 8.3 Search Node Tiers

Search nodes have their own tiers (S20–S140+), sized by RAM and CPU. The right tier depends on:
- Number of search indexes
- Vector dimensions and quantity
- Query concurrency

```
S20 (general): 2 vCPU, 8 GB RAM  → Small full-text search
S30 (general): 4 vCPU, 16 GB RAM → Medium production
S50 (memory-optimized): 8 vCPU, 32 GB RAM → Vector search workloads
S140 (memory-optimized): 16 vCPU, 64 GB RAM → Large-scale vector (100M+ vectors)
```

---

## 9. Auto-Scaling: Reactive & Predictive

### 9.1 Reactive Auto-Scaling

Atlas monitors cluster metrics and scales up/down automatically within configured bounds.

**Scale-up triggers:**
- CPU normalized > 90% for a sustained period (M30+: 10 min; M10/M20: 20 min)
- Disk used > 90% of capacity → automatically increases storage (and tier if needed)

**Scale-down triggers (more conservative):**
- Average CPU < 50% for 1 hour
- Cluster has been active ≥ 2 weeks (prevents oscillation)
- Current tier > minimum configured tier

```
Auto-scaling configuration:
  minTier: M30
  maxTier: M80

Current state: M30 → CPU spikes to 95% for 10 minutes → scales to M40
Later:         M40 → CPU drops to 30% for 1 hour → scales back to M30
(Storage scaling is one-way only — disk never auto-shrinks)
```

**Important cascade:** If storage auto-scaling pushes storage beyond what the current tier supports, Atlas automatically raises the tier minimum. Example: M30 fills 480 GB → needs 600 GB → M40 required → minTier is raised to M40, preventing scale-down below M40.

### 9.2 Predictive Auto-Scaling (M30+)

For recurring cyclical workloads (daily peaks, weekly patterns), Atlas learns from historical CPU and memory trends and pre-scales before the load arrives — rather than waiting for the reactive threshold to trigger.

```
Workload pattern: 9am–6pm EST = high traffic; 6pm–9am = low
Traditional reactive: Latency spikes at 9am while waiting for scale-up trigger
Predictive: Atlas pre-scales at 8:45am based on learned pattern
```

Predictive scaling only applies to electable and read-only nodes, not search or analytics nodes.

### 9.3 Cluster Pausing

M10+ clusters can be **paused** when not in use (e.g., dev/test overnight):
- Atlas charges only for storage during pause
- No compute charges
- Automatic unpause on connection attempt (takes ~60 seconds)
- Can configure auto-pause after N minutes of inactivity

---

## 10. Backups, PITR & Disaster Recovery

### 10.1 Cloud Backup (Snapshot-Based)

Atlas Cloud Backup uses consistent snapshots of the WiredTiger data files + oplog. Snapshots are stored in cloud object storage (S3, Azure Blob, GCS) in the same region (or cross-region for DR).

```
Snapshot schedule (configurable):
  Hourly:   last 2 days
  Daily:    last 7 days
  Weekly:   last 4 weeks
  Monthly:  last 12 months

Cross-region backup: Copy snapshots to another region for DR.
Cross-cloud backup: Copy snapshots to a different cloud provider.
```

**How snapshots work:** Atlas triggers a WiredTiger checkpoint, then takes a filesystem-level snapshot (EBS snapshot on AWS). The snapshot is crash-consistent at the MongoDB level. No data is lost because the snapshot captures the fully checkpointed state.

### 10.2 Point-in-Time Recovery (PITR)

Beyond snapshots, Atlas continuously streams the **oplog** to object storage. This enables restore to any second within the PITR window (default: last 2 days, configurable up to 35 days).

```
PITR restore process:
  1. Atlas finds the nearest snapshot before the target timestamp
  2. Restores snapshot to a new cluster
  3. Replays oplog entries from snapshot time → target timestamp
  4. New cluster is consistent at target time

Use case: "We had a bad deploy at 14:37:22 UTC. Restore to 14:37:00 UTC."
RPO: ~1 second (oplog granularity)
RTO: Time to restore snapshot + replay oplog = typically 15–60 minutes
     depending on snapshot age and oplog volume
```

### 10.3 Backup Compliance Policy

For regulated industries, Atlas offers a **Backup Compliance Policy** — an org-level immutable policy that:
- Prevents backup deletion or modification
- Requires minimum retention periods
- Blocks cluster deletion without data retention confirmation
- Prevents downgrade to backup-incompatible tiers

Once enabled, even an Org Owner cannot disable it without MongoDB Support involvement — this is a compliance feature, not an operational convenience.

### 10.4 Serverless Backups

Flex/serverless cluster snapshots are automatically taken twice daily and retained for 2 days. No PITR (oplog streaming not available for shared-tier clusters).

---

## 11. Atlas Stream Processing

### 11.1 Architecture

Atlas Stream Processing (ASP) is a **managed Apache Flink environment** integrated with Atlas. It enables real-time processing of event streams without managing Flink infrastructure.

```
Event Sources:
  ├── Apache Kafka topics (Confluent, MSK, etc.)
  ├── MongoDB Atlas Change Streams
  └── HTTP endpoints (webhook ingestion)
           │
           ▼
  ┌────────────────────────────────────┐
  │   Atlas Stream Processing          │
  │   (Managed Apache Flink)           │
  │                                    │
  │   Pipeline:                        │
  │   $source → $match → $addFields    │
  │   → $lookup → $merge               │
  │                                    │
  │   Written in MongoDB Aggregation   │
  │   Pipeline syntax                  │
  └────────────────────────────────────┘
           │
           ▼
  Event Sinks:
  ├── MongoDB Atlas collection ($merge)
  ├── Kafka topic
  └── Atlas Data Lake
```

**Key differentiator:** ASP pipelines are written in **MongoDB aggregation pipeline syntax** — if you know MongoDB aggregation, you already know how to write streaming pipelines. No Flink DSL or Java/Python jobs required.

### 11.2 Stream Processing Patterns

```javascript
// Example: Real-time order enrichment pipeline
const pipeline = [
  // Source: Kafka topic "new_orders"
  { $source: { connectionName: "kafka_cluster", topic: "new_orders" } },

  // Filter: only process orders above threshold
  { $match: { amount: { $gte: 100 } } },

  // Enrich: lookup customer data from Atlas collection
  { $lookup: {
      from: { connectionName: "atlas_cluster", db: "ecommerce", coll: "customers" },
      localField: "customerId",
      foreignField: "_id",
      as: "customer"
  }},

  // Transform: add computed fields
  { $addFields: {
      processingTime: "$$NOW",
      tierDiscount: { $cond: [{ $eq: ["$customer.tier", "gold"] }, 0.1, 0 ] }
  }},

  // Sink: write enriched events to Atlas
  { $merge: {
      into: { connectionName: "atlas_cluster", db: "ecommerce", coll: "enriched_orders" }
  }}
];
```

### 11.3 Windowing & Aggregations

ASP supports tumbling, hopping, and session windows for time-based aggregations:

```javascript
// 5-minute tumbling window — count orders per region
{ $tumblingWindow: {
    interval: { size: 5, unit: "minute" },
    pipeline: [
      { $group: { _id: "$region", orderCount: { $count: {} }, totalRevenue: { $sum: "$amount" } } }
    ]
}}
```

---

## 12. Atlas Data Federation & Online Archive

### 12.1 Data Federation

Atlas Data Federation provides a **federated query layer** across multiple data sources — query them all with MongoDB aggregation syntax.

```
Sources:
  ├── Atlas cluster collections (hot data)
  ├── Atlas Online Archive (warm data, S3-backed)
  ├── AWS S3 buckets (Parquet, JSON, CSV, BSON)
  ├── Azure Blob Storage
  └── GCP Cloud Storage

Federated query:
db.getSiblingDB("federated_db").orders.aggregate([
  { $match: { createdAt: { $gte: ISODate("2023-01-01") } } }
  // ↑ Atlas automatically routes: recent orders → Atlas cluster
  //                               old orders → Online Archive / S3
])
```

Data Federation uses a **virtual collection** concept — one collection name maps to multiple physical sources. The federation layer handles query routing, data format parsing, and result merging.

### 12.2 Online Archive

Online Archive automatically tiers cold data from Atlas clusters to object storage (S3/GCS/Blob), reducing cluster storage costs while keeping data queryable.

```
Archival rule: Archive documents where
  { lastAccessedAt: { $lte: new Date(Date.now() - 90 * 24 * 60 * 60 * 1000) } }
  // Documents not accessed in 90 days → moved to S3 in compressed columnar format

Data on cluster (hot): Fast OLTP access, high cost
Data in archive (cold): MQL queryable via federation, low cost (~1/10 of cluster storage cost)
```

**Storage format:** Online Archive stores data in Parquet-like compressed format in object storage. This is one area where Atlas does use a columnar representation — but only for archived, read-mostly data. Write path still goes through the cluster.

---

## 13. Atlas Charts

Atlas Charts is a **built-in BI and visualization layer** — create dashboards directly from your Atlas data without exporting to external tools.

```
Data source: Atlas collection (live query)
Chart types: Bar, line, scatter, heatmap, geo maps, word cloud, table, pivot
Refresh: Real-time (auto-refresh interval configurable)
Sharing: Embed in app (iframe/SDK), share link, export PNG/PDF
Filtering: Interactive filters on dashboard
```

**Key use for engineers:** Rapid monitoring dashboards for application data. Instead of exporting metrics to Grafana, create a Charts dashboard directly on your operational collection. Useful for business metrics (orders/sec, error counts by type) that live in MongoDB documents.

---

## 14. Monitoring, Observability & Alerts

### 14.1 Built-in Metrics

Atlas exposes real-time and historical metrics for every cluster:

**WiredTiger & Storage:**
- `WT cache: bytes in use` / `WT cache: max bytes`  ← Critical for cache pressure
- `WT cache: dirty bytes` — dirty pages waiting for checkpoint
- `Disk IOPS (read/write)` — compare to provisioned IOPS ceiling
- `Disk Queue Depth` — > 1 indicates I/O saturation

**Query Performance:**
- `Query Targeting` — ratio of keys/docs scanned to returned. > 1000 = missing index.
- `Opcounters` (reads/writes/commands per second) — workload profile
- `Scan & Order` — queries doing in-memory sort (missing index for sort)

**Replication:**
- `Replication Lag` — seconds behind primary per secondary
- `Oplog Window` — how long until oplog wraps (seconds)

**Connections:**
- `Active connections` — current open connections
- Connection rate — approaching tier limit?

### 14.2 Performance Advisor

Atlas **Performance Advisor** analyzes the slow query log and recommends:
- Missing indexes to create
- Redundant indexes to drop
- Queries to optimize

It uses the MongoDB profiler (`db.system.profile`) internally and surfaces its findings in the UI with one-click index creation.

```
Example recommendation:
  "Create index { customerId: 1, createdAt: -1 } on collection 'orders'
   Impact: 47 slow queries would benefit (avg 1,340ms → estimated 3ms)"
  [Create Index Button]
```

### 14.3 Alerts

Atlas supports configurable alerts for any metric with multiple notification channels:

| Channel | Use Case |
|---------|---------|
| Email | Basic notifications |
| Slack | Team incident notifications |
| PagerDuty | On-call escalation |
| OpsGenie | Incident management |
| Webhook | Custom integrations, SIEM |
| Prometheus (push) | Export to your Prometheus/Grafana stack |

**Alert conditions examples:**
- `WT cache dirty bytes > 20%` → imminent cache pressure
- `Replication lag > 10s` → secondary falling behind
- `Disk IOPS > 80% of provisioned` → I/O saturation
- `Active connections > 80% of limit` → connection pool pressure
- `Query targeting ratio > 1000` → full collection scan occurring
- `Oplog window < 24h` → secondary may need initial sync soon

### 14.4 Prometheus Integration

Atlas can push metrics to a Prometheus endpoint. Scrape it from your Grafana stack for unified observability across Atlas and your own services.

```yaml
# Example Prometheus scrape config
scrape_configs:
  - job_name: 'mongodb-atlas'
    scrape_interval: 60s
    scheme: https
    basic_auth:
      username: '<atlas-user>'
      password: '<atlas-api-key>'
    static_configs:
      - targets: ['cloud.mongodb.com']
    metrics_path: '/prometheus/v1/groups/<groupId>/metrics'
```

---

## 15. Atlas CLI, Terraform & IaC

### 15.1 Atlas CLI

The Atlas CLI (`atlas`) provides full cluster lifecycle management:

```bash
# Create cluster
atlas clusters create myCluster \
  --provider AWS \
  --region US_EAST_1 \
  --tier M30 \
  --mdbVersion 7.0 \
  --backup

# Scale tier
atlas clusters update myCluster --tier M50

# Get connection string
atlas clusters connectionStrings describe myCluster

# Create database user
atlas dbusers create --username appUser --password s3cur3 \
  --role readWrite@myDB

# Create search index
atlas clusters search indexes create --clusterName myCluster \
  --file search-index-definition.json

# View slow queries
atlas performanceAdvisor slowQueryLogs list --clusterName myCluster
```

### 15.2 Terraform Provider

Atlas has a first-class Terraform provider for full IaC deployment:

```hcl
provider "mongodbatlas" {
  public_key  = var.atlas_public_key
  private_key = var.atlas_private_key
}

resource "mongodbatlas_cluster" "production" {
  project_id   = var.atlas_project_id
  name         = "production"
  cluster_type = "REPLICASET"

  provider_name               = "AWS"
  provider_region_name        = "US_EAST_1"
  provider_instance_size_name = "M30"
  mongo_db_major_version      = "7.0"

  auto_scaling_disk_gb_enabled = true

  backup_enabled               = true
  pit_enabled                  = true  # PITR
}

resource "mongodbatlas_database_user" "app_user" {
  project_id         = var.atlas_project_id
  username           = "app-service-account"
  auth_database_name = "$external"
  x509_type          = "MANAGED"  # Atlas-managed X.509

  roles {
    role_name     = "readWrite"
    database_name = "production_db"
  }
}

resource "mongodbatlas_private_endpoint" "main" {
  project_id    = var.atlas_project_id
  provider_name = "AWS"
  region        = "us-east-1"
}
```

### 15.3 Atlas Kubernetes Operator

For Kubernetes-native deployments, the Atlas Kubernetes Operator manages Atlas resources as Kubernetes CRDs:

```yaml
apiVersion: atlas.mongodb.com/v1
kind: AtlasDeployment
metadata:
  name: my-atlas-cluster
spec:
  projectRef:
    name: my-atlas-project
  deploymentSpec:
    name: production
    providerSettings:
      instanceSizeName: M30
      providerName: AWS
      regionName: US_EAST_1
    mongoDBMajorVersion: "7.0"
    backupEnabled: true
```

---

## 16. Atlas for Agentic AI & RAG Pipelines

Given your work on Agentic AI systems at ServiceNow, this section deserves depth.

### 16.1 Why Atlas is Compelling for Agentic Systems

Agentic AI systems need several data capabilities simultaneously:
1. **Episodic memory:** What happened in past sessions? (operational document store)
2. **Semantic memory:** What does this entity conceptually mean? (vector search)
3. **Working memory:** Current state of multi-step task (document store, fast writes)
4. **Tool context:** Structured data the agent queries (aggregation pipeline)
5. **Event reactivity:** Trigger agent on data changes (change streams)

MongoDB Atlas provides all 5 in one system — eliminating the fragmented architecture of Redis (cache) + Pinecone (vectors) + PostgreSQL (structured) + Kafka (events).

### 16.2 RAG Architecture on Atlas

```
Classic RAG on Atlas:
                                         ┌──────────────────┐
                                         │  Knowledge Base  │
  User Query                             │  (Atlas Cluster) │
     │                                   │                  │
     ▼                                   │  documents:      │
  [Embedding Model]                      │  { text: "...",  │
  (OpenAI/Voyage/etc.)                   │    embedding: [] │
     │                                   │    metadata: {}  │
     │ query_vector                      │  }               │
     ▼                                   └──────────────────┘
  $vectorSearch ─────────────────────────────────► HNSW
  + $search (hybrid)                              index
     │
     │ top-K documents (context)
     ▼
  [LLM Prompt]
  system: "Answer based on context"
  context: [top-K docs]
  user: original query
     │
     ▼
  LLM Response → User
```

**Production RAG query:**
```javascript
db.knowledgeBase.aggregate([
  {
    $vectorSearch: {
      index: "vector_index",
      path: "embedding",
      queryVector: queryEmbedding,
      numCandidates: 150,
      limit: 20,
      filter: {
        // Pre-filter: only search within relevant namespace
        namespace: "product_docs",
        language: userLocale
      }
    }
  },
  {
    $addFields: { vectorScore: { $meta: "vectorSearchScore" } }
  },
  {
    // Hybrid: also boost exact keyword matches
    $match: {
      $text: { $search: queryKeywords }
    }
  },
  {
    // Re-rank by recency + vector score
    $addFields: {
      finalScore: {
        $add: [
          { $multiply: ["$vectorScore", 0.7] },
          { $multiply: [{ $divide: [1, { $add: [{ $dateDiff: { startDate: "$updatedAt", endDate: "$$NOW", unit: "day" } }, 30] }] }, 0.3] }
        ]
      }
    }
  },
  { $sort: { finalScore: -1 } },
  { $limit: 5 },
  { $project: { text: 1, source: 1, finalScore: 1 } }
])
```

### 16.3 Agent Memory Architecture

For multi-turn agentic systems, Atlas can serve as the **cognitive memory store**:

```javascript
// Episodic memory — store conversation turns
db.episodicMemory.insertOne({
  agentId: "agent_123",
  sessionId: "session_456",
  timestamp: new Date(),
  role: "user",
  content: "How do I configure the API gateway?",
  embedding: await embed("How do I configure the API gateway?"),
  entities: ["API gateway", "configuration"],
  intent: "technical_question"
})

// Semantic memory recall — what has agent learned?
const memories = await db.semanticMemory.aggregate([
  {
    $vectorSearch: {
      path: "embedding",
      queryVector: await embed(currentQuery),
      numCandidates: 100,
      limit: 5,
      filter: { agentId: "agent_123" }  // agent-scoped memories
    }
  }
]).toArray()

// Working memory — current task state (atomic updates)
await db.workingMemory.updateOne(
  { agentId: "agent_123", taskId: "task_789" },
  {
    $set: { currentStep: "validate_credentials", status: "in_progress" },
    $push: { completedSteps: "parse_input" },
    $currentDate: { lastUpdated: true }
  },
  { upsert: true }
)
```

### 16.4 Change Streams as Agent Triggers

```javascript
// Agent wakes up when relevant data changes
const changeStream = db.workOrders.watch([
  { $match: {
      operationType: { $in: ["insert", "update"] },
      "fullDocument.priority": "CRITICAL",
      "fullDocument.assignedAgent": null  // unassigned critical orders
  }}
])

changeStream.on("change", async (event) => {
  const workOrder = event.fullDocument
  // Trigger agent to handle this work order
  await agentOrchestrator.dispatch({
    workOrderId: workOrder._id,
    priority: workOrder.priority,
    context: workOrder
  })
})
```

### 16.5 Semantic Caching

Reduce LLM API costs by caching responses for semantically similar queries:

```javascript
async function semanticCacheGet(query, threshold = 0.95) {
  const queryEmbedding = await embed(query)
  const cached = await db.semanticCache.aggregate([
    {
      $vectorSearch: {
        path: "queryEmbedding",
        queryVector: queryEmbedding,
        numCandidates: 20,
        limit: 1
      }
    },
    { $match: { score: { $gte: threshold } } },  // Only return if very similar
    { $project: { response: 1, score: { $meta: "vectorSearchScore" } } }
  ]).toArray()

  return cached.length > 0 ? cached[0].response : null
}

async function semanticCacheSet(query, response) {
  await db.semanticCache.insertOne({
    query,
    queryEmbedding: await embed(query),
    response,
    cachedAt: new Date(),
    // TTL index: auto-expire after 24 hours
    expiresAt: new Date(Date.now() + 24 * 60 * 60 * 1000)
  })
}
```

---

## 17. Well-Architected Framework: 5 Pillars

Atlas has a formal Well-Architected Framework (WAF) with five pillars. Here's the technical substance behind each.

### Pillar 1: Security

| Requirement | Atlas Implementation |
|-------------|---------------------|
| Zero-trust network | Private Endpoints (PrivateLink) — no public IP needed |
| Least privilege | Custom RBAC roles, collection-level permissions |
| Encryption everywhere | TLS mandatory, AES-256 at rest, BYOK/CMK |
| No plaintext secrets | AWS IAM auth, X.509 certificates, Queryable Encryption |
| Audit trail | Database audit logs → SIEM |
| MFA | Mandatory for Atlas UI users since 2024 |
| Secret scanning | Atlas never stores credentials in plaintext |

### Pillar 2: Operational Efficiency

| Practice | Tool |
|----------|------|
| IaC for all resources | Terraform provider, Atlas CLI, Kubernetes Operator |
| GitOps deployment | Terraform + CI/CD pipelines |
| Automated index management | Performance Advisor one-click index creation |
| Centralized monitoring | Prometheus integration → unified Grafana dashboard |
| Programmatic management | Atlas Admin API (full REST API for everything) |

### Pillar 3: Performance

| Pattern | Detail |
|---------|--------|
| Right-size tier | Use Performance Advisor, not guesswork |
| Working set in cache | Tier must have WT cache ≥ working set size |
| Analytics node isolation | Separate analytics node so OLAP queries don't hit OLTP |
| Search node isolation | Dedicate search nodes to prevent search→OLTP interference |
| Provisioned IOPS | For consistent P90 latency instead of burst-dependent baseline |
| Index design | ESR rule; covered queries; partial indexes for subsets |
| Connection pooling | Mandatory — never open per-request connections to Atlas |

### Pillar 4: Reliability

| Requirement | Atlas Implementation |
|-------------|---------------------|
| No single point of failure | Minimum 3-node replica set across 3 AZs |
| Region failure | Multi-region cluster: 3+2 node config across regions |
| Cloud failure | Multi-cloud cluster: nodes across AWS/GCP/Azure |
| Zero data loss | `w:majority, j:true` writeConcern |
| Fast recovery | PITR to any second; automated failover < 30s |
| Backup integrity | Atlas tests backup restorability automatically |
| Compliance backup | Backup Compliance Policy prevents deletion |

### Pillar 5: Cost Optimization

| Strategy | Technique |
|----------|-----------|
| Right-size | Start M30, use auto-scaling bounds; don't over-provision |
| Pause dev clusters | Auto-pause M10 dev clusters overnight |
| Online Archive | Tier cold data to object storage at 10% of cluster storage cost |
| Shared infrastructure | M0/Flex for dev/test — no compute cost |
| Optimize storage | Compact collections; use TTL indexes to auto-delete expired docs |
| Analytics node | Separate tier from OLTP — can be smaller tier |
| Reserved instances | Atlas supports reserved pricing for committed spend |

---

## 18. Quick Reference

| Topic | Key Detail |
|-------|-----------|
| **Platform** | Fully managed MongoDB + Search + Vector + Streams + Archive + Charts |
| **Org → Project → Cluster** | 3-level hierarchy for billing, IAM, and network isolation |
| **Minimum cluster** | 3-node replica set across 3 AZs |
| **Production-ready tiers** | M30+ (M10/M20 = burstable CPU, not for sustained prod) |
| **WT cache sizing** | M30 and below: 25% RAM. M40+: 50%+ RAM. |
| **Auto-scaling** | Reactive (CPU/disk thresholds) + Predictive (cyclical patterns) |
| **Private Endpoint** | PrivateLink injection — most secure network connectivity |
| **Atlas Search** | Powered by Apache Lucene via `mongot` process per node |
| **mongot** | Java process running Lucene, tails oplog via change stream to stay in sync |
| **Vector Search** | HNSW graph, ANN with ~95% recall, cosine/dotProduct/euclidean |
| **numCandidates** | ANN quality knob: 10–20× `limit`. Higher = better recall, higher latency. |
| **Search Nodes** | Dedicated mongot compute — 40–60% faster search, full OLTP isolation |
| **Binary Quantization** | 32× vector compression, ~95% recall — for billion-scale vectors |
| **Hybrid Search** | Vector + full-text combined via Reciprocal Rank Fusion (RRF) |
| **PITR** | Oplog streamed to object storage → restore to any second within window |
| **Stream Processing** | Managed Flink, written in MQL aggregation pipeline syntax |
| **Online Archive** | Auto-tier cold data to S3/GCS/Blob, queryable via Data Federation |
| **Agentic AI** | Atlas serves as unified cognitive store: episodic + semantic + working memory |
| **Semantic Cache** | Vector search on cached query embeddings to skip redundant LLM calls |
| **Terraform provider** | Full IaC for clusters, users, networking, indexes |

---

*Atlas version references: Atlas Search GA (2019), Vector Search GA (2023), Search Nodes GA (2024), Automated Embedding (2025), Stream Processing GA (2024). MongoDB 8.0 is the current default version in Atlas (2025).*
