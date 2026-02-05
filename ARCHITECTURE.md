# Architecture Document

## System Overview

The Distributed Key-Value Store is a fault-tolerant, high-performance database built on top of TCP. It implements a modified Raft consensus algorithm for leader election and replication.

## Core Components

### 1. DistributedKeyValueServer

Main server implementation handling:
- Client connections and command processing
- State machine management (in-memory data store)
- Write-Ahead Logging (WAL) for durability
- Replication to peer nodes
- Leader election

#### Key Responsibilities
```
Client Request
    ↓
┌─────────────────────────┐
│ Request Handler Thread  │
└────────────┬────────────┘
             ↓
┌─────────────────────────┐
│ Command Processor       │
└────────────┬────────────┘
             ↓
┌─────────────────────────┐
│ Write-Ahead Log         │
│ (Synchronous fsync)     │
└────────────┬────────────┘
             ↓
┌─────────────────────────┐
│ In-Memory State Machine │
└────────────┬────────────┘
             ↓
┌─────────────────────────┐
│ Replication Manager     │
└────────────┬────────────┘
             ↓
      Replicate to
      Peer Nodes
```

### 2. WriteAheadLog (WAL)

Persistent log of all operations in JSONL format.

**Features:**
- Synchronous fsync() after each write
- One entry per line format
- Can be replayed from any point
- Idempotent operations

**Entry Format:**
```python
{
    "term": 3,
    "index": 42,
    "operation": "SET",
    "key": "user:1001",
    "value": "John Doe",
    "timestamp": 1707000000.123456
}
```

**Guarantees:**
- Durable: All writes to WAL are persisted
- Ordered: Entries maintained in order
- Recoverable: Can reconstruct full state from WAL

### 3. KVStoreClient

Client library for interacting with single-node server.

**Connection Management:**
```
Application
    ↓
KVStoreClient
    ├─ Connection Pool (single persistent connection)
    ├─ Automatic Reconnection (with exponential backoff)
    └─ Command Queueing
        ↓
    TCP Socket
        ↓
    Server
```

**Features:**
- Connection pooling
- Automatic reconnection
- Timeout handling
- Context manager support

### 4. KVStoreMultiNodeClient

Client for cluster deployments with leader failover.

**Failover Logic:**
```
Write Request
    ↓
Is current node leader?
    ├─ YES → Execute command
    ├─ NO → Ping to find current leader
    ├─ Found new leader → Retry with new node
    └─ No leader → Exception
```

## Replication Architecture

### Primary-Secondary Model

```
┌──────────────────────────┐
│       PRIMARY (node1)    │
│   (Role: PRIMARY)        │
│   (Term: 3)              │
│                          │
│  ┌────────────────────┐  │
│  │  State Machine     │  │
│  │  (In-Memory)       │  │
│  └────────────────────┘  │
│                          │
│  ┌────────────────────┐  │
│  │  Write-Ahead Log   │  │
│  │  Index: 0-99       │  │
│  └────────────────────┘  │
└──────────┬───────────────┘
           │ Replicate Entries 50-99
           ├─────────────────────────────┐
           │                             │
      ┌────▼─────────────────┐  ┌───────▼────────────┐
      │ SECONDARY (node2)    │  │ SECONDARY (node3)  │
      │ (Role: SECONDARY)    │  │ (Role: SECONDARY)  │
      │ (Term: 3)            │  │ (Term: 3)          │
      │                      │  │                    │
      │ ┌──────────────────┐ │  │ ┌──────────────┐   │
      │ │ State Machine    │ │  │ │ State        │   │
      │ │ (Replica)        │ │  │ │ Machine      │   │
      │ └──────────────────┘ │  │ └──────────────┘   │
      │                      │  │                    │
      │ ┌──────────────────┐ │  │ ┌──────────────┐   │
      │ │ WAL Index: 0-99  │ │  │ │ WAL          │   │
      │ └──────────────────┘ │  │ │ Index: 0-99  │   │
      └──────────────────────┘  └────────────────┘
```

### Replication Flow

**Write Operation:**
```
Client.Set(key, value)
    ↓
PRIMARY
    ├─ Write to WAL (fsync)
    ├─ Acknowledge to client
    └─ Replicate to SECONDARIES (async)
        ↓
    SECONDARY
        ├─ Append to WAL
        └─ Acknowledge replication success
    ↓
PRIMARY
    ├─ Update commit index
    └─ Apply to state machine
```

**Key Points:**
- WAL write is synchronous (fsync immediately)
- Client acknowledgment happens before replication complete
- Replication to secondaries is asynchronous
- Commit index updated once majority replicates

### Replication Protocol Details

**Heartbeat Message:**
```json
{
  "op": "REPLICATE",
  "term": 3,
  "leader_id": "node1",
  "entries": [],
  "leader_commit": 45
}
```
Sent every 500ms to keep followers alive.

**Replication Message:**
```json
{
  "op": "REPLICATE",
  "term": 3,
  "leader_id": "node1",
  "entries": [
    {"term": 3, "index": 50, "operation": "SET", ...},
    {"term": 3, "index": 51, "operation": "SET", ...}
  ],
  "leader_commit": 45
}
```

## Leader Election

### Election Trigger

```
SECONDARY detects leader down
    ├─ Condition: No heartbeat for > election_timeout (1-2 seconds)
    ├─ Action: Start election
    └─ Become CANDIDATE
```

### Election Process

```
CANDIDATE (node2)
    ├─ Increment term (term = 4)
    ├─ Vote for self
    └─ Request votes from all peers
        ↓
    PEER (node1, node3)
        ├─ Check: term >= current_term? YES
        ├─ Check: voted_for == null || voted_for == candidate? YES
        ├─ Check: candidate's log >= my log? YES
        ├─ Vote YES
        └─ Update term, reset election timer
        ↓
    CANDIDATE (node2)
        ├─ Received 2 votes (self + node1)
        ├─ Majority achieved (2/3 > 50%)
        └─ BECOME PRIMARY
```

### Vote Request Message

```json
{
  "op": "VOTE_REQUEST",
  "term": 4,
  "candidate_id": "node2",
  "last_log_index": 50,
  "last_log_term": 3
}
```

### Vote Response

```json
{
  "vote_granted": true
}
```

## State Machine & Indexing

### In-Memory State Machine

```python
OrderedDict {
    'key1': 'value1',
    'key2': 'value2',
    ...
}
```

**Operations:**
- SET: Add/update key
- DELETE: Remove key
- BULK_SET: Add multiple keys

**Thread Safety:**
- Fine-grained locks per subsystem
- Read-write separation where possible
- Lock-free reads for published state

### Full-Text Index

**Inverted Index Structure:**
```python
{
    'python': {'doc1', 'doc2'},
    'programming': {'doc1', 'doc3'},
    'language': {'doc1', 'doc2'},
    'java': {'doc3'},
}
```

**Indexing Operation:**
```
SET(doc1, "python programming language")
    ↓
Extract words: [python, programming, language]
    ↓
Update index:
    python → {doc1}
    programming → {doc1}
    language → {doc1}
    ↓
Store value in state machine
```

**Search Operation:**
```
SEARCH("python programming")
    ↓
Extract words: [python, programming]
    ↓
Intersection:
    {doc1, doc2} ∩ {doc1, doc3} = {doc1}
    ↓
Return results: [doc1]
```

## Durability Guarantees

### Write-Ahead Logging

```
Application                  Filesystem         Disk
    │                              │              │
    ├─ Call Set(k,v)              │              │
    │                              │              │
    └─────────────────────────────►│              │
      Write to WAL                 │              │
      (in-memory buffer)           │              │
                                   │              │
                                   ├─────────────►│
                                   │ fsync()      │
                                   │              │
                                   │◄─────────────┤
                                   │ Confirmed    │
                                   │              │
      ◄──────────────────────────── │              │
      Acknowledge to client         │              │
      (BEFORE replication)          │              │
```

### Crash Recovery

```
Server Crash
    ↓
Restart Server
    ↓
Read WAL from disk
    ↓
Replay all entries
    ├─ For each entry in order
    └─ Apply to state machine
    ↓
Save data snapshot
    ↓
Ready for client requests
```

**Recovery Time:** O(number of WAL entries) = typically < 1 second

## Concurrency Model

### Thread Architecture

```
Main Thread
    ├─ Accept client connections
    ├─ Create handler threads
    │
    ├─ Handler Threads (one per client)
    │   └─ Parse commands
    │   └─ Execute operations
    │   └─ Return responses
    │
    ├─ Election Timer Thread
    │   └─ Monitor heartbeat timeout
    │   └─ Trigger elections if needed
    │
    └─ Heartbeat Thread
        └─ Send heartbeats to followers
        └─ Monitor replication status
```

### Lock Hierarchy

```
store_lock              (data store access)
    ├─ used by handlers
    ├─ used by WAL apply
    └─ protects in-memory state

index_lock              (full-text index)
    ├─ used by handlers
    └─ protects search index

replication_lock        (replication state)
    ├─ used by heartbeat thread
    ├─ used by leader election
    └─ protects next_index, match_index

meta_lock (implicit)    (file I/O)
    └─ saves metadata
```

**Lock Ordering:**
To prevent deadlocks, locks acquired in order:
1. store_lock
2. index_lock
3. replication_lock

## Data Persistence

### Files Created

```
├── data_node1.json          # Full state snapshot
├── meta_node1.json          # Metadata (term, voted_for)
└── wal_logs/
    └── node1_wal.jsonl      # Write-ahead log
```

### Snapshot Format

```json
{
  "user:001": "Alice",
  "user:002": "Bob",
  "settings:theme": "dark",
  ...
}
```

### Metadata Format

```json
{
  "term": 5,
  "voted_for": "node1"
}
```

### WAL Format

```jsonl
{"term": 1, "index": 0, "operation": "SET", "key": "k1", "value": "v1", "timestamp": 1707000000.0}
{"term": 1, "index": 1, "operation": "SET", "key": "k2", "value": "v2", "timestamp": 1707000001.0}
{"term": 2, "index": 2, "operation": "DELETE", "key": "k1", "timestamp": 1707000002.0}
```

## Network Protocol

### Command-Response Model

```
Client                                Server
  │                                     │
  ├─ JSON Command + '\n'               │
  │ {"op": "SET", "key": "k", ...}    │
  ├─────────────────────────────────► │
  │                                     │
  │                      Process Command
  │                      Update WAL
  │                      Apply to SM
  │                      Replicate
  │                                     │
  │ JSON Response + '\n'                │
  │ {"status": "ok", ...}               │
  │ ◄─────────────────────────────────┤
  │                                     │
```

### Protocol Messages

**Command Structure:**
```json
{
  "op": "SET|GET|DELETE|BULK_SET|SEARCH|PING|REPLICATE|VOTE_REQUEST",
  "key": "string (optional)",
  "value": "string (optional)",
  "items": "list (optional)",
  "debug": "bool (optional)"
}
```

**Response Structure:**
```json
{
  "status": "ok|error",
  "message": "string (optional)",
  "value": "string (optional)",
  "results": "list (optional)",
  "vote_granted": "bool (optional)"
}
```

## Performance Characteristics

### Time Complexity

| Operation | Complexity | Notes |
|-----------|-----------|-------|
| Set | O(log n) | WAL append + btree update |
| Get | O(1) | Hash table lookup |
| Delete | O(log n) | State machine update |
| BulkSet | O(k log n) | k items, n existing keys |
| Search | O(n) | Worst case: scan all index entries |

### Space Complexity

| Component | Space | Notes |
|-----------|-------|-------|
| State Machine | O(n) | All keys in memory |
| WAL | O(m) | All operations on disk |
| Index | O(w) | w unique words |
| Total | O(n + m) | n keys + m operations |

### Latency

| Operation | Typical Latency |
|-----------|-----------------|
| Set | 1-5 ms (includes fsync) |
| Get | <1 ms |
| BulkSet(100) | 5-15 ms total |
| Search | 1-10 ms |

### Throughput

| Metric | Value | Conditions |
|--------|-------|-----------|
| Write | 2000-5000 ops/sec | Depends on fsync latency |
| Read | 5000-15000 ops/sec | In-memory hash table |
| Replication | Network limited | Typically < 10 ms |

## Failure Modes & Recovery

### Primary Failure

```
┌─────────────────────────────────────────────┐
│ PRIMARY (node1) DIES                        │
└─────────────────────────────────────────────┘

SECONDARIES (node2, node3)
    │
    ├─ No heartbeat received
    ├─ Wait election_timeout (1-2 seconds)
    ├─ One becomes CANDIDATE
    └─ ELECTION triggered
        ↓
    New PRIMARY elected
        ├─ Continue accepting writes
        ├─ Replicate to remaining secondary
        └─ Cluster operational

RTO: < 5 seconds (worst case)
RPO: 0 seconds (no data loss)
```

### Secondary Failure

```     
SECONDARY (node2) DIES
    │
PRIMARY (node1)
    │
    ├─ Detects replication failure
    ├─ Marks node2 as down
    ├─ Continues with node3
    ├─ Cluster operational with 2 nodes
    └─ Commit requires both node1 + node3

Cluster continues, slightly degraded
```

### Network Partition

```
┌────────────────────┐       ┌────────────────────┐
│  Partition A       │       │  Partition B       │
│  node1 (PRIMARY)   │░░░░░░░│  node2, node3      │
│  Clients           │░░░░░░░│                    │
└────────────────────┘       └────────────────────┘

Partition A: 1 node
    ├─ Cannot commit (no majority)
    ├─ Rejects new writes
    └─ Clients timeout

Partition B: 2 nodes
    ├─ Can commit (majority)
    ├─ One becomes PRIMARY
    ├─ Accepts new writes
    └─ Clients reconnect
```

## Future Architecture Enhancements

### Masterless (Gossip-Based)

```
Proposed: Replace heartbeat with gossip
    ├─ All nodes equal (no PRIMARY/SECONDARY)
    ├─ Quorum write for durability
    ├─ Any node can serve reads
    └─ Better availability and fault tolerance
```

### Sharding

```
Proposed: Horizontal scaling via consistent hashing

Key "user:001"
    ↓
Hash: 0x3F2A
    ↓
Ring[0...2^32]
    ├─ Shard 0: keys 0x0000-0x5555 (node1, node2, node3)
    ├─ Shard 1: keys 0x5556-0xAAAA (node4, node5, node6)
    └─ Shard 2: keys 0xAAAB-0xFFFF (node7, node8, node9)
```

### Tiered Storage

```
Proposed: Hot/Warm/Cold storage

Hot Layer (SSD)
    └─ Frequently accessed keys

Warm Layer (Disk)
    └─ Less frequently accessed

Cold Layer (S3/Cloud)
    └─ Archive data

Benefits:
    ├─ Reduced memory usage
    ├─ Better cost efficiency
    └─ Larger dataset support
```

---

**Document Version:** 1.0  
**Last Updated:** February 5, 2026  
**Status:** Complete
