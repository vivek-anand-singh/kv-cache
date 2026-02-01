# KV-Cache: Distributed Key-Value Store with Sharding & Replication

## Architecture Overview

```
                              ┌─────────────────────────────────────────┐
                              │           Docker Network                │
                              │                                         │
   Client                     │  ┌─────────┐  ┌─────────┐  ┌─────────┐ │
     │                        │  │  Node 0 │  │  Node 1 │  │  Node 2 │ │
     │    ┌───────────────────┼──│  :7171  │◄─┤  :7171  │◄─┤  :7171  │ │
     │    │                   │  │         │  │         │  │         │ │
     ▼    ▼                   │  │ Shard 0 │  │ Shard 1 │  │ Shard 2 │ │
┌─────────────┐               │  │(primary)│  │(primary)│  │(primary)│ │
│ Any Node    │               │  │ Shard 1 │  │ Shard 2 │  │ Shard 0 │ │
│ (entry point)│              │  │(replica)│  │(replica)│  │(replica)│ │
└─────────────┘               │  └─────────┘  └─────────┘  └─────────┘ │
                              └─────────────────────────────────────────┘
External Ports:
  localhost:7171 → Node 0
  localhost:7172 → Node 1
  localhost:7173 → Node 2
```

### Components

| Component | File | Purpose |
|-----------|------|---------|
| Settings | `src/config/settings.py` | Cluster configuration (node IDs, shard mappings) |
| Hashing | `src/cluster/hashing.py` | Consistent hash function for key → shard mapping |
| Forwarder | `src/cluster/forwarder.py` | Async TCP client for inter-node communication |
| TCP Server | `src/network/tcp_server.py` | Request routing, forwarding, and replication |
| KV Store | `src/cache/store.py` | In-memory key-value storage with TTL and LRU |

---

## How Sharding Works

### Concept

Sharding distributes keys across multiple nodes to:
- **Scale horizontally** - Each node stores only 1/3 of the data
- **Distribute load** - Requests are spread across nodes
- **Enable parallel processing** - Different keys can be accessed simultaneously

### Implementation

#### 1. Hash Function (`src/cluster/hashing.py`)

```python
def get_shard(key: str) -> int:
    # Use MD5 for consistent hashing across all nodes
    hash_bytes = hashlib.md5(key.encode()).digest()
    hash_int = int.from_bytes(hash_bytes[:4], byteorder='big')
    return hash_int % NUM_SHARDS  # Returns 0, 1, or 2
```

**Why MD5 instead of Python's `hash()`?**
- Python's `hash()` uses randomization (different results across processes)
- MD5 is deterministic - all nodes compute the same shard for the same key

#### 2. Shard-to-Node Mapping (`src/config/settings.py`)

```python
SHARD_PRIMARY = {
    0: 0,  # Shard 0 → Node 0 is primary
    1: 1,  # Shard 1 → Node 1 is primary
    2: 2,  # Shard 2 → Node 2 is primary
}
```

#### 3. Request Routing (`src/network/tcp_server.py`)

```python
is_primary = command.key and is_local_key(command.key)

if is_primary:
    await self._handle_as_primary(command, command_str, writer)
elif command.key:
    # Forward to correct node
    await self._forward_to_primary(command, command_str, writer)
```

### Example Flow

```
Client → Node 0: PUT user:alice hello

1. Node 0 calculates: hash("user:alice") % 3 = 2
2. Node 0 checks: SHARD_PRIMARY[2] = Node 2 (not me!)
3. Node 0 forwards to Node 2
4. Node 2 stores the key
5. Node 2 returns "OK stored" → Node 0 → Client
```

---

## How Replication Works

### Concept

Replication copies data to multiple nodes for:
- **Fault tolerance** - Data survives node failures
- **Read scaling** - Reads can be served from replicas
- **Data durability** - No single point of failure

### Implementation

#### 1. Replica Mapping (`src/config/settings.py`)

```python
SHARD_REPLICA = {
    0: 2,  # Shard 0 replica on Node 2
    1: 0,  # Shard 1 replica on Node 0
    2: 1,  # Shard 2 replica on Node 1
}
```

Each shard has exactly one replica on a different node:

| Shard | Primary | Replica |
|-------|---------|---------|
| 0 | Node 0 | Node 2 |
| 1 | Node 1 | Node 0 |
| 2 | Node 2 | Node 1 |

#### 2. Synchronous Replication (`src/network/tcp_server.py`)

```python
async def _handle_as_primary(self, command, command_str, writer):
    # 1. Execute locally first
    response = self._execute_command(command)

    # 2. Replicate writes to replica
    if command.type in (CommandType.PUT, CommandType.DELETE):
        replica_node = get_replica_node(command.key)
        replica_command = f"_REPLICATE {command_str}"
        replica_response = await forward_request(replica_node, replica_command)

        # 3. Fail if replication fails
        if not replica_response.startswith("OK"):
            response = Response.error(f"replication failed: {replica_response}")

    # 4. Return response to client
    writer.write(self.parser.format_response(response).encode())
```

#### 3. The `_REPLICATE` Prefix

To distinguish client requests from replication requests:

| Request Type | Handling |
|-------------|----------|
| `PUT key value` | Route based on primary ownership |
| `_REPLICATE PUT key value` | Handle as replica (no forwarding) |

This prevents infinite loops:
```
Without prefix:
  Client → Replica → Forward to Primary → Replicate to Replica → Forward to Primary → ∞

With prefix:
  Client → Replica → Forward to Primary → "_REPLICATE ..." to Replica → Store locally → Done
```

### Example Flow

```
Client → Node 1: PUT mykey hello
(mykey hashes to Shard 1, Primary = Node 1, Replica = Node 0)

1. Node 1 (primary) stores "mykey" locally
2. Node 1 sends "_REPLICATE PUT mykey hello" to Node 0
3. Node 0 sees "_REPLICATE" prefix → stores locally without forwarding
4. Node 0 returns "OK stored"
5. Node 1 returns "OK stored" to client

Result: "mykey" exists on both Node 1 (primary) and Node 0 (replica)
```

---

## Challenges Faced

### 1. Python's Non-Deterministic Hash

**Problem:** Using `hash("key")` gave different results on different nodes.

**Solution:** Switched to `hashlib.md5()` which is deterministic across all Python processes.

```python
# Bad - different on each process
hash("user:alice")  # Could be 123456 or -789012

# Good - always the same
hashlib.md5("user:alice".encode()).digest()  # Always same bytes
```

### 2. Dataclass Mutable Default Error

**Problem:** Python dataclasses don't allow mutable defaults like `dict`.

```python
# Error: ValueError: mutable default <class 'dict'> not allowed
CLUSTER_NODES: dict = {0: ("node0", 7171), ...}
```

**Solution:** Use `field(default_factory=...)`:

```python
from dataclasses import field

CLUSTER_NODES: dict = field(default_factory=lambda: {
    0: ("node0", 7171),
    1: ("node1", 7171),
    2: ("node2", 7171),
})
```

### 3. Replication Infinite Loop ⭐ (Hardest Challenge)

**Problem:** When a client sends a write to a replica node:
1. Replica forwards to primary
2. Primary replicates back to replica
3. Replica forwards to primary again → infinite loop

**Solution:** Added `_REPLICATE` prefix to mark internal replication requests:
- Normal requests: Forward if not primary
- `_REPLICATE` requests: Handle locally as replica

### 4. Distinguishing Client vs Replication Requests

**Problem:** The replica node couldn't tell if a request came from:
- A client (should forward to primary)
- The primary (should store locally)

**Solution:** The `_REPLICATE` prefix acts as a marker. When the primary replicates, it prepends `_REPLICATE ` to the command. The replica checks for this prefix and handles accordingly.

---

## Part B: Research Write-up

### 1. Failure Detection

**How to detect a crashed node:**
Nodes send periodic "heartbeat" messages to each other. If Node A doesn't receive a heartbeat from Node B within a timeout period (e.g., 15 seconds), it suspects Node B has failed.

**Crashed vs slow node:**
This is fundamentally hard to distinguish. A crashed node never responds, while a slow node (overloaded CPU, network congestion) responds eventually. The problem is: if a node doesn't respond in 5 seconds, is it dead or just slow? You can't know for certain. Systems use timeouts as arbitrary cutoffs—short timeouts detect failures quickly but may falsely flag slow nodes; long timeouts reduce false positives but delay real failure detection.

**How Redis Cluster handles this:**
Redis uses a gossip protocol with two failure states. First, a node marks another as **PFAIL** (Possible Failure) if it can't reach it for `cluster-node-timeout` milliseconds. This is just one node's opinion. The node only gets marked as **FAIL** (confirmed dead) when a majority of master nodes agree it's unreachable. This voting prevents false failovers caused by network issues on a single node. Once marked FAIL, the cluster triggers automatic failover to promote a replica.

### 2. Consistency vs Availability Trade-offs

**Synchronous vs asynchronous replication:**
Our implementation uses synchronous replication—we wait for the replica to acknowledge before returning success to the client. This is safer but slower. Asynchronous replication returns success immediately after the primary writes, replicating in the background. Async is faster (lower latency) but riskier.

| Aspect | Synchronous | Asynchronous |
|--------|-------------|--------------|
| Latency | Higher (wait for replica) | Lower (return immediately) |
| Durability | Stronger (data on 2 nodes) | Weaker (might lose recent writes) |
| Availability | Lower (fails if replica down) | Higher (works if primary up) |

**When you lose data with async replication:**
Data loss happens when the primary dies before replicating recent writes. Example: Client writes key "X", primary acknowledges, primary crashes before sending to replica, replica gets promoted—key "X" is lost forever. The "replication lag" (time between primary write and replica receiving it) determines how much data you can lose. Redis calls this the "window of inconsistency."

**Redis Cluster consistency guarantees:**
Redis Cluster uses asynchronous replication by default, so it does NOT guarantee strong consistency. It provides "eventual consistency"—replicas will eventually have the same data as the primary, but there's a window where they may differ. Redis explicitly trades consistency for availability and performance. For applications needing stronger guarantees, Redis offers the WAIT command to block until N replicas acknowledge a write, essentially making that specific write synchronous.

### 3. Dynamic Cluster Membership

**Adding a new node to a running cluster:**
In our simple implementation, adding a node means updating `settings.py` with the new node's address and shard assignments, then restarting all nodes. This works but requires downtime. A production system would: (1) start the new node and have it join the cluster's gossip network, (2) assign it responsibility for some shards, and (3) migrate data to it—all while the cluster keeps serving requests.

With consistent hashing (hash ring), adding a node means inserting it at a position on the ring. Only keys that fall between the new node and its predecessor need to move. Without consistent hashing (our `hash % N` approach), adding a node changes N, so nearly ALL keys rehash to different nodes—a much bigger disruption.

**Rebalancing data across nodes:**
When a new node joins, existing nodes must transfer some of their keys to it. This happens in the background while serving requests. The challenge is handling requests for keys mid-migration: the old node might get a request for a key it just transferred. Solutions include (1) redirecting clients with MOVED errors, or (2) proxying the request to the new owner.

**Slot migration in Redis Cluster:**
Redis divides the keyspace into 16,384 fixed "slots" (not shards). Each key hashes to a slot: `slot = CRC16(key) % 16384`. Slots are assigned to nodes. To migrate slot 5000 from Node A to Node B:
1. Mark slot 5000 as MIGRATING on Node A, IMPORTING on Node B
2. Move keys one by one from A to B using the MIGRATE command
3. During migration: if a key exists on A, serve it; if not, redirect to B with ASK
4. Once empty, update slot ownership in cluster config

This slot-based approach means adding/removing nodes only requires reassigning slots, not rehashing all keys.
