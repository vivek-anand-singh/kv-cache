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