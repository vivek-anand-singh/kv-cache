"""
Consistent Hashing Module

Maps keys to shards using a deterministic hash function.
Uses hashlib for consistent results across all nodes.
"""

import hashlib
from ..config.settings import settings


def get_shard(key: str) -> int:
    """
    Get the shard ID for a given key.

    Uses MD5 hash for consistent results across all nodes.

    Args:
        key: The key to hash

    Returns:
        Shard ID (0 to NUM_SHARDS-1)
    """
    # MD5 gives consistent hash across all Python processes
    
    hash_bytes = hashlib.md5(key.encode()).digest()
    # Convert first 4 bytes to integer
    hash_int = int.from_bytes(hash_bytes[:4], byteorder='big')
    return hash_int % settings.NUM_SHARDS


def get_primary_node(key: str) -> int:
    """
    Get the primary node ID for a given key.

    Args:
        key: The key to find the primary for

    Returns:
        Node ID that is primary for this key's shard
    """
    shard_id = get_shard(key)
    return settings.SHARD_PRIMARY[shard_id]


def is_local_key(key: str) -> bool:
    """
    Check if this node is the primary for the given key.

    Args:
        key: The key to check

    Returns:
        True if this node is the primary, False otherwise
    """
    return get_primary_node(key) == settings.NODE_ID

def get_replica_node(key: str) -> int:
    """
    Get the replica node ID for a given key.

    Args:
        key: The key to find the replica for

    Returns:
        Node ID that is replica for this key's shard
    """
    shard_id = get_shard(key)
    return settings.SHARD_REPLICA[shard_id]


def is_replica_node(key: str) -> bool:
    """
    Check if this node is the replica for the given key.

    Args:
        key: The key to check

    Returns:
        True if this node is the replica, False otherwise
    """
    return get_replica_node(key) == settings.NODE_ID
