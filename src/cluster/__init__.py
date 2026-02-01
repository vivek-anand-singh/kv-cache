"""Cluster module for distributed KV-Cache."""

from .hashing import get_shard, get_primary_node, is_local_key, get_replica_node, is_replica_node
from .forwarder import forward_request

__all__ = [
    'get_shard',
    'get_primary_node',
    'is_local_key',
    'get_replica_node',
    'is_replica_node',
    'forward_request',
]
