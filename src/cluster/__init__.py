"""Cluster module for distributed KV-Cache."""

from .hashing import get_shard, get_primary_node, is_local_key
from .forwarder import forward_request

__all__ = [
    'get_shard',
    'get_primary_node',
    'is_local_key',
    'forward_request',
]
