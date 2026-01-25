"""
LRU Eviction Policy Module (Task 5)

This module implements the Least Recently Used (LRU) eviction policy.

The LRU eviction is integrated into KVStore (store.py), but this module
provides the standalone LRU data structure that can be tested independently.

LRU Concept:
- Most recently accessed items are at the END of the OrderedDict
- Least recently accessed items are at the BEGINNING
- On access (get/put), move item to end
- On eviction, remove from beginning

Students must implement all methods marked with TODO.
"""

import time
from collections import OrderedDict
from typing import Optional, Tuple, Any, Dict, List


class LRUEvictionPolicy:
    """
    Least Recently Used (LRU) eviction policy implementation.

    This class provides O(1) time complexity for all operations using
    Python's OrderedDict. The OrderedDict maintains insertion order
    and provides O(1) move_to_end() for reordering.

    Usage:
        lru = LRUEvictionPolicy(max_size=100)
        lru.put("key1", "value1")
        value = lru.get("key1")  # Returns "value1", marks as recently used

    When the cache reaches max_size, the least recently used item
    is automatically evicted when a new item is added.

    Attributes:
        max_size: Maximum number of items allowed before eviction
    """

    def __init__(self, max_size: int):
        """
        Initialize the LRU cache.

        Args:
            max_size: Maximum number of items (must be positive)

        Raises:
            ValueError: If max_size is not positive
        """
        # === TODO START: Initialize LRU cache ===
        if max_size <= 0:
            raise ValueError("max_size must be positive")
        self.max_size = max_size
        self._cache = OrderedDict()
        # === TODO END ===

    # def __contains__(self, key: str) -> bool:
    #     """Support 'in' operator for checking key existence."""
    #     return key in self._cache

    def get(self, key: str) -> Optional[Any]:
        """
        Get an item and mark it as recently used.

        Args:
            key: The key to retrieve

        Returns:
            The value if found, None otherwise

        Time Complexity: O(1)

        Implementation:
        - Return None if key doesn't exist
        - If key exists, move to end (most recently used) and return value
        """
        # === TODO START: Implement LRU get ===
        if key not in self._cache:
            return None
        value, expires_at = self._cache.get(key)
        if expires_at > 0 and time.time() > expires_at:
            del self._cache[key]
            return None
        self._cache.move_to_end(key)
        return value
        # === TODO END ===

    def put(self, key: str, value: Any, expires_at: float = 0) -> Optional[str]:
        """
        Put an item and handle eviction if necessary.

        Args:
            key: The key to store
            value: The value to store
            expires_at: Expiration timestamp (0 = no expiration)
        Returns:
            The evicted key if eviction occurred, None otherwise

        Time Complexity: O(1)

        Implementation:
        - If key exists, update value and move to end (no eviction)
        - If key is new and cache is full, evict LRU (first item)
        - Add new item at end (most recently used)
        """
        # === TODO START: Implement LRU put ===
        self._cache[key] = (value, expires_at)
        self._cache.move_to_end(key)

        evicted_key = None
        if len(self._cache) > self.max_size:
            evicted_key, _ = self._cache.popitem(last=False)
        return evicted_key
        # === TODO END ===

    def delete(self, key: str) -> bool:
        """
        Delete an item from the cache.

        Args:
            key: The key to delete

        Returns:
            True if deleted, False if not found

        Time Complexity: O(1)
        """
        # === TODO START: Implement delete ===
        if key not in self._cache:
            return False
        _, expires_at = self._cache.get(key)
        if expires_at > 0 and time.time() > expires_at:
            del self._cache[key]
            return False
        del self._cache[key]
        return True
        # === TODO END ===

    def contains(self, key: str) -> bool:
        """
        Check if key exists (without updating LRU order).

        Args:
            key: The key to check

        Returns:
            True if exists, False otherwise

        Time Complexity: O(1)

        Note: This does NOT update the LRU order, unlike get().
        """
        # === TODO START: Implement contains ===
        if key not in self._cache:
            return False
        _, expires_at = self._cache.get(key)
        if expires_at > 0 and time.time() > expires_at:
            del self._cache[key]
            return False
        return True
        # === TODO END ===

    def peek(self, key: str) -> Optional[Any]:
        """
        Get value without updating LRU order.

        Args:
            key: The key to peek at

        Returns:
            The value if found, None otherwise

        Time Complexity: O(1)

        Note: Unlike get(), this does NOT move the key to MRU position.
        """
        # === TODO START: Implement peek ===
        if key not in self._cache:
            return None
        value, expires_at = self._cache.get(key)
        if expires_at > 0 and time.time() > expires_at:
            return None
        return value
        # === TODO END ===

    def evict_lru(self) -> Optional[Tuple[str, Any]]:
        """
        Manually evict the least recently used item.

        Returns:
            Tuple of (key, value) that was evicted, or None if cache is empty

        Time Complexity: O(1)
        """
        # === TODO START: Implement evict_lru ===
        if not self._cache:
            return None
        key, (value, _) = self._cache.popitem(last=False)
        return (key, value)
        # === TODO END ===

    def get_lru_key(self) -> Optional[str]:
        """
        Get the key of the least recently used item without evicting.

        Returns:
            The LRU key, or None if cache is empty

        Time Complexity: O(1)
        """
        # === TODO START: Implement get_lru_key ===
        if not self._cache:
            return None
        lru_key = next(iter(self._cache))
        return lru_key
        # === TODO END ===

    def get_mru_key(self) -> Optional[str]:
        """
        Get the key of the most recently used item.

        Returns:
            The MRU key, or None if cache is empty

        Time Complexity: O(1)
        """
        # === TODO START: Implement get_mru_key ===
        if not self._cache:
            return None
        mru_key = next(reversed(self._cache))
        return mru_key
        # === TODO END ===

    def size(self) -> int:
        """Get current number of items in cache."""
        return len(self._cache)

    def is_full(self) -> bool:
        """Check if cache is at maximum capacity."""
        return len(self._cache) >= self.max_size

    def clear(self) -> None:
        """Remove all items from cache."""
        # === TODO START: Implement clear ===
        self._cache = OrderedDict()
        # === TODO END ===

    def get_all_keys(self) -> List[str]:
        """
        Get all keys in LRU order (least recent first).

        Returns:
            List of keys from LRU (oldest) to MRU (newest)
        """
        return list(self._cache.keys())

    def get_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        current_time = time.time()
        expired_count = 0
        for key, (value, expires_at) in self._cache.items():
            if expires_at > 0 and current_time > expires_at:
                expired_count += 1
        total = len(self._cache)
        return {
            "size": total,
            "max_size": self.max_size,
            "utilization": total / self.max_size if self.max_size > 0 else 0,
            "lru_key": self.get_lru_key(),
            "mru_key": self.get_mru_key(),
            "total_keys": total,
            "expired_keys": expired_count,
            "active_keys": total - expired_count,
        }

    def cleanup_expired(self) -> int:
        """
        Remove all expired keys from the cache.

        Returns:
            Number of keys removed
        """
        current_time = time.time()
        expired_keys = []
        for key, (value, expires_at) in self._cache.items():
            if expires_at > 0 and current_time > expires_at:
                expired_keys.append(key)
        for key in expired_keys:
            del self._cache[key]
        return len(expired_keys)
