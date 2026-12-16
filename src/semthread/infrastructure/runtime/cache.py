"""In-memory TTL cache implementing CachePort."""

from __future__ import annotations

import time
from typing import Any


class InMemoryTTLCache:
    def __init__(self) -> None:
        self._store: dict[str, tuple[float, Any]] = {}

    async def get(self, key: str) -> Any | None:
        item = self._store.get(key)
        if item is None:
            return None
        expires_at, val = item
        if time.monotonic() > expires_at:
            self._store.pop(key, None)
            return None
        return val

    async def set(self, key: str, value: Any, ttl_seconds: int = 300) -> None:
        self._store[key] = (time.monotonic() + ttl_seconds, value)
