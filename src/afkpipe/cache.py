"""Bounded store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store bound to one index, keeping at most ``capacity`` entries and dropping
    the entry that arrived first.  Reading an entry does not change when it
    leaves.  An entry filled before the index changed counts as absent.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    One ``query_ops`` unit per call plus ``cache_hits`` / ``cache_misses``.
    Returns fresh copies.
``store(kind, value, stat, meter=None) -> None``
    Stores copies of ``stat`` stamped with the current index version.
``peek(kind, value) -> dict | None``
    Reads without touching the arrival order or the metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries in sorted ``(kind, value)`` order.
``dump() -> bytes``
    Deterministic encoding of :meth:`entries`.
"""

from __future__ import annotations

import json
import zlib

from .ingest import bump

DEFAULT_CAPACITY = 24
HEADER = b"ADC1"


class Cache:
    """Store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = {}

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        slot = self._items.get((kind, value))
        if slot is None or slot["version"] != self._index.version:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        stat = slot["stat"]
        return {"n": stat["n"], "top": list(stat["top"])}

    def store(self, kind, value, stat, meter=None):
        if self._capacity <= 0:
            return
        key = (kind, value)
        entry = {
            "kind": kind,
            "version": self._index.version,
            "stat": {"n": int(stat["n"]), "top": list(stat["top"])},
        }
        if key in self._items:
            self._items[key] = entry
            return
        self._items[key] = entry
        while len(self._items) > self._capacity:
            self._items.pop(next(iter(self._items)))

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        if slot is None or slot["version"] != self._index.version:
            return None
        return {"n": slot["stat"]["n"], "top": list(slot["stat"]["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        version = self._index.version
        live = [(slot["kind"], value, slot["stat"]["n"], list(slot["stat"]["top"]))
                for (kind, value), slot in self._items.items()
                if slot["version"] == version]
        live.sort(key=lambda item: (item[0], item[1]))
        return live

    def encode(self):
        """Raw deterministic encoding of the live entries, without the header."""
        lines = []
        for kind, value, n, top in self.entries():
            lines.append("\t".join((kind, value, str(n), ";".join(top))))
        return "\n".join(lines).encode("utf-8")

    def dump(self, meter=None):
        packed = zlib.compressobj(9, zlib.DEFLATED, -15)
        return HEADER + packed.compress(self.encode()) + packed.flush()


