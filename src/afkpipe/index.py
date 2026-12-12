"""Counted cells, one per family and value.

Contract
--------
``KINDS``
    Ordered tuple of the queryable families: [channel, verdict, idleb, inputb, riskb].
``BANDS``
    For each folded family the source field, the fold edges and the published
    codes.  The third folded family is folded over idle * window.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.  A folded family
    goes through its published fold, so a key never depends on how the record was
    spelled.
``RANK_FIELD`` / ``RANK_SIGN``
    The published dispatch order: idle highest first, then the identifier.
``TOP``
    Number of leading identifiers a key keeps; equal to the largest accepted
    result size.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into the counters: one ``index_ops`` unit per
    family and one ``version`` step per record.  A key keeps the ``TOP`` best
    ranked identifiers, best first.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    ``{"n": 0, "top": []}`` for a key that was never seen.  Returns a fresh
    mapping and a fresh list.
``Index.entries() -> int`` / ``Index.keys() -> [(kind, value), ...]``
    Number of stored keys and the sorted key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Deterministic encoding: keys in sorted order, counters and the ranked head
    only.  A loaded index answers exactly like the one it came from.
"""

from __future__ import annotations

import json
import zlib

from .ingest import ID_FIELD, bump

KINDS = ('channel', 'verdict', 'idleb', 'inputb', 'riskb')
TOP = 6
HEADER = b"ADI1"

BANDS = {
    'idleb': ('idle', (30, 90, 200), ('i0', 'i1', 'i2', 'i3')),
    'inputb': ('inputs', (10, 30, 60), ('n0', 'n1', 'n2', 'n3'))
}
CMP_KIND = 'riskb'
CMP_MODE = 'mul'
CMP_FIELDS = ('idle', 'window')
CMP_EDGES = (100, 600, 1800)
CMP_CODES = ('r0', 'r1', 'r2', 'r3')

RANK_FIELD = 'idle'
RANK_SIGN = -1


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is not None:
        source, edges, codes = rule
        return _band(int(record[source]), edges, codes)
    if kind == CMP_KIND:
        if CMP_MODE == "mul":
            value = int(record[CMP_FIELDS[0]]) * int(record[CMP_FIELDS[1]])
        else:
            value = int(record[CMP_FIELDS[0]]) + int(record[CMP_FIELDS[1]])
        return _band(value, CMP_EDGES, CMP_CODES)
    return record[kind]


def rank_of(record):
    """Published dispatch rank of one record, identifier included."""
    return (RANK_SIGN * int(record[RANK_FIELD]), record[ID_FIELD])


def _offer(head, record):
    """Keep the ``TOP`` best ranked identifiers, best first."""
    entry = rank_of(record)
    for _rank, known in head:
        if known == entry[1]:
            return
    if len(head) < TOP:
        head.append(entry)
        head.sort()
    elif entry < head[-1]:
        head[-1] = entry
        head.sort()


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}
        self.version = 0

    def add(self, record, meter=None):
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record)
        self.version += 1

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": [rid for _rank, rid in cell[1]]}

    def encode(self):
        """Raw deterministic encoding of the counters, without the header."""
        lines = []
        for (kind, value), cell in sorted(self._stats.items()):
            head = ";".join("%d,%s" % (rank, rid) for rank, rid in cell[1])
            lines.append("\t".join((kind, value, str(cell[0]), head)))
        return "\n".join(lines).encode("utf-8")

    def dump(self, meter=None):
        packed = zlib.compressobj(9, zlib.DEFLATED, -15)
        return HEADER + packed.compress(self.encode()) + packed.flush()

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        raw = zlib.decompress(data[len(HEADER):], -15).decode("utf-8")
        instance = cls()
        for line in raw.split("\n"):
            if not line:
                continue
            kind, value, n, head = line.split("\t")
            cell = []
            if head:
                for pair in head.split(";"):
                    rank, rid = pair.split(",", 1)
                    cell.append((int(rank), rid))
            instance._stats[(kind, value)] = [int(n), cell]
        return instance


