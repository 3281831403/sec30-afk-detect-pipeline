"""Intake for the 挂机判定与回收 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: ('sample', 'channel', 'verdict', 'idle', 'inputs', 'window').
``FACETS``
    The queryable families: ('channel', 'verdict', 'idleb', 'inputb', 'riskb').  The two spelled families are read with
    the record rule; the three folded families carry a published code set and
    never depend on how a record was spelled.
``normalize_record(raw, meter=None) -> dict``
    Canonical record with exactly the keys in :data:`SCHEMA`.  The identifier
    keeps its case, a spelled family loses surrounding blanks and case, a code
    family belongs to its published set and a numeric field is an integer inside
    its range.  Anything else raises :class:`Rejected`.
``normalize_request(raw, meter=None) -> dict``
    Canonical probe with ``rid``, ``facet``, ``key`` and ``want``; the key is
    folded through the same rule the family uses on records.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into parsed items and refused ones, keeping the position and
    the reason of every refusal.  A repeated identity -- sample -- is
    refused as ``duplicate:sample``.

Cost model
----------
A field costs one ``ingest_ops`` unit and a kept record one more for the
duplicate check.  Parsing a probe is not charged.
"""

from __future__ import annotations

import string

SCHEMA = ('sample', 'channel', 'verdict', 'idle', 'inputs', 'window')
FACETS = ('channel', 'verdict', 'idleb', 'inputb', 'riskb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'sample'
IDENTITY = (('sample',))

RULES = {
    'sample': ('token', 18),
    'channel': ('word', 16),
    'verdict': ('code', ('active', 'idle', 'suspect', 'expired')),
    'idle': ('int', 0, 300),
    'inputs': ('int', 0, 90),
    'window': ('int', 1, 30)
}
FACET_CODES = {'idleb': ('i0', 'i1', 'i2', 'i3'), 'inputb': ('n0', 'n1', 'n2', 'n3'), 'riskb': ('r0', 'r1', 'r2', 'r3')}

_TOKEN = frozenset(string.ascii_letters + string.digits + "_-")
_WORD = frozenset(string.ascii_lowercase + string.digits + "_-")


class Rejected(ValueError):
    """Raised when a raw record or probe cannot be folded into its canonical form."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _token(value, field, limit):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip()
    if not 1 <= len(text) <= limit:
        raise Rejected("bad:" + field)
    if any(char not in _TOKEN for char in text):
        raise Rejected("bad:" + field)
    return text


def _word(value, field, limit):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip().lower()
    if not 1 <= len(text) <= limit:
        raise Rejected("bad:" + field)
    if any(char not in _WORD for char in text):
        raise Rejected("bad:" + field)
    return text


def _code(value, field, allowed):
    if not isinstance(value, str):
        raise Rejected("bad:" + field)
    text = value.strip().lower()
    if text not in allowed:
        raise Rejected("bad:" + field)
    return text


def _int(value, field, low, high):
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("bad:" + field)
    if not low <= value <= high:
        raise Rejected("bad:" + field)
    return int(value)


_PARSERS = {
    "token": lambda value, field, spec: _token(value, field, spec[1]),
    "word": lambda value, field, spec: _word(value, field, spec[1]),
    "code": lambda value, field, spec: _code(value, field, spec[1]),
    "int": lambda value, field, spec: _int(value, field, spec[1], spec[2]),
}


def _read(name, value):
    """Fold one raw value through the rule published for its field."""
    spec = RULES[name]
    return _PARSERS[spec[0]](value, name, spec)


def normalize_record(raw, meter=None):
    """Fold one raw record into its canonical form, field by field."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        out[name] = _read(name, raw[name])
    return out


def _facet_value(field, value):
    if field in RULES:
        return _read(field, value)
    allowed = FACET_CODES.get(field)
    if allowed is None:
        raise Rejected("bad:field")
    if not isinstance(value, str):
        raise Rejected("bad:value")
    return _code(value, "value", allowed)


def normalize_request(raw, meter=None):
    """Fold one raw probe into its canonical form."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("rid", "facet", "key", "want"):
        if name not in raw:
            raise Rejected("missing:" + name)
    rid = raw["rid"]
    if not isinstance(rid, str) or not rid.strip():
        raise Rejected("bad:rid")
    facet = raw["facet"]
    if not isinstance(facet, str):
        raise Rejected("bad:facet")
    facet = facet.strip().lower()
    if facet not in FACETS:
        raise Rejected("bad:facet")
    key = _facet_value(facet, raw["key"])
    want = raw["want"]
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("bad:want")
    if not 1 <= want <= MAX_HEAD:
        raise Rejected("bad:want")
    return {
        "rid": rid.strip(),
        "facet": facet,
        "key": key,
        "want": int(want),
    }


def _identity(item):
    return tuple(item[name] for name in IDENTITY)


def _split(items, fold, charge, identity, identity_of, seen=None, dedup=True):
    accepted = []
    rejected = []
    local = set()
    for position, raw in enumerate(items):
        try:
            item = fold(raw)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
            continue
        if dedup:
            marker = identity_of(item)
            if marker in local or (seen is not None and marker in seen):
                rejected.append({"index": position, "reason": "duplicate:" + identity})
                continue
            local.add(marker)
        charge()
        accepted.append(item)
    return {"accepted": accepted, "rejected": rejected}


def ingest_batch(rows, meter=None, seen=None):
    """Canonicalise a batch of records, dropping repeats and bad ones."""
    return _split(
        list(rows),
        lambda raw: normalize_record(raw, meter),
        lambda: bump(meter, "ingest_ops"),
        "sample",
        _identity,
        seen,
    )


def request_batch(requests, meter=None):
    """Canonicalise a batch of probes, dropping the bad ones."""
    return _split(
        list(requests),
        lambda raw: normalize_request(raw, meter),
        lambda: None,
        "rid",
        lambda item: item["rid"],
        None,
        False,
    )
