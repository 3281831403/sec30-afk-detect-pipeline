"""Probe answering: turn canonical probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    Every family value is read through the store first; a miss reads the
    counters and fills the store.  ``total`` is the number of indexed records
    sharing that family value and ``head`` the first ``want`` identifiers in
    dispatch order.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.  ``cache=None`` reads the counters
    directly.

Cost model
----------
A stored read costs one ``query_ops`` unit.  A miss costs three more units and
one ``index_reads`` unit.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one probe, reading the store before the counters."""
    kind = request.get("facet")
    value = request.get("key")
    want = int(request.get("want") or 0)
    stat = None
    if cache is not None:
        stat = cache.lookup(kind, value, meter)
    if stat is None:
        if cache is None:
            bump(meter, "query_ops", 4)
        else:
            bump(meter, "query_ops", 3)
        bump(meter, "index_reads")
        stat = index.examine(kind, value, meter)
        if cache is not None:
            cache.store(kind, value, stat, meter)
    return {"rid": request.get("rid"), "total": int(stat["n"]),
            "head": list(stat["top"])[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
