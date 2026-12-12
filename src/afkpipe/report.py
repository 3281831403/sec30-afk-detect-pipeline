"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    Every name a summary carries.  A summary that misses a name, or carries an
    extra one, is not a summary.
``COUNTER_MAP``
    Summary names filled straight from the pipeline counters.
``build(answers, truth=None, metrics=None) -> dict``
    ``truth`` maps a probe id to ``(total, head)``.  ``matched`` counts the
    answers that match it exactly and ``match_share`` is that count divided by
    the number of answers (``0.0`` when nothing was answered).
    ``dropped_by_reason`` is the refusal breakdown by reason code.  ``digest``
    covers the answers in identifier order, so two passes over the same answers
    agree however the probes arrived.
"""

from __future__ import annotations

import hashlib
import json

FIELDS = ('sampled', 'kept', 'dropped', 'dropped_by_reason', 'checks', 'answered', 'refused', 'matched', 'match_share', 'intake_cost', 'index_cost', 'check_cost', 'reads', 'warm', 'cold', 'cells', 'digest', 'bytes')

COUNTER_MAP = {'sampled': 'rows_seen', 'kept': 'accepted', 'dropped': 'rejected', 'checks': 'requests_seen', 'answered': 'answered', 'refused': 'refused', 'intake_cost': 'ingest_ops', 'index_cost': 'index_ops', 'check_cost': 'query_ops', 'reads': 'index_reads', 'warm': 'cache_hits', 'cold': 'cache_misses'}

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _ratio(numerator, denominator):
    return float(numerator) / float(denominator) if denominator else 0.0


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    answers = list(answers or [])
    matched = 0
    if truth:
        for hit in answers:
            wanted = truth.get(hit.get("rid"))
            if wanted is None:
                continue
            if (int(hit.get("total", -1)) == int(wanted[0])
                    and list(hit.get("head", [])) == list(wanted[1])):
                matched += 1
    ordered = sorted(
        ([str(hit.get("rid")), int(hit.get("total", 0)),
          [str(rid) for rid in hit.get("head", [])]] for hit in answers),
        key=lambda item: item[0])
    digest = hashlib.sha1(
        json.dumps(ordered, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    summary = {}
    for name, counter in COUNTER_MAP.items():
        summary[name] = int(metrics.get(counter, 0) or 0)
    summary[ANSWERED] = len(answers)
    summary[REASONS] = dict(metrics.get("reason_counts") or {})
    summary[MATCHED] = matched
    summary[SHARE] = _ratio(matched, len(answers))
    summary[KEYS_FIELD] = int(metrics.get("keys", 0) or 0)
    summary[DIGEST] = digest
    summary[BYTES] = 0
    return summary


