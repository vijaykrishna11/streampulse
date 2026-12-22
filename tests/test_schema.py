"""Offline unit tests for event validation, normalization, DLQ routing, and dedup."""

from __future__ import annotations

import json

from streampulse.iceberg_sink import _dedup_by_key
from streampulse.schema import validate_and_normalize


def _valid_event(**overrides) -> str:
    base = {
        "meta": {"id": "evt-001"},
        "wiki": "enwiki",
        "type": "edit",
        "namespace": 0,
        "title": "Apache Flink",
        "user": "Alice",
        "bot": False,
        "minor": False,
        "length": {"old": 2500, "new": 1000},
        "timestamp": 1766420000,
    }
    base.update(overrides)
    return json.dumps(base)


def test_valid_event_normalizes_and_flags_large_deletion() -> None:
    res = validate_and_normalize(_valid_event(), ingest_ts_ms=1766420005000)
    assert res.ok is True
    assert res.dlq_reason is None
    rec = res.record
    assert rec is not None
    assert rec["event_id"] == "evt-001"
    assert rec["delta_bytes"] == -1500
    assert rec["is_large_deletion"] is True


def test_invalid_json_routes_to_dlq() -> None:
    res = validate_and_normalize('{"meta": "broken"')
    assert res.ok is False
    assert res.dlq_reason == "INVALID_JSON"


def test_missing_required_fields_route_to_dlq() -> None:
    assert validate_and_normalize(_valid_event(meta={})).dlq_reason == "MISSING_EVENT_ID"
    assert validate_and_normalize(_valid_event(wiki="")).dlq_reason == "MISSING_WIKI"
    assert validate_and_normalize(_valid_event(timestamp=-1)).dlq_reason == "INVALID_TIMESTAMP"


def test_future_timestamp_rejected() -> None:
    res = validate_and_normalize(_valid_event(timestamp=1766421000), ingest_ts_ms=1766420000000)
    assert res.ok is False
    assert res.dlq_reason == "FUTURE_TIMESTAMP"


def test_dedup_by_key_drops_duplicates() -> None:
    rows = [
        {"event_id": "a", "v": 1},
        {"event_id": "b", "v": 2},
        {"event_id": "a", "v": 3},
    ]
    kept, dups = _dedup_by_key(rows, ("event_id",))
    assert len(kept) == 2
    assert dups == 1
    assert [r["event_id"] for r in kept] == ["a", "b"]
