"""Strict event validation, normalization, and DLQ classification for Wikimedia RecentChange."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any

LARGE_DELETION_THRESHOLD = -1000
MAX_FUTURE_SKEW_MS = 300_000  # 5 minutes


@dataclass(frozen=True)
class ValidationResult:
    ok: bool
    record: dict[str, Any] | None
    dlq_reason: str | None
    raw_snippet: str


def validate_and_normalize(
    raw_payload: str | bytes,
    ingest_ts_ms: int | None = None,
) -> ValidationResult:
    """Validate raw Wikimedia RecentChange JSON and normalize into the canonical event contract."""
    ts_now = ingest_ts_ms if ingest_ts_ms is not None else int(time.time() * 1000)
    raw_str = raw_payload.decode("utf-8", errors="replace") if isinstance(raw_payload, bytes) else raw_payload
    snippet = raw_str[:500]

    try:
        obj = json.loads(raw_str)
    except json.JSONDecodeError:
        return ValidationResult(ok=False, record=None, dlq_reason="INVALID_JSON", raw_snippet=snippet)

    if not isinstance(obj, dict):
        return ValidationResult(ok=False, record=None, dlq_reason="NOT_AN_OBJECT", raw_snippet=snippet)

    meta = obj.get("meta")
    if not isinstance(meta, dict):
        return ValidationResult(ok=False, record=None, dlq_reason="MISSING_META", raw_snippet=snippet)

    event_id = meta.get("id")
    wiki = obj.get("wiki")
    event_type = obj.get("type")
    ts_sec = obj.get("timestamp")

    if not event_id or not isinstance(event_id, str):
        return ValidationResult(ok=False, record=None, dlq_reason="MISSING_EVENT_ID", raw_snippet=snippet)
    if not wiki or not isinstance(wiki, str):
        return ValidationResult(ok=False, record=None, dlq_reason="MISSING_WIKI", raw_snippet=snippet)
    if not event_type or not isinstance(event_type, str):
        return ValidationResult(ok=False, record=None, dlq_reason="MISSING_TYPE", raw_snippet=snippet)
    if not isinstance(ts_sec, (int, float)) or isinstance(ts_sec, bool) or ts_sec <= 0:
        return ValidationResult(ok=False, record=None, dlq_reason="INVALID_TIMESTAMP", raw_snippet=snippet)

    event_ts_ms = int(float(ts_sec) * 1000)
    if event_ts_ms - ts_now > MAX_FUTURE_SKEW_MS:
        return ValidationResult(ok=False, record=None, dlq_reason="FUTURE_TIMESTAMP", raw_snippet=snippet)

    length_obj = obj.get("length")
    if isinstance(length_obj, dict):
        len_old = int(length_obj.get("old") or 0)
        len_new = int(length_obj.get("new") or 0)
    else:
        len_old, len_new = 0, 0
    delta_bytes = len_new - len_old

    record = {
        "event_id": event_id,
        "wiki": wiki,
        "event_type": event_type,
        "namespace": int(obj.get("namespace") or 0),
        "title": str(obj.get("title") or "")[:300],
        "editor": str(obj.get("user") or "unknown")[:128],
        "is_bot": bool(obj.get("bot", False)),
        "is_minor": bool(obj.get("minor", False)),
        "len_old": len_old,
        "len_new": len_new,
        "delta_bytes": delta_bytes,
        "is_large_deletion": bool(delta_bytes <= LARGE_DELETION_THRESHOLD),
        "event_ts_ms": event_ts_ms,
        "ingest_ts_ms": ts_now,
    }
    return ValidationResult(ok=True, record=record, dlq_reason=None, raw_snippet=snippet)
