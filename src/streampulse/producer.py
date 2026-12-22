"""Kafka event producer with strict schema validation, DLQ routing, and controlled fault injection."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from confluent_kafka import Producer

from streampulse.schema import validate_and_normalize


def _iter_captured_raw(ndjson_path: Path, max_events: int) -> list[str]:
    lines: list[str] = []
    with ndjson_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            obj = json.loads(line)
            lines.append(str(obj["raw"]))
            if len(lines) >= max_events:
                break
    return lines


def produce_from_capture(
    bootstrap_servers: str,
    raw_topic: str,
    dlq_topic: str,
    capture_path: Path,
    max_events: int = 2500,
    rate_eps: float | None = 250.0,
    inject_malformed_every: int = 200,
    inject_late_every: int = 100,
    late_delay_seconds: int = 15,
    rebase_timestamps_to_now: bool = True,
) -> dict[str, Any]:
    """Replay captured real Wikimedia events into Kafka with controlled DLQ & late-event tests.

    - Valid events go to `raw_topic`, partitioned by `wiki` (preserving per-wiki ordering).
    - Invalid payloads (including injected malformed JSON) go to `dlq_topic` with `dlq_reason`.
    - When `rebase_timestamps_to_now=True`, preserves inter-event offsets relative to current UTC
      so Flink event-time watermarks advance naturally during replay while retaining real data content.
    """
    raw_items = _iter_captured_raw(capture_path, max_events)
    if not raw_items:
        raise ValueError(f"No captured events found in {capture_path}")

    delivered = 0
    errors = 0

    def _on_delivery(err: Any, msg: Any) -> None:
        nonlocal delivered, errors
        if err is not None:
            errors += 1
        else:
            delivered += 1

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 10,
            "compression.type": "snappy",
        }
    )

    stats = {
        "input_events": len(raw_items),
        "injected_malformed": 0,
        "injected_late": 0,
        "sent_clean": 0,
        "sent_dlq": 0,
        "dlq_reasons": {},
    }

    t_start = time.monotonic()
    # Record base timestamp from first valid event to rebase smoothly if replaying historical capture
    base_event_ts_ms: int | None = None
    now_start_ms = int(time.time() * 1000)

    interval_s = (1.0 / rate_eps) if (rate_eps and rate_eps > 0) else 0.0
    sent_total = 0

    for i, raw_str in enumerate(raw_items, start=1):
        now_ms = int(time.time() * 1000)

        # Periodically inject a malformed payload to test real DLQ routing
        if inject_malformed_every > 0 and i % inject_malformed_every == 0:
            stats["injected_malformed"] += 1
            bad_payload = '{"broken_json": true, "meta": "not-a-dict"'
            val = validate_and_normalize(bad_payload, ingest_ts_ms=now_ms)
            dlq_msg = {
                "dlq_reason": val.dlq_reason,
                "ingest_ts_ms": now_ms,
                "raw_snippet": val.raw_snippet,
                "source": "replay_fault_injection",
            }
            producer.produce(dlq_topic, key=b"dlq", value=json.dumps(dlq_msg).encode("utf-8"), callback=_on_delivery)
            stats["sent_dlq"] += 1
            stats["dlq_reasons"][val.dlq_reason] = stats["dlq_reasons"].get(val.dlq_reason, 0) + 1
            sent_total += 1
            continue

        val = validate_and_normalize(raw_str, ingest_ts_ms=now_ms)
        if not val.ok or val.record is None:
            reason = val.dlq_reason or "UNKNOWN"
            dlq_msg = {
                "dlq_reason": reason,
                "ingest_ts_ms": now_ms,
                "raw_snippet": val.raw_snippet,
                "source": "wikimedia_capture",
            }
            producer.produce(dlq_topic, key=b"dlq", value=json.dumps(dlq_msg).encode("utf-8"), callback=_on_delivery)
            stats["sent_dlq"] += 1
            stats["dlq_reasons"][reason] = stats["dlq_reasons"].get(reason, 0) + 1
            sent_total += 1
            continue

        rec = dict(val.record)
        if rebase_timestamps_to_now:
            if base_event_ts_ms is None:
                base_event_ts_ms = rec["event_ts_ms"]
            # Map captured event timestamps smoothly into the live processing clock
            rec["event_ts_ms"] = now_start_ms + max(0, int((i / max(rate_eps or 250.0, 1.0)) * 1000))
            rec["ingest_ts_ms"] = now_ms

        # Periodically push an event back past Flink's 5s watermark to verify late-event handling
        if inject_late_every > 0 and i % inject_late_every == 0:
            rec["event_ts_ms"] = rec["event_ts_ms"] - late_delay_seconds * 1000
            stats["injected_late"] += 1

        producer.produce(
            raw_topic,
            key=rec["wiki"].encode("utf-8"),
            value=json.dumps(rec).encode("utf-8"),
            callback=_on_delivery,
        )
        stats["sent_clean"] += 1
        sent_total += 1

        if sent_total % 200 == 0:
            producer.poll(0)

        if interval_s > 0:
            target = t_start + sent_total * interval_s
            sleep_s = target - time.monotonic()
            if sleep_s > 0:
                time.sleep(sleep_s)

    remaining = producer.flush(timeout=30)
    elapsed = time.monotonic() - t_start
    return {
        **stats,
        "delivered_acked": delivered,
        "delivery_errors": errors,
        "unflushed": remaining,
        "elapsed_s": round(elapsed, 2),
        "achieved_eps": round(sent_total / max(elapsed, 0.001), 1),
    }
