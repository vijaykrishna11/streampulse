"""Capture real live Wikimedia EventStreams SSE events into local NDJSON for replay."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import requests


def capture_wikimedia_sse(
    sse_url: str,
    out_path: Path,
    user_agent: str,
    duration_seconds: int = 90,
    max_events: int = 4000,
) -> dict[str, Any]:
    """Stream real Wikimedia RecentChange SSE payloads into an NDJSON file."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    headers = {
        "User-Agent": user_agent,
        "Accept": "text/event-stream",
    }
    t0 = time.monotonic()
    count = 0
    errors = 0
    with requests.get(sse_url, headers=headers, stream=True, timeout=(10, 30)) as resp:
        resp.raise_for_status()
        with out_path.open("w", encoding="utf-8") as fh:
            for line in resp.iter_lines(decode_unicode=True):
                if time.monotonic() - t0 >= duration_seconds or count >= max_events:
                    break
                if not line or not line.startswith("data: "):
                    continue
                payload = line[6:].strip()
                if not payload:
                    continue
                # Verify it is parseable JSON before recording the raw payload
                try:
                    json.loads(payload)
                except json.JSONDecodeError:
                    errors += 1
                    continue
                fh.write(json.dumps({"captured_ts_ms": int(time.time() * 1000), "raw": payload}) + "\n")
                count += 1
    elapsed = time.monotonic() - t0
    return {
        "source_url": sse_url,
        "out_path": str(out_path),
        "events_captured": count,
        "malformed_skipped": errors,
        "elapsed_s": round(elapsed, 2),
        "avg_eps": round(count / max(elapsed, 0.001), 2),
        "bytes": out_path.stat().st_size,
    }
