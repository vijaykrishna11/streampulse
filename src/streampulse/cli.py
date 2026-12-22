"""CLI entrypoint for StreamPulse."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from streampulse.benchmark import run_live_benchmark
from streampulse.capture import capture_wikimedia_sse
from streampulse.config import DATA_RAW_DIR, RESULTS_DIR, ensure_dirs, load_config
from streampulse.report import generate_all_reports


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="StreamPulse Kafka + Flink + Iceberg CLI")
    parser.add_argument("stage", choices=["capture", "benchmark", "report", "all"])
    parser.add_argument("--config", type=Path, default=None)
    args = parser.parse_args(argv)

    ensure_dirs()
    cfg = load_config(args.config)

    if args.stage in ("capture", "all"):
        wm = cfg["wikimedia"]
        res = capture_wikimedia_sse(
            wm["sse_url"],
            DATA_RAW_DIR / "wikimedia_capture.ndjson",
            wm["user_agent"],
            duration_seconds=int(wm["capture_seconds"]),
            max_events=int(wm["capture_max_events"]),
        )
        (RESULTS_DIR / "capture_manifest.json").write_text(json.dumps(res, indent=2), encoding="utf-8")

    if args.stage in ("benchmark", "all"):
        run_live_benchmark(cfg)

    if args.stage in ("report", "all"):
        generate_all_reports()


if __name__ == "__main__":
    main()
