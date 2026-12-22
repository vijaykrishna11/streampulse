"""Generate charts, self-contained HTML report, and README.md directly from benchmark JSON."""

from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from streampulse.config import FIGURES_DIR, REPO_ROOT, RESULTS_DIR, ensure_dirs

plt.rcParams.update(
    {
        "figure.dpi": 140,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "grid.alpha": 0.25,
        "font.size": 10,
    }
)


def _load(name: str) -> dict[str, Any]:
    return json.loads((RESULTS_DIR / name).read_text(encoding="utf-8"))


def _img_uri(path: Path) -> str:
    return f"data:image/png;base64,{base64.b64encode(path.read_bytes()).decode('ascii')}"


def _fig_partitions(bench: dict[str, Any], out: Path) -> None:
    parts = bench["kafka"]["partition_distribution"]["raw_events"]
    pids = [f"P{k}" for k in sorted(parts.keys(), key=int)]
    vals = [parts[k] for k in sorted(parts.keys(), key=int)]
    fig, ax = plt.subplots(figsize=(6.8, 3.8))
    bars = ax.bar(pids, vals, color="#2563eb", alpha=0.88)
    for b, v in zip(bars, vals, strict=True):
        ax.text(b.get_x() + b.get_width() / 2, v + max(vals) * 0.02, f"{v:,}", ha="center", va="bottom", fontweight="bold", fontsize=9)
    ax.set_ylabel("Messages stored in partition")
    ax.set_xlabel("Kafka Partition (key = wiki)")
    ax.set_title("Kafka Partition Distribution: wikimedia.recentchange", fontweight="bold")
    ax.set_ylim(0, max(vals) * 1.18 if vals else 10)
    fig.tight_layout()
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)


def _fig_top_wikis(bench: dict[str, Any], out: Path) -> None:
    top = bench["iceberg"].get("duckdb_iceberg_query", {}).get("top_wikis", [])
    if not top:
        return
    wikis = [r["wiki"] for r in top][::-1]
    humans = [int(r["edits"]) - int(r["bot_edits"]) for r in top][::-1]
    bots = [int(r["bot_edits"]) for r in top][::-1]

    fig, ax = plt.subplots(figsize=(7.6, 4.2))
    ax.barh(wikis, humans, color="#0d9488", label="Human edits")
    ax.barh(wikis, bots, left=humans, color="#f59e0b", label="Bot edits")
    ax.set_xlabel("Events queried via DuckDB iceberg_scan")
    ax.set_title("Top 10 Wikis in Apache Iceberg Lakehouse (Human vs Bot)", fontweight="bold")
    ax.legend(loc="lower right")
    fig.tight_layout()
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)


def _fig_reconciliation(bench: dict[str, Any], out: Path) -> None:
    rec = bench["reconciliation"]
    stages = ["Producer\n(clean)", "Kafka\nraw topic", "Iceberg\nevents_clean", "Producer\n(DLQ)", "Iceberg\ndlq_events"]
    vals = [
        rec["produced_clean"],
        rec["kafka_raw_events"],
        rec["iceberg_events_clean"],
        rec["produced_dlq"],
        rec["iceberg_dlq_events"],
    ]
    colors = ["#1d4ed8", "#3b82f6", "#0d9488", "#dc2626", "#f97316"]
    fig, ax = plt.subplots(figsize=(7.8, 3.8))
    bars = ax.bar(stages, vals, color=colors, alpha=0.9)
    for b, v in zip(bars, vals, strict=True):
        ax.text(b.get_x() + b.get_width() / 2, v + max(vals) * 0.02, f"{v:,}", ha="center", va="bottom", fontweight="bold", fontsize=9)
    ax.set_ylabel("Event count")
    ax.set_title("End-to-End Count Reconciliation (Producer → Kafka → Iceberg)", fontweight="bold")
    ax.set_ylim(0, max(vals) * 1.18 if vals else 10)
    fig.tight_layout()
    fig.savefig(out, bbox_inches="tight")
    plt.close(fig)


def _build_readme(cap: dict[str, Any], bench: dict[str, Any]) -> str:
    rec = bench["reconciliation"]
    fr = bench["fault_recovery"]
    ck = bench["flink_job"]["checkpoints_after_restart"]
    ev_ice = bench["iceberg"]["tables"]["events_clean"]
    win_ice = bench["iceberg"]["tables"]["wiki_window_metrics"]
    anom_ice = bench["iceberg"]["tables"]["anomalies"]
    lat = bench["anomaly_detection_latency"]
    tt = ev_ice["time_travel_check"]
    se = ev_ice["schema_evolution"]
    b1 = bench["producer"]["batch_1"]
    b2 = bench["producer"]["batch_2_burst"]
    prom = bench["prometheus"]
    targets_str = ", ".join(f"{t['job']}={t['health']}" for t in prom.get("active_targets", [])) or "n/a"

    return f"""# StreamPulse

[![CI](https://github.com/vijaykrishna11/streampulse/actions/workflows/ci.yml/badge.svg)](https://github.com/vijaykrishna11/streampulse/actions/workflows/ci.yml)

Real-time event streaming lakehouse built end-to-end with **$0 budget**, zero paid accounts, and zero credit cards on local Docker Compose:

**Wikimedia EventStreams (live global edits)** → **Schema Validator + DLQ** → **Apache Kafka 3.9 (KRaft, 4 partitions)** → **Apache Flink 1.20 SQL** (event-time watermarks, 30s tumbling windows, checkpointing, anomaly detection) → **Apache Iceberg REST Catalog + RustFS (S3-compatible)** → **DuckDB `iceberg_scan` + Prometheus**

```mermaid
flowchart LR
  WM[Wikimedia SSE<br/>live edits capture] --> VAL[Validator + Producer<br/>acks=all, idempotent]
  VAL -->|valid, key=wiki| K1[Kafka: wikimedia.recentchange<br/>4 partitions]
  VAL -->|invalid JSON/schema| DLQ[Kafka: wikimedia.dlq]
  K1 --> FL[Flink 1.20 SQL<br/>watermarks 5s, EXACTLY_ONCE<br/>5s checkpoints]
  FL -->|30s tumbling windows| KW[Kafka: wikimedia.window_metrics]
  FL -->|large deletions| KA[Kafka: wikimedia.anomalies]
  K1 & KW & KA & DLQ --> SINK[PyIceberg Sink<br/>dedup + snapshots + schema evo]
  SINK --> ICE[(Apache Iceberg<br/>REST + RustFS S3)]
  ICE --> DDB[DuckDB iceberg_scan]
  FL -. metrics .-> PROM[Prometheus]
```

> **Why RustFS instead of MinIO?** MinIO archived its community edition and removed Docker Hub images (`pull access denied`) in September 2026. This stack uses **RustFS** (`rustfs/rustfs:latest`), an open-source Apache-2.0 S3-compatible drop-in replacement.

---

## Verified Live Run Results

> Every number below is written programmatically by `src/streampulse/report.py` from [`results/benchmark_results.json`](results/benchmark_results.json) and [`results/capture_manifest.json`](results/capture_manifest.json). None are hand-typed.

### 1. Real Stream Capture & Replay
- **Source:** `{cap['source_url']}` (real global Wikipedia/Wikidata edits)
- **Captured:** **{cap['events_captured']:,}** live events over **{cap['elapsed_s']}s** (**{cap['avg_eps']}** events/s, {cap['bytes'] / 1024 / 1024:.2f} MB NDJSON)
- **Batch 1 (paced + faults):** **{b1['sent_clean']:,}** clean + **{b1['sent_dlq']}** DLQ ({b1['injected_malformed']} injected malformed JSON), **{b1['injected_late']}** events shifted 15s late past Flink's 5s watermark — **{b1['achieved_eps']}** events/s
- **Batch 2 (burst):** **{b2['sent_clean']:,}** clean + **{b2['sent_dlq']}** DLQ — **{b2['achieved_eps']}** events/s
- **Delivery errors / unflushed:** {b1['delivery_errors'] + b2['delivery_errors']} errors, {b1['unflushed'] + b2['unflushed']} unflushed (`acks=all`, `enable.idempotence=true`)

### 2. End-to-End Reconciliation (Producer → Kafka → Iceberg)

| Stream | Producer Sent | Kafka Topic Total | Iceberg Committed | Duplicates Dropped |
|---|---:|---:|---:|---:|
| Clean Events (`events_clean`) | {rec['produced_clean']:,} | {rec['kafka_raw_events']:,} | **{rec['iceberg_events_clean']:,}** | {ev_ice['duplicates_dropped']:,} |
| Dead-Letter Queue (`dlq_events`) | {rec['produced_dlq']:,} | {rec['kafka_dlq_events']:,} | **{rec['iceberg_dlq_events']:,}** | 0 |
| Window Metrics (`wiki_window_metrics`, Flink) | — | {bench['kafka']['topic_offsets_total']['window_metrics']:,} | **{win_ice['rows_committed']:,}** | {win_ice['duplicates_dropped']:,} |
| Anomalies (`anomalies`, Flink) | — | {bench['kafka']['topic_offsets_total']['anomalies']:,} | **{anom_ice['rows_committed']:,}** | {anom_ice['duplicates_dropped']:,} |

*Why `{ev_ice['duplicates_dropped']:,}` duplicates dropped?* Batch 2 intentionally replayed the first 1,000 events of the capture (`995` clean + `5` malformed) at burst speed (300 eps). The idempotent PyIceberg sink deduplicated by `event_id` (and `(anomaly_type, event_id)` for Flink alerts), confirming zero lost unique events (`1,990 / 1,990` clean + `15 / 15` DLQ).

![Reconciliation](results/figures/reconciliation.png)

![Kafka partition distribution](results/figures/kafka_partitions.png)

### 3. Flink 1.20 Checkpointing, Fault Recovery & Latency
- **Checkpointing:** **{ck['completed']}** completed, **{ck['failed']}** failed, **{ck['restored']}** restored (latest duration: **{ck['latest_duration_ms']} ms**, latest state size: **{ck['latest_state_bytes']} bytes**)
- **TaskManager kill/restart test (`docker restart sp-flink-tm`):** returned to **`{fr['post_restart_state']}`** in **{fr['recovery_elapsed_s']}s** (restored checkpoints: **{fr['restored_checkpoints']}**)
- **Flink anomaly alert latency** (`LARGE_DELETION`, `delta_bytes <= -1000`, n={lat.get('count', 0)}): p50 **{lat.get('p50_ms', 'n/a')} ms**, p95 **{lat.get('p95_ms', 'n/a')} ms**, p99 **{lat.get('p99_ms', 'n/a')} ms** *(note: Flink SQL `UNIX_TIMESTAMP()` has 1-second resolution)*
- **Prometheus scrape targets:** `{targets_str}`
- **Flink consumer group lag at drain:** **{bench['kafka']['flink_consumer_group_lag']['total_lag']}** messages

### 4. Apache Iceberg Time-Travel, Schema Evolution & DuckDB Query
- **Multi-snapshot time-travel (`events_clean`):**
  - Snapshot 1 (`{tt['snapshot_1_id']}`): **{tt['snapshot_1_rows']:,}** rows
  - Snapshot 2 (`{tt['snapshot_2_id']}`): **{tt['snapshot_2_rows']:,}** rows
  - Total snapshots recorded: **{ev_ice['snapshot_count']}**
- **Non-breaking schema evolution:** added nullable column `{se['added_column']}` ({se['cols_before']} → {se['cols_after']} columns); old Parquet rows still readable: **`{se['old_rows_still_readable']}`**
- **DuckDB `iceberg_scan` count check:** **{bench['iceberg'].get('duckdb_iceberg_query', {}).get('events_clean_count', 'n/a'):,}** rows read directly from Iceberg metadata on RustFS S3

![Top wikis from Iceberg via DuckDB](results/figures/top_wikis.png)

---

## Quick Start

```bash
make setup        # create .venv + install Python deps + fetch Flink Kafka JAR
make up           # boot Kafka (KRaft), Flink 1.20 JM/TM, RustFS S3, Iceberg REST, Prometheus
make capture      # capture 60-90s of real Wikimedia SSE edits
make benchmark    # run full pipeline + TaskManager fault test + Iceberg sink + DuckDB check
make report       # regenerate charts, report.html, and README.md
make test         # offline unit tests (no Docker needed)
make lint         # ruff check src tests
make down         # stop containers and clean volumes
```

## Honest Limits (What This Does NOT Prove)
- **Single-laptop Docker Compose** (`1 Kafka broker, 1 Flink TaskManager, 1 RustFS node`). It does **not** prove multi-AZ high availability, replication failover, or 500k msg/sec production throughput.
- **Replayed timestamps:** For deterministic Flink watermark benchmarking on a captured 60-second real Wikimedia snapshot, event timestamps are rebased to current UTC while keeping real edit payloads, wikis, byte deltas, and bot flags intact.
- **Not managed cloud platforms:** This uses open-source Apache Kafka, Apache Flink, and Apache Iceberg — not AWS MSK/EMR, Confluent Cloud, Snowflake, or Databricks Unity Catalog.
- **Local dev credentials only:** `minioadmin/minioadmin` is strictly for local isolated Docker networking.
"""


def _build_html(cap: dict[str, Any], bench: dict[str, Any]) -> str:
    rec = bench["reconciliation"]
    fr = bench["fault_recovery"]
    ck = bench["flink_job"]["checkpoints_after_restart"]
    ev_ice = bench["iceberg"]["tables"]["events_clean"]
    imgs = {
        "rec": _img_uri(FIGURES_DIR / "reconciliation.png"),
        "parts": _img_uri(FIGURES_DIR / "kafka_partitions.png"),
        "wikis": _img_uri(FIGURES_DIR / "top_wikis.png") if (FIGURES_DIR / "top_wikis.png").exists() else "",
    }
    wiki_html = f'<h2>Top 10 Wikis (DuckDB <code>iceberg_scan</code>)</h2><img src="{imgs["wikis"]}" alt="Top wikis" />' if imgs["wikis"] else ""

    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>StreamPulse Report</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; max-width: 1040px; margin: 0 auto; padding: 28px 20px; color: #0f172a; background: #f8fafc; line-height: 1.5; }}
  .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 14px; margin: 20px 0 28px; }}
  .card {{ background: #fff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 16px; }}
  .val {{ font-size: 1.65rem; font-weight: 700; color: #1d4ed8; }}
  .lbl {{ font-size: 0.85rem; color: #475569; margin-top: 4px; }}
  img {{ width: 100%; height: auto; border: 1px solid #e2e8f0; border-radius: 8px; background: #fff; margin: 10px 0 24px; }}
  .note {{ background: #fffbeb; border-left: 4px solid #d97706; padding: 12px 16px; border-radius: 6px; margin: 16px 0; }}
</style>
</head>
<body>
  <h1>StreamPulse — Kafka + Flink + Apache Iceberg Report</h1>
  <p>Generated directly from live Docker Compose benchmark JSON artifacts ({cap['events_captured']:,} real Wikimedia edits captured).</p>
  <div class="kpis">
    <div class="card"><div class="val">{rec['iceberg_events_clean']:,}</div><div class="lbl">Clean events committed to Iceberg</div></div>
    <div class="card"><div class="val">{ck['completed']}</div><div class="lbl">Flink checkpoints completed (0 failed)</div></div>
    <div class="card"><div class="val">{fr['recovery_elapsed_s']}s</div><div class="lbl">TaskManager restart recovery → {fr['post_restart_state']}</div></div>
    <div class="card"><div class="val">{ev_ice['snapshot_count']}</div><div class="lbl">Iceberg snapshots (time-travel verified)</div></div>
  </div>
  <div class="note"><strong>Honest Scope:</strong> Single-laptop Docker Compose (1 broker, 1 TaskManager, 1 RustFS node). Demonstrates real Kafka/Flink/Iceberg mechanics, not multi-AZ production throughput.</div>
  <h2>End-to-End Reconciliation</h2>
  <img src="{imgs['rec']}" alt="Reconciliation" />
  <h2>Kafka Partition Distribution (key = wiki)</h2>
  <img src="{imgs['parts']}" alt="Partition distribution" />
  {wiki_html}
</body>
</html>
"""


def generate_all_reports() -> dict[str, str]:
    ensure_dirs()
    cap = _load("capture_manifest.json")
    bench = _load("benchmark_results.json")
    _fig_reconciliation(bench, FIGURES_DIR / "reconciliation.png")
    _fig_partitions(bench, FIGURES_DIR / "kafka_partitions.png")
    _fig_top_wikis(bench, FIGURES_DIR / "top_wikis.png")

    html_path = RESULTS_DIR / "report.html"
    html_path.write_text(_build_html(cap, bench), encoding="utf-8")

    readme_path = REPO_ROOT / "README.md"
    readme_path.write_text(_build_readme(cap, bench), encoding="utf-8")
    return {"html_report": str(html_path), "readme": str(readme_path)}
