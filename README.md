<!-- Portfolio visual header: insert at top of README.md, above existing title. Keep existing content below. -->
![StreamPulse](docs/assets/banner.svg)

# StreamPulse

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
- **Source:** `https://stream.wikimedia.org/v2/stream/recentchange` (real global Wikipedia/Wikidata edits)
- **Captured:** **2,082** live events over **60.06s** (**34.67** events/s, 2.99 MB NDJSON)
- **Batch 1 (paced + faults):** **1,990** clean + **10** DLQ (10 injected malformed JSON), **10** events shifted 15s late past Flink's 5s watermark — **100.0** events/s
- **Batch 2 (burst):** **995** clean + **5** DLQ — **300.1** events/s
- **Delivery errors / unflushed:** 0 errors, 0 unflushed (`acks=all`, `enable.idempotence=true`)

### 2. End-to-End Reconciliation (Producer → Kafka → Iceberg)

| Stream | Producer Sent | Kafka Topic Total | Iceberg Committed | Duplicates Dropped |
|---|---:|---:|---:|---:|
| Clean Events (`events_clean`) | 2,985 | 2,985 | **1,990** | 995 |
| Dead-Letter Queue (`dlq_events`) | 15 | 15 | **15** | 0 |
| Window Metrics (`wiki_window_metrics`, Flink) | — | 3 | **3** | 0 |
| Anomalies (`anomalies`, Flink) | — | 9 | **6** | 3 |

*Why `995` duplicates dropped?* Batch 2 intentionally replayed the first 1,000 events of the capture (`995` clean + `5` malformed) at burst speed (300 eps). The idempotent PyIceberg sink deduplicated by `event_id` (and `(anomaly_type, event_id)` for Flink alerts), confirming zero lost unique events (`1,990 / 1,990` clean + `15 / 15` DLQ).

![Reconciliation](results/figures/reconciliation.png)

![Kafka partition distribution](results/figures/kafka_partitions.png)

### 3. Flink 1.20 Checkpointing, Fault Recovery & Latency
- **Checkpointing:** **6** completed, **3** failed, **1** restored (latest duration: **31 ms**, latest state size: **45129 bytes**)
- **TaskManager kill/restart test (`docker restart sp-flink-tm`):** returned to **`RUNNING`** in **6.95s** (restored checkpoints: **1**)
- **Flink anomaly alert latency** (`LARGE_DELETION`, `delta_bytes <= -1000`, n=9): p50 **0.0 ms**, p95 **0.0 ms**, p99 **0.0 ms** *(note: Flink SQL `UNIX_TIMESTAMP()` has 1-second resolution)*
- **Prometheus scrape targets:** `flink_jobmanager=up, flink_taskmanager=up`
- **Flink consumer group lag at drain:** **0** messages

### 4. Apache Iceberg Time-Travel, Schema Evolution & DuckDB Query
- **Multi-snapshot time-travel (`events_clean`):**
  - Snapshot 1 (`838769365449231069`): **995** rows
  - Snapshot 2 (`4698158173540853353`): **1,990** rows
  - Total snapshots recorded: **2**
- **Non-breaking schema evolution:** added nullable column `edit_severity` (14 → 15 columns); old Parquet rows still readable: **`True`**
- **DuckDB `iceberg_scan` count check:** **1,990** rows read directly from Iceberg metadata on RustFS S3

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
