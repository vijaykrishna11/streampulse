"""End-to-end live benchmark orchestrator for StreamPulse."""

from __future__ import annotations

import json
import subprocess
import time
from typing import Any

import numpy as np
import requests

from streampulse.config import DATA_RAW_DIR, RESULTS_DIR, ensure_dirs
from streampulse.iceberg_sink import consume_topic_all, sink_kafka_to_iceberg
from streampulse.kafka_admin import consumer_group_lag, ensure_topics, topic_end_offsets
from streampulse.producer import produce_from_capture


def _flink_get(rest_url: str, path: str) -> dict[str, Any]:
    resp = requests.get(f"{rest_url}{path}", timeout=10)
    resp.raise_for_status()
    return resp.json()


def submit_flink_sql(jm_container: str = "sp-flink-jm", sql_file: str = "/opt/flink/sql/pipeline.sql") -> str:
    """Submit Flink SQL script to JobManager using sql-client.sh detached mode."""
    cmd = ["docker", "exec", jm_container, "/opt/flink/bin/sql-client.sh", "-f", sql_file]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
    if res.returncode != 0:
        raise RuntimeError(f"Flink SQL submit failed (rc={res.returncode}):\n{res.stdout}\n{res.stderr}")
    return res.stdout


def wait_for_running_job(rest_url: str, timeout_s: int = 60) -> dict[str, Any]:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        try:
            data = _flink_get(rest_url, "/jobs/overview")
            jobs = data.get("jobs", [])
            running = [j for j in jobs if j.get("state") == "RUNNING"]
            if running:
                return running[0]
        except Exception:
            pass
        time.sleep(2)
    raise TimeoutError("No RUNNING Flink job appeared within timeout")


def fetch_flink_checkpoints(rest_url: str, job_id: str) -> dict[str, Any]:
    data = _flink_get(rest_url, f"/jobs/{job_id}/checkpoints")
    counts = data.get("counts", {})
    latest_comp = (data.get("latest") or {}).get("completed") or {}
    summary = (data.get("summary") or {}).get("end_to_end_duration") or {}
    state_sz = (data.get("summary") or {}).get("state_size") or {}
    return {
        "completed": int(counts.get("completed", 0)),
        "failed": int(counts.get("failed", 0)),
        "restored": int(counts.get("restored", 0)),
        "latest_duration_ms": latest_comp.get("end_to_end_duration"),
        "latest_state_bytes": latest_comp.get("state_size"),
        "avg_duration_ms": summary.get("avg"),
        "p95_duration_ms": summary.get("p95"),
        "max_state_bytes": state_sz.get("max"),
    }


def query_prometheus_metrics(prom_url: str) -> dict[str, Any]:
    """Query live Prometheus scrape targets and sample Flink metrics."""
    out: dict[str, Any] = {}
    try:
        targets = requests.get(f"{prom_url}/api/v1/targets", timeout=10).json()
        active = targets.get("data", {}).get("activeTargets", [])
        out["active_targets"] = [
            {"job": t.get("labels", {}).get("job"), "health": t.get("health")} for t in active
        ]
        for metric_name in (
            "flink_jobmanager_numRunningJobs",
            "flink_jobmanager_job_numberOfCompletedCheckpoints",
            "flink_taskmanager_job_task_operator_currentInputWatermark",
        ):
            r = requests.get(f"{prom_url}/api/v1/query", params={"query": metric_name}, timeout=10).json()
            vals = r.get("data", {}).get("result", [])
            out[metric_name] = len(vals)
    except Exception as exc:
        out["error"] = str(exc)
    return out


def _measure_anomaly_latency_ms(bootstrap_servers: str, topic: str) -> dict[str, Any]:
    rows = consume_topic_all(bootstrap_servers, topic, "sp-latency-probe", idle_timeout_s=3.0, max_wait_s=15.0)
    if not rows:
        return {"count": 0}
    lags = [float(r["detected_ts_ms"]) - float(r["event_ts_ms"]) for r in rows if "detected_ts_ms" in r and "event_ts_ms" in r]
    # Note: Flink SQL UNIX_TIMESTAMP() has 1s granularity, so clamp negative sub-second rounding to 0
    lags_pos = [max(0.0, v) for v in lags]
    return {
        "count": len(lags_pos),
        "p50_ms": round(float(np.quantile(lags_pos, 0.50)), 1),
        "p95_ms": round(float(np.quantile(lags_pos, 0.95)), 1),
        "p99_ms": round(float(np.quantile(lags_pos, 0.99)), 1),
        "max_ms": round(float(np.max(lags_pos)), 1),
    }


def _wait_for_checkpoints(rest_url: str, job_id: str, min_completed: int = 2, timeout_s: int = 45) -> dict[str, Any]:
    t0 = time.monotonic()
    last: dict[str, Any] = {}
    while time.monotonic() - t0 < timeout_s:
        last = fetch_flink_checkpoints(rest_url, job_id)
        if last["completed"] >= min_completed:
            return last
        time.sleep(2)
    return last


def run_live_benchmark(cfg: dict[str, Any]) -> dict[str, Any]:
    """Execute full live end-to-end streaming benchmark on Docker Compose stack."""
    ensure_dirs()
    k_cfg = cfg["kafka"]
    bs = k_cfg["bootstrap_servers"]
    topics = k_cfg["topics"]
    rest_url = cfg["flink"]["rest_url"]
    prom_url = cfg["flink"]["prometheus_url"]
    capture_path = DATA_RAW_DIR / "wikimedia_capture.ndjson"
    if not capture_path.exists():
        raise FileNotFoundError(f"Missing {capture_path} — run capture first.")

    # 1. Provision Kafka topics (4 partitions each)
    topic_status = ensure_topics(
        bs,
        [topics["raw_events"], topics["dlq_events"], topics["window_metrics"], topics["anomalies"]],
        num_partitions=int(k_cfg["partitions"]),
        replication_factor=int(k_cfg["replication_factor"]),
    )

    # 2. Submit Flink SQL streaming job
    submit_out = submit_flink_sql()
    job_info = wait_for_running_job(rest_url, timeout_s=60)
    job_id = job_info["jid"]

    # 3. Replay Batch 1 (real Wikimedia events + malformed JSON + late events)
    wm_cfg = cfg["wikimedia"]
    prod_batch1 = produce_from_capture(
        bootstrap_servers=bs,
        raw_topic=topics["raw_events"],
        dlq_topic=topics["dlq_events"],
        capture_path=capture_path,
        max_events=2000,
        rate_eps=100.0,
        inject_malformed_every=int(wm_cfg["inject_malformed_every"]),
        inject_late_every=int(wm_cfg["inject_late_every"]),
        late_delay_seconds=int(wm_cfg["late_delay_seconds"]),
        rebase_timestamps_to_now=True,
    )

    # Wait for Flink checkpoints & watermark emission of 30s tumbling windows
    ckpts_before_restart = _wait_for_checkpoints(rest_url, job_id, min_completed=2, timeout_s=45)

    # 4. Fault-tolerance test: restart Flink TaskManager container mid-stream and verify recovery!
    t_fault = time.monotonic()
    subprocess.run(["docker", "restart", "sp-flink-tm"], check=True, capture_output=True, text=True, timeout=60)
    # Wait for job to return to RUNNING state after TM rejoin
    recovery_state = "UNKNOWN"
    while time.monotonic() - t_fault < 90:
        try:
            ov = _flink_get(rest_url, f"/jobs/{job_id}")
            st = ov.get("state", "UNKNOWN")
            if st == "RUNNING" and time.monotonic() - t_fault > 5:
                recovery_state = st
                break
            recovery_state = st
        except Exception:
            pass
        time.sleep(2)
    recovery_s = round(time.monotonic() - t_fault, 2)

    # 5. Replay Batch 2 (burst test at higher rate to advance watermark & close windows!)
    prod_batch2 = produce_from_capture(
        bootstrap_servers=bs,
        raw_topic=topics["raw_events"],
        dlq_topic=topics["dlq_events"],
        capture_path=capture_path,
        max_events=1000,
        rate_eps=300.0,
        inject_malformed_every=int(wm_cfg["inject_malformed_every"]),
        inject_late_every=0,
        late_delay_seconds=0,
        rebase_timestamps_to_now=True,
    )
    # Push watermark forward by sleeping slightly past 5s watermark + idle timeout so windows flush
    time.sleep(10)
    ckpts_after_restart = fetch_flink_checkpoints(rest_url, job_id)

    # 6. Collect Kafka topic offsets, consumer lag, anomaly latency, and Prometheus metrics
    offsets = {name: topic_end_offsets(bs, tname) for name, tname in topics.items()}
    flink_lag = consumer_group_lag(bs, "flink-streampulse-v1", topics["raw_events"])
    anom_latency = _measure_anomaly_latency_ms(bs, topics["anomalies"])
    prom = query_prometheus_metrics(prom_url)

    # 7. Drain Kafka -> Apache Iceberg lakehouse (dedup + snapshot time-travel + schema evolution + DuckDB query)
    iceberg_res = sink_kafka_to_iceberg(cfg, run_tag="bench")

    # 8. Reconciliation check
    total_produced_clean = prod_batch1["sent_clean"] + prod_batch2["sent_clean"]
    total_produced_dlq = prod_batch1["sent_dlq"] + prod_batch2["sent_dlq"]
    kafka_raw_total = sum(offsets["raw_events"].values())
    kafka_dlq_total = sum(offsets["dlq_events"].values())
    ice_ev = iceberg_res["tables"]["events_clean"]["rows_committed"]
    ice_dlq = iceberg_res["tables"]["dlq_events"]["rows_committed"]

    results = {
        "capture_file": capture_path.name,
        "topic_status": topic_status,
        "flink_job": {
            "job_id": job_id,
            "name": job_info.get("name"),
            "sql_submit_excerpt": submit_out.strip().splitlines()[-3:] if submit_out.strip() else [],
            "checkpoints_before_restart": ckpts_before_restart,
            "checkpoints_after_restart": ckpts_after_restart,
        },
        "producer": {
            "batch_1": prod_batch1,
            "batch_2_burst": prod_batch2,
            "total_sent_clean": total_produced_clean,
            "total_sent_dlq": total_produced_dlq,
            "total_injected_late": prod_batch1["injected_late"] + prod_batch2["injected_late"],
        },
        "fault_recovery": {
            "action": "docker restart sp-flink-tm",
            "post_restart_state": recovery_state,
            "recovery_elapsed_s": recovery_s,
            "restored_checkpoints": ckpts_after_restart["restored"],
        },
        "kafka": {
            "topic_offsets_total": {k: sum(v.values()) for k, v in offsets.items()},
            "partition_distribution": offsets,
            "flink_consumer_group_lag": flink_lag,
        },
        "anomaly_detection_latency": anom_latency,
        "prometheus": prom,
        "iceberg": iceberg_res,
        "reconciliation": {
            "produced_clean": total_produced_clean,
            "kafka_raw_events": kafka_raw_total,
            "iceberg_events_clean": ice_ev,
            "produced_dlq": total_produced_dlq,
            "kafka_dlq_events": kafka_dlq_total,
            "iceberg_dlq_events": ice_dlq,
            "zero_event_loss_raw_to_kafka": kafka_raw_total >= total_produced_clean,
            "zero_event_loss_dlq_to_iceberg": ice_dlq >= total_produced_dlq,
        },
    }

    out_path = RESULTS_DIR / "benchmark_results.json"
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    return results
