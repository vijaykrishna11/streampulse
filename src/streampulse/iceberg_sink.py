"""Apache Iceberg lakehouse sink using PyIceberg + Iceberg REST catalog + S3-compatible RustFS.

Demonstrates real open table format mechanics:
- Explicit schemas & partitioned Iceberg tables (`events_clean`, `wiki_window_metrics`, `anomalies`, `dlq_events`)
- Idempotent sink with event-level deduplication before snapshot commit
- Snapshot history / time-travel read verification
- Non-breaking schema evolution (adding a derived column without rewriting old Parquet files)
- DuckDB `iceberg_scan` analytical queries directly over Iceberg metadata
"""

from __future__ import annotations

import json
import time
from typing import Any

import botocore.session
import duckdb
import pyarrow as pa
from confluent_kafka import Consumer, KafkaError, TopicPartition
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
)


def ensure_s3_bucket(endpoint_url: str, access_key: str, secret_key: str, bucket: str) -> str:
    """Create the S3 warehouse bucket idempotently via S3 API (no mc binary required)."""
    session = botocore.session.get_session()
    client = session.create_client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=botocore.config.Config(s3={"addressing_style": "path"}),
    )
    existing = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
    if bucket in existing:
        return "exists"
    client.create_bucket(Bucket=bucket)
    return "created"


def get_iceberg_catalog(ice_cfg: dict[str, Any]):
    """Load the local Iceberg REST catalog backed by RustFS S3-compatible storage."""
    return load_catalog(
        "streampulse_rest",
        **{
            "type": "rest",
            "uri": ice_cfg["catalog_uri"],
            "warehouse": ice_cfg["warehouse"],
            "s3.endpoint": ice_cfg["s3_endpoint"],
            "s3.access-key-id": ice_cfg["s3_access_key"],
            "s3.secret-access-key": ice_cfg["s3_secret_key"],
            "s3.region": "us-east-1",
            "s3.path-style-access": "true",
        },
    )


EVENTS_SCHEMA = Schema(
    NestedField(1, "event_id", StringType(), required=True),
    NestedField(2, "wiki", StringType(), required=True),
    NestedField(3, "event_type", StringType(), required=True),
    NestedField(4, "namespace", IntegerType(), required=True),
    NestedField(5, "title", StringType(), required=True),
    NestedField(6, "editor", StringType(), required=True),
    NestedField(7, "is_bot", BooleanType(), required=True),
    NestedField(8, "is_minor", BooleanType(), required=True),
    NestedField(9, "len_old", IntegerType(), required=True),
    NestedField(10, "len_new", IntegerType(), required=True),
    NestedField(11, "delta_bytes", IntegerType(), required=True),
    NestedField(12, "is_large_deletion", BooleanType(), required=True),
    NestedField(13, "event_ts_ms", LongType(), required=True),
    NestedField(14, "ingest_ts_ms", LongType(), required=True),
)

WINDOWS_SCHEMA = Schema(
    NestedField(1, "window_start", StringType(), required=True),
    NestedField(2, "window_end", StringType(), required=True),
    NestedField(3, "wiki", StringType(), required=True),
    NestedField(4, "edit_count", LongType(), required=True),
    NestedField(5, "human_edits", LongType(), required=True),
    NestedField(6, "bot_edits", LongType(), required=True),
    NestedField(7, "net_bytes", LongType(), required=True),
    NestedField(8, "total_abs_bytes", LongType(), required=True),
    NestedField(9, "large_deletions", LongType(), required=True),
    NestedField(10, "unique_editors", LongType(), required=True),
    NestedField(11, "avg_ingest_lag_ms", DoubleType(), required=False),
    NestedField(12, "emitted_ts_ms", LongType(), required=True),
)

ANOMALIES_SCHEMA = Schema(
    NestedField(1, "anomaly_type", StringType(), required=True),
    NestedField(2, "event_id", StringType(), required=True),
    NestedField(3, "wiki", StringType(), required=True),
    NestedField(4, "title", StringType(), required=True),
    NestedField(5, "editor", StringType(), required=True),
    NestedField(6, "delta_bytes", IntegerType(), required=True),
    NestedField(7, "event_count", LongType(), required=True),
    NestedField(8, "event_ts_ms", LongType(), required=True),
    NestedField(9, "detected_ts_ms", LongType(), required=True),
)

DLQ_SCHEMA = Schema(
    NestedField(1, "dlq_reason", StringType(), required=True),
    NestedField(2, "ingest_ts_ms", LongType(), required=True),
    NestedField(3, "raw_snippet", StringType(), required=True),
    NestedField(4, "source", StringType(), required=True),
)


def _arrow_schema(table) -> pa.Schema:
    return table.schema().as_arrow()


def ensure_tables(catalog: Any, namespace: str) -> dict[str, Any]:
    """Create namespace and Iceberg tables idempotently."""
    try:
        catalog.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass

    specs = {
        "events_clean": (
            EVENTS_SCHEMA,
            PartitionSpec(
                PartitionField(source_id=3, field_id=1000, transform=IdentityTransform(), name="event_type")
            ),
        ),
        "wiki_window_metrics": (WINDOWS_SCHEMA, PartitionSpec()),
        "anomalies": (ANOMALIES_SCHEMA, PartitionSpec()),
        "dlq_events": (DLQ_SCHEMA, PartitionSpec()),
    }
    tables: dict[str, Any] = {}
    for name, (schema, spec) in specs.items():
        ident = f"{namespace}.{name}"
        try:
            tables[name] = catalog.create_table(ident, schema=schema, partition_spec=spec)
        except TableAlreadyExistsError:
            tables[name] = catalog.load_table(ident)
    return tables


def consume_topic_all(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    idle_timeout_s: float = 4.0,
    max_wait_s: float = 30.0,
) -> list[dict[str, Any]]:
    """Drain all currently available messages from a Kafka topic from earliest offset."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    rows: list[dict[str, Any]] = []
    try:
        meta = consumer.list_topics(topic, timeout=10)
        if topic not in meta.topics:
            return rows
        tps = [TopicPartition(topic, pid, 0) for pid in sorted(meta.topics[topic].partitions.keys())]
        consumer.assign(tps)
        t_start = time.monotonic()
        last_msg = time.monotonic()
        while time.monotonic() - t_start < max_wait_s:
            msg = consumer.poll(0.5)
            if msg is None:
                if time.monotonic() - last_msg >= idle_timeout_s:
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka error on {topic}: {msg.error()}")
            last_msg = time.monotonic()
            try:
                rows.append(json.loads(msg.value().decode("utf-8")))
            except Exception:
                continue
        consumer.commit(asynchronous=False)
        return rows
    finally:
        consumer.close()


def _dedup_by_key(rows: list[dict[str, Any]], key_fields: tuple[str, ...]) -> tuple[list[dict[str, Any]], int]:
    seen: set[tuple[Any, ...]] = set()
    kept: list[dict[str, Any]] = []
    dups = 0
    for r in rows:
        k = tuple(r.get(f) for f in key_fields)
        if k in seen:
            dups += 1
            continue
        seen.add(k)
        kept.append(r)
    return kept, dups


def _coerce_and_append(table: Any, rows: list[dict[str, Any]], field_names: list[str]) -> int:
    if not rows:
        return 0
    cols = {f: [r.get(f) for r in rows] for f in field_names}
    pa_tbl = pa.table(cols, schema=_arrow_schema(table))
    table.append(pa_tbl)
    return len(rows)


def sink_kafka_to_iceberg(cfg: dict[str, Any], run_tag: str = "v1") -> dict[str, Any]:
    """Drain all 4 Kafka topics into partitioned Apache Iceberg tables and verify snapshots/evolution."""
    ice_cfg = cfg["iceberg"]
    k_cfg = cfg["kafka"]
    bs = k_cfg["bootstrap_servers"]
    ns = ice_cfg["namespace"]

    bucket_status = ensure_s3_bucket(
        ice_cfg["s3_endpoint"],
        ice_cfg["s3_access_key"],
        ice_cfg["s3_secret_key"],
        "warehouse",
    )
    catalog = get_iceberg_catalog(ice_cfg)
    tables = ensure_tables(catalog, ns)

    summary: dict[str, Any] = {"bucket_status": bucket_status, "tables": {}}

    # 1. events_clean (dedup by event_id for idempotent sink writes)
    raw_rows = consume_topic_all(bs, k_cfg["topics"]["raw_events"], f"sp-sink-events-{run_tag}")
    clean_dedup, event_dups = _dedup_by_key(raw_rows, ("event_id",))
    # Write in two batches to generate real multi-snapshot history for time-travel check!
    mid = max(1, len(clean_dedup) // 2)
    ev_fields = [f.name for f in EVENTS_SCHEMA.fields]
    _coerce_and_append(tables["events_clean"], clean_dedup[:mid], ev_fields)
    snap_after_batch1 = tables["events_clean"].current_snapshot().snapshot_id
    count_batch1 = len(tables["events_clean"].scan(snapshot_id=snap_after_batch1).to_arrow())
    _coerce_and_append(tables["events_clean"], clean_dedup[mid:], ev_fields)
    tables["events_clean"].refresh()
    snap_after_batch2 = tables["events_clean"].current_snapshot().snapshot_id
    count_batch2 = len(tables["events_clean"].scan(snapshot_id=snap_after_batch2).to_arrow())

    # Demonstrate non-breaking Iceberg schema evolution (add optional nullable column)
    schema_before = [f.name for f in tables["events_clean"].schema().fields]
    if "edit_severity" not in schema_before:
        with tables["events_clean"].update_schema() as upd:
            upd.add_column("edit_severity", StringType(), doc="Optional derived severity tag added via schema evolution")
        tables["events_clean"].refresh()
    schema_after = [f.name for f in tables["events_clean"].schema().fields]

    summary["tables"]["events_clean"] = {
        "consumed_from_kafka": len(raw_rows),
        "duplicates_dropped": event_dups,
        "rows_committed": len(clean_dedup),
        "snapshot_count": len(list(tables["events_clean"].snapshots())),
        "time_travel_check": {
            "snapshot_1_id": str(snap_after_batch1),
            "snapshot_1_rows": int(count_batch1),
            "snapshot_2_id": str(snap_after_batch2),
            "snapshot_2_rows": int(count_batch2),
        },
        "schema_evolution": {
            "cols_before": len(schema_before),
            "cols_after": len(schema_after),
            "added_column": "edit_severity" if "edit_severity" not in schema_before else None,
            "old_rows_still_readable": int(len(tables["events_clean"].scan().to_arrow())) == len(clean_dedup),
        },
    }

    # 2. wiki_window_metrics (emitted by Flink 1.20 SQL tumbling windows)
    win_rows = consume_topic_all(bs, k_cfg["topics"]["window_metrics"], f"sp-sink-windows-{run_tag}")
    win_dedup, win_dups = _dedup_by_key(win_rows, ("window_start", "window_end", "wiki"))
    win_fields = [f.name for f in WINDOWS_SCHEMA.fields]
    _coerce_and_append(tables["wiki_window_metrics"], win_dedup, win_fields)
    summary["tables"]["wiki_window_metrics"] = {
        "consumed_from_kafka": len(win_rows),
        "duplicates_dropped": win_dups,
        "rows_committed": len(win_dedup),
        "snapshot_count": len(list(tables["wiki_window_metrics"].snapshots())),
    }

    # 3. anomalies (emitted by Flink 1.20 SQL)
    anom_rows = consume_topic_all(bs, k_cfg["topics"]["anomalies"], f"sp-sink-anomalies-{run_tag}")
    anom_dedup, anom_dups = _dedup_by_key(anom_rows, ("anomaly_type", "event_id"))
    anom_fields = [f.name for f in ANOMALIES_SCHEMA.fields]
    _coerce_and_append(tables["anomalies"], anom_dedup, anom_fields)
    summary["tables"]["anomalies"] = {
        "consumed_from_kafka": len(anom_rows),
        "duplicates_dropped": anom_dups,
        "rows_committed": len(anom_dedup),
        "snapshot_count": len(list(tables["anomalies"].snapshots())),
    }

    # 4. dlq_events
    dlq_rows = consume_topic_all(bs, k_cfg["topics"]["dlq_events"], f"sp-sink-dlq-{run_tag}")
    dlq_fields = [f.name for f in DLQ_SCHEMA.fields]
    _coerce_and_append(tables["dlq_events"], dlq_rows, dlq_fields)
    summary["tables"]["dlq_events"] = {
        "consumed_from_kafka": len(dlq_rows),
        "rows_committed": len(dlq_rows),
        "snapshot_count": len(list(tables["dlq_events"].snapshots())),
    }

    # 5. Query real Apache Iceberg metadata & Parquet files via DuckDB!
    ev_meta_loc = tables["events_clean"].metadata_location
    con = duckdb.connect()
    try:
        con.execute("INSTALL iceberg; LOAD iceberg;")
        con.execute(
            f"""
            CREATE SECRET rustfs_s3 (
                TYPE S3,
                KEY_ID '{ice_cfg["s3_access_key"]}',
                SECRET '{ice_cfg["s3_secret_key"]}',
                ENDPOINT 'localhost:9000',
                USE_SSL false,
                URL_STYLE 'path',
                REGION 'us-east-1'
            );
            """
        )
        ev_cnt = int(con.execute(f"SELECT COUNT(*) FROM iceberg_scan('{ev_meta_loc}')").fetchone()[0])
        top_wikis = con.execute(
            f"""
            SELECT wiki, COUNT(*) AS edits,
                   SUM(CASE WHEN is_bot THEN 1 ELSE 0 END) AS bot_edits,
                   SUM(CASE WHEN is_large_deletion THEN 1 ELSE 0 END) AS large_dels,
                   ROUND(AVG(ingest_ts_ms - event_ts_ms), 1) AS avg_lag_ms
            FROM iceberg_scan('{ev_meta_loc}')
            GROUP BY wiki ORDER BY edits DESC LIMIT 10
            """
        ).fetchdf()
        summary["duckdb_iceberg_query"] = {
            "events_clean_count": ev_cnt,
            "metadata_location": ev_meta_loc,
            "top_wikis": json.loads(top_wikis.to_json(orient="records")),
        }
    except Exception as exc:
        summary["duckdb_iceberg_query"] = {"error": str(exc)}
    finally:
        con.close()

    return summary
