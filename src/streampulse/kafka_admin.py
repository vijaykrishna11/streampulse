"""Kafka topic management and consumer-group lag inspection utilities."""

from __future__ import annotations

from typing import Any

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


def ensure_topics(
    bootstrap_servers: str,
    topic_names: list[str],
    num_partitions: int = 4,
    replication_factor: int = 1,
) -> dict[str, str]:
    """Create Kafka topics if they do not exist (idempotent)."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=10).topics.keys())
    to_create = [
        NewTopic(t, num_partitions=num_partitions, replication_factor=replication_factor)
        for t in topic_names
        if t not in existing
    ]
    status: dict[str, str] = {t: "exists" for t in topic_names if t in existing}
    if to_create:
        futures = admin.create_topics(to_create)
        for topic, fut in futures.items():
            try:
                fut.result(timeout=15)
                status[topic] = "created"
            except Exception as exc:
                msg = str(exc)
                if "TOPIC_ALREADY_EXISTS" in msg:
                    status[topic] = "exists"
                else:
                    raise
    return status


def topic_end_offsets(bootstrap_servers: str, topic: str) -> dict[int, int]:
    """Return high-watermark end offset per partition for a topic."""
    c = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "streampulse-offset-inspector",
            "enable.auto.commit": False,
        }
    )
    try:
        meta = c.list_topics(topic, timeout=10)
        if topic not in meta.topics:
            return {}
        out: dict[int, int] = {}
        for pid in sorted(meta.topics[topic].partitions.keys()):
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, pid), timeout=10)
            out[int(pid)] = int(hi - lo)
        return out
    finally:
        c.close()


def consumer_group_lag(bootstrap_servers: str, group_id: str, topic: str) -> dict[str, Any]:
    """Measure committed offset vs high watermark lag per partition for a consumer group."""
    c = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
        }
    )
    try:
        meta = c.list_topics(topic, timeout=10)
        if topic not in meta.topics:
            return {"topic": topic, "group_id": group_id, "total_lag": 0, "partitions": {}}
        tps = [TopicPartition(topic, pid) for pid in sorted(meta.topics[topic].partitions.keys())]
        committed = c.committed(tps, timeout=10)
        parts: dict[str, dict[str, int]] = {}
        total_lag = 0
        for tp in committed:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=10)
            cur = tp.offset if tp.offset >= 0 else lo
            lag = max(hi - cur, 0)
            total_lag += lag
            parts[str(tp.partition)] = {"low": int(lo), "high": int(hi), "committed": int(cur), "lag": int(lag)}
        return {"topic": topic, "group_id": group_id, "total_lag": int(total_lag), "partitions": parts}
    finally:
        c.close()
