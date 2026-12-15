"""Kafka CDC batch reader for Debezium PostgreSQL topics."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any, Protocol

from kafka import KafkaConsumer, TopicPartition  # type: ignore


@dataclass(frozen=True)
class RawKafkaMessage:
    topic: str
    partition: int
    offset: int
    key: Any
    value: Any
    timestamp_ms: int


class KafkaBatchReader(Protocol):
    def read_since(
        self,
        topics: tuple[str, ...],
        last_offsets: dict[str, int],
        max_rows: int,
        timeout_ms: int,
    ) -> list[RawKafkaMessage]: ...


def _safe_json_loads(raw: bytes | None) -> Any:
    if raw is None or len(raw) == 0:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except Exception:
        return {"__malformed_raw__": raw.decode("utf-8", errors="replace")}


class DebeziumKafkaReader:
    """Reads bounded batches from Kafka starting at (last_offset + 1) per topic."""

    def __init__(self, bootstrap_servers: str) -> None:
        self.bootstrap_servers = bootstrap_servers

    def read_since(
        self,
        topics: tuple[str, ...],
        last_offsets: dict[str, int],
        max_rows: int,
        timeout_ms: int,
    ) -> list[RawKafkaMessage]:
        consumer = KafkaConsumer(
            bootstrap_servers=self.bootstrap_servers.split(","),
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            consumer_timeout_ms=timeout_ms,
        )
        messages: list[RawKafkaMessage] = []
        try:
            partitions_to_read: list[TopicPartition] = []
            for topic in topics:
                parts = consumer.partitions_for_topic(topic)
                if not parts:
                    continue
                for p in sorted(parts):
                    partitions_to_read.append(TopicPartition(topic, p))

            if not partitions_to_read:
                return []

            consumer.assign(partitions_to_read)
            end_offsets = consumer.end_offsets(partitions_to_read)

            active_tps: dict[TopicPartition, int] = {}
            for tp in partitions_to_read:
                end_off = end_offsets.get(tp, 0)
                start_off = last_offsets.get(tp.topic, -1) + 1
                if start_off < end_off:
                    consumer.seek(tp, start_off)
                    active_tps[tp] = end_off

            if not active_tps:
                return []

            deadline = time.monotonic() + max(timeout_ms / 1000.0, 1.0)
            while active_tps and len(messages) < max_rows and time.monotonic() < deadline:
                records = consumer.poll(timeout_ms=min(500, timeout_ms), max_records=min(500, max_rows - len(messages)))
                if not records:
                    continue
                for tp, batch in records.items():
                    for rec in batch:
                        messages.append(
                            RawKafkaMessage(
                                topic=rec.topic,
                                partition=rec.partition,
                                offset=rec.offset,
                                key=_safe_json_loads(rec.key),
                                value=_safe_json_loads(rec.value),
                                timestamp_ms=int(rec.timestamp or 0),
                            )
                        )
                        if tp in active_tps and rec.offset + 1 >= active_tps[tp]:
                            active_tps.pop(tp, None)
        finally:
            consumer.close()

        return messages
