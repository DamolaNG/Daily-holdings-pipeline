"""Thin wrappers around confluent-kafka so workers stay readable.

We intentionally use string keys + JSON values rather than Avro: the
pipeline runs against in-house systems and the win from Avro
compactness isn't worth the schema-registry choreography at this
scale. Schemas are still enforced — in Python, on the worker — via
the pydantic models in `schemas.py`.
"""

from __future__ import annotations

import json
import os
from datetime import date
from decimal import Decimal
from typing import Callable, Iterable

from confluent_kafka import Consumer, Producer
from pydantic import BaseModel


def _bootstrap() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def _json_default(o):
    if isinstance(o, Decimal):
        return str(o)
    if isinstance(o, date):
        return o.isoformat()
    raise TypeError(f"unserialisable: {type(o)}")


def topic_for(template: str, business_date: date) -> str:
    return template.format(business_date=business_date.strftime("%Y%m%d"))


def make_producer(client_id: str) -> Producer:
    return Producer({
        "bootstrap.servers": _bootstrap(),
        "client.id": client_id,
        "enable.idempotence": True,        # exactly-once-per-partition on retries
        "acks": "all",
        "compression.type": "zstd",
        "linger.ms": 25,                   # small wait → better batching at 2 M rows
        "batch.num.messages": 5_000,
    })


def make_consumer(group_id: str, topics: Iterable[str]) -> Consumer:
    c = Consumer({
        "bootstrap.servers": _bootstrap(),
        "group.id": group_id,
        "enable.auto.commit": False,       # we commit only after the downstream write
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 600_000,
    })
    c.subscribe(list(topics))
    return c


def publish(producer: Producer, topic: str, key: str, value: BaseModel) -> None:
    producer.produce(
        topic=topic,
        key=key.encode("utf-8"),
        value=json.dumps(value.model_dump(), default=_json_default).encode("utf-8"),
    )


def drain_batch(
    consumer: Consumer,
    *,
    batch_size: int,
    timeout_s: float,
    handler: Callable[[bytes, bytes], None],
) -> int:
    """Pull up to batch_size messages, handler each, return count consumed.

    Caller is responsible for committing offsets after a successful
    downstream write — that's what gives us at-least-once with idempotent
    downstream MERGE."""
    n = 0
    while n < batch_size:
        msg = consumer.poll(timeout=timeout_s)
        if msg is None:
            break
        if msg.error():
            raise RuntimeError(f"kafka error: {msg.error()}")
        handler(msg.key(), msg.value())
        n += 1
    return n
