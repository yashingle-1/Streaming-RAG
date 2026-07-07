"""Bytewax streaming dataflow: Kafka -> parse -> dedupe -> chunk -> embed -> Qdrant.

Run with:  python -m bytewax.run pipeline.dataflow:flow
"""

import json
from datetime import timedelta

import bytewax.operators as op
from bytewax.connectors.kafka import KafkaSource
from bytewax.dataflow import Dataflow

from common.models import Event
from config.settings import settings
from pipeline.chunk import chunk_event
from pipeline.embed import embed_texts
from pipeline.qdrant_sink import QdrantSink

EMBED_BATCH_SIZE = 32
EMBED_BATCH_TIMEOUT = timedelta(seconds=2)

flow = Dataflow("streaming_rag")

kafka_stream = op.input(
    "kafka_in",
    flow,
    KafkaSource(
        brokers=settings.redpanda_brokers.split(","),
        topics=[settings.kafka_topic],
    ),
)


def _parse(msg) -> Event | None:
    """Deserialize a Kafka message into an Event. Malformed messages are dropped."""
    try:
        data = json.loads(msg.value)
        return Event.from_dict(data)
    except (ValueError, KeyError, TypeError):
        return None


events = op.filter_map("parse", kafka_stream, _parse)

# Stateful dedupe: keyed by event id, remember if we've seen it before.
keyed_by_id = op.key_on("key_by_id", events, lambda e: e.id)


def _dedupe(seen: bool | None, event: Event):
    if seen:
        return seen, None  # duplicate — drop
    return True, event


deduped_kv = op.stateful_map("dedupe", keyed_by_id, _dedupe)
unique_events = op.filter_map("drop_dupes", deduped_kv, lambda kv: kv[1])

# Chunk each event's text into embedding-sized windows.
chunks = op.flat_map("chunk", unique_events, chunk_event)

# Batch chunks (all onto one key) so the embedding model runs on batches, not single texts.
batch_keyed = op.key_on("batch_key", chunks, lambda _c: "all")
batches = op.collect(
    "collect_batch", batch_keyed, timeout=EMBED_BATCH_TIMEOUT, max_size=EMBED_BATCH_SIZE
)


def _embed_batch(kv) -> list:
    _key, chunk_list = kv
    vectors = embed_texts([c.text for c in chunk_list])
    return list(zip(chunk_list, vectors))


embedded = op.flat_map("embed", batches, _embed_batch)

op.output("qdrant_out", embedded, QdrantSink())
