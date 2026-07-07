"""Seed sample events for demoing without the live GitHub API.

Default: produce events to Kafka so they flow through the real streaming pipeline
         (Redpanda -> Bytewax -> Qdrant). Proves end-to-end freshness.
--direct: bypass Kafka, embed + upsert straight into Qdrant (works even when the
          broker/pipeline aren't running).

Usage:
    python scripts/seed.py            # via Kafka (full streaming path)
    python scripts/seed.py --direct   # straight into Qdrant
"""

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.models import Event  # noqa: E402
from config.settings import settings  # noqa: E402

SAMPLE_EVENTS = [
    Event(
        id="seed-001",
        source="github",
        type="PushEvent",
        text=(
            "pytorch vision Add support for mixed precision training in the detection "
            "reference scripts. Enables torch.cuda.amp autocast and GradScaler for faster "
            "training of Faster R-CNN and RetinaNet models on modern GPUs."
        ),
        url="https://github.com/pytorch/vision",
        created_at="2026-07-07T09:00:00Z",
    ),
    Event(
        id="seed-002",
        source="github",
        type="PullRequestEvent",
        text=(
            "fastapi Add example for streaming responses with Server-Sent Events. "
            "Demonstrates async generators with StreamingResponse for real-time "
            "token-by-token LLM output in web applications."
        ),
        url="https://github.com/tiangolo/fastapi",
        created_at="2026-07-07T09:01:00Z",
    ),
    Event(
        id="seed-003",
        source="github",
        type="IssuesEvent",
        text=(
            "rust-lang rust Tracking issue for async closures stabilization. "
            "Async closures allow capturing environment variables in asynchronous "
            "contexts, enabling more ergonomic async iterator adapters."
        ),
        url="https://github.com/rust-lang/rust",
        created_at="2026-07-07T09:02:00Z",
    ),
    Event(
        id="seed-004",
        source="github",
        type="PushEvent",
        text=(
            "qdrant qdrant Improve HNSW index build performance with parallel graph "
            "construction. Vector search indexing is now 2x faster on multi-core machines "
            "for large collections with millions of embeddings."
        ),
        url="https://github.com/qdrant/qdrant",
        created_at="2026-07-07T09:03:00Z",
    ),
    Event(
        id="seed-005",
        source="github",
        type="PullRequestEvent",
        text=(
            "huggingface transformers Fix gradient checkpointing memory leak in Llama "
            "attention layers. Reduces peak GPU memory usage during fine-tuning of large "
            "language models with LoRA adapters."
        ),
        url="https://github.com/huggingface/transformers",
        created_at="2026-07-07T09:04:00Z",
    ),
    Event(
        id="seed-006",
        source="github",
        type="IssuesEvent",
        text=(
            "facebook react Bug report: useEffect cleanup function not called on "
            "component unmount when using concurrent rendering with Suspense boundaries "
            "in React 19 strict mode."
        ),
        url="https://github.com/facebook/react",
        created_at="2026-07-07T09:05:00Z",
    ),
    Event(
        id="seed-007",
        source="github",
        type="ReleaseEvent",
        text=(
            "bytewax bytewax Release v0.21 with improved Kafka connector, recoverable "
            "stateful operators, and windowing API redesign for stream processing in Python."
        ),
        url="https://github.com/bytewax/bytewax",
        created_at="2026-07-07T09:06:00Z",
    ),
    Event(
        id="seed-008",
        source="github",
        type="PushEvent",
        text=(
            "kubernetes kubernetes Add e2e tests for pod autoscaling based on custom "
            "metrics. Horizontal Pod Autoscaler now validated against Prometheus adapter "
            "metrics in CI clusters."
        ),
        url="https://github.com/kubernetes/kubernetes",
        created_at="2026-07-07T09:07:00Z",
    ),
]


def seed_via_kafka() -> None:
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": settings.redpanda_brokers})
    for event in SAMPLE_EVENTS:
        producer.produce(
            settings.kafka_topic,
            key=event.id.encode(),
            value=json.dumps(event.to_dict()).encode(),
        )
    remaining = producer.flush(10)
    if remaining:
        print(f"WARNING: {remaining} messages not delivered — is Redpanda up?")
        sys.exit(1)
    print(f"produced {len(SAMPLE_EVENTS)} sample events to topic {settings.kafka_topic!r}")
    print("the Bytewax pipeline will index them within seconds — check GET /stats")


def seed_direct() -> None:
    from qdrant_client.models import PointStruct

    from common.qdrant_client import chunk_id_to_point_id, ensure_collection, get_client
    from pipeline.chunk import chunk_event
    from pipeline.embed import embed_texts

    ensure_collection()
    all_chunks = [c for e in SAMPLE_EVENTS for c in chunk_event(e)]
    vectors = embed_texts([c.text for c in all_chunks])
    points = []
    for chunk, vector in zip(all_chunks, vectors):
        payload = dict(chunk.metadata)
        payload["text"] = chunk.text
        payload["chunk_id"] = chunk.id
        payload["event_id"] = chunk.event_id
        points.append(PointStruct(id=chunk_id_to_point_id(chunk.id), vector=vector, payload=payload))
    get_client().upsert(collection_name=settings.qdrant_collection, points=points, wait=True)
    print(f"indexed {len(points)} chunks from {len(SAMPLE_EVENTS)} sample events directly into Qdrant")


if __name__ == "__main__":
    start = time.time()
    if "--direct" in sys.argv:
        seed_direct()
    else:
        seed_via_kafka()
    print(f"done in {time.time() - start:.1f}s")
