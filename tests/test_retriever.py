"""Retriever integration tests. Skipped automatically when Qdrant or the embedding
model is unavailable — they run against the docker-compose stack."""

import pytest

pytest.importorskip("sentence_transformers")
pytest.importorskip("qdrant_client")


def _qdrant_up() -> bool:
    try:
        from common.qdrant_client import get_client

        get_client().get_collections()
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _qdrant_up(), reason="Qdrant not reachable")


@pytest.fixture(scope="module", autouse=True)
def indexed_docs():
    """Index two known docs, yield, leave them (idempotent ids — safe to re-run)."""
    from qdrant_client.models import PointStruct

    from common.models import Event
    from common.qdrant_client import chunk_id_to_point_id, ensure_collection, get_client
    from config.settings import settings
    from pipeline.chunk import chunk_event
    from pipeline.embed import embed_texts

    ensure_collection()
    events = [
        Event(
            id="test-ret-1",
            source="test",
            type="manual",
            text="python asyncio event loop scheduling coroutines and tasks",
            url="https://example.com/1",
            created_at="2026-07-07T00:00:00Z",
        ),
        Event(
            id="test-ret-2",
            source="test",
            type="manual",
            text="gardening tips for growing tomatoes in summer heat",
            url="https://example.com/2",
            created_at="2026-07-07T00:00:00Z",
        ),
    ]
    chunks = [c for e in events for c in chunk_event(e)]
    vectors = embed_texts([c.text for c in chunks])
    points = [
        PointStruct(
            id=chunk_id_to_point_id(c.id),
            vector=v,
            payload={**c.metadata, "text": c.text, "chunk_id": c.id, "event_id": c.event_id},
        )
        for c, v in zip(chunks, vectors)
    ]
    get_client().upsert(collection_name=settings.qdrant_collection, points=points, wait=True)
    yield


def test_search_returns_hits():
    from api.retriever import search

    hits = search("async python coroutines", top_k=5)
    assert hits
    assert all("text" in h and "score" in h for h in hits)


def test_search_semantic_ranking():
    from api.retriever import search

    hits = search("asynchronous programming in python", top_k=5)
    top_texts = " ".join(h["text"] for h in hits[:2])
    assert "asyncio" in top_texts or "coroutines" in top_texts


def test_search_respects_top_k():
    from api.retriever import search

    assert len(search("anything", top_k=1)) <= 1
