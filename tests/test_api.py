"""API tests via FastAPI TestClient. /health works with services down; the
ingest->search round-trip is skipped unless Qdrant + the embed model are available."""

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("qdrant_client")

from fastapi.testclient import TestClient  # noqa: E402

from api.main import app  # noqa: E402

client = TestClient(app)


def _stack_available() -> bool:
    try:
        import sentence_transformers  # noqa: F401

        from common.qdrant_client import get_client

        get_client().get_collections()
        return True
    except Exception:
        return False


def test_health_always_responds():
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert set(body) == {"status", "qdrant", "kafka"}
    assert body["qdrant"] in ("up", "down")


def test_search_validation_rejects_empty_query():
    resp = client.post("/search", json={"query": ""})
    assert resp.status_code == 422


def test_ingest_validation_rejects_empty_text():
    resp = client.post("/ingest", json={"text": ""})
    assert resp.status_code == 422


@pytest.mark.skipif(not _stack_available(), reason="Qdrant/embed model not available")
def test_ingest_then_search_round_trip():
    """Freshness proof: ingest a doc, immediately find it — no re-index step."""
    marker = "zanzibar telescope maintenance schedule"
    resp = client.post("/ingest", json={"text": f"The {marker} was updated for the dry season."})
    assert resp.status_code == 200
    assert resp.json()["chunks_indexed"] >= 1

    resp = client.post("/search", json={"query": marker, "top_k": 3})
    assert resp.status_code == 200
    hits = resp.json()["hits"]
    assert hits
    assert any("zanzibar" in h["text"].lower() for h in hits)


@pytest.mark.skipif(not _stack_available(), reason="Qdrant/embed model not available")
def test_query_returns_answer_and_sources():
    resp = client.post("/query", json={"query": "telescope maintenance", "top_k": 3})
    assert resp.status_code == 200
    body = resp.json()
    assert body["mode"] in ("llm", "extractive")
    assert isinstance(body["answer"], str) and body["answer"]
    assert isinstance(body["sources"], list)


@pytest.mark.skipif(not _stack_available(), reason="Qdrant/embed model not available")
def test_stats_reports_points():
    resp = client.get("/stats")
    assert resp.status_code == 200
    body = resp.json()
    assert body["points_count"] >= 1
    assert body["embed_dim"] == 384
