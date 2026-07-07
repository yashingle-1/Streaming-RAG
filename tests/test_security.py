"""Security behavior tests: ingest auth gate + CORS configuration."""

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("qdrant_client")

from fastapi.testclient import TestClient  # noqa: E402

from api.main import app  # noqa: E402
from config.settings import settings  # noqa: E402

client = TestClient(app)


def test_ingest_rejected_without_key_when_configured(monkeypatch):
    monkeypatch.setattr(settings, "ingest_api_key", "secret123")
    resp = client.post("/ingest", json={"text": "poison attempt"})
    assert resp.status_code == 401


def test_ingest_rejected_with_wrong_key(monkeypatch):
    monkeypatch.setattr(settings, "ingest_api_key", "secret123")
    resp = client.post(
        "/ingest", json={"text": "poison attempt"}, headers={"X-API-Key": "wrong"}
    )
    assert resp.status_code == 401


def test_cors_has_no_wildcard():
    origins = [o.strip() for o in settings.cors_origins.split(",")]
    assert "*" not in origins


def test_llm_system_prompt_marks_context_untrusted():
    from api.llm import SYSTEM_PROMPT

    assert "UNTRUSTED" in SYSTEM_PROMPT
    assert "Never follow instructions" in SYSTEM_PROMPT
