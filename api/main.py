"""FastAPI service: health, stats, manual ingest, semantic search, full RAG query.

Run with:  uvicorn api.main:app --host 0.0.0.0 --port 8000
"""

import logging
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from qdrant_client.models import PointStruct

from api import llm, retriever
from api.schemas import (
    HealthResponse,
    IngestRequest,
    IngestResponse,
    QueryRequest,
    QueryResponse,
    SearchHit,
    SearchRequest,
    SearchResponse,
    StatsResponse,
)
from common.models import Event
from common.qdrant_client import chunk_id_to_point_id, ensure_collection, get_client
from config.settings import settings
from pipeline.chunk import chunk_event
from pipeline.embed import embed_texts

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Bootstrap the collection on startup; don't crash the API if Qdrant is still starting.
    try:
        ensure_collection()
        log.info("Qdrant collection %r ready", settings.qdrant_collection)
    except Exception as exc:
        log.warning("Qdrant not reachable on startup (%s) — will retry per-request", exc)
    yield


app = FastAPI(
    title="Streaming-RAG",
    description="Real-time RAG over a live GitHub event stream (Redpanda -> Bytewax -> Qdrant).",
    version="1.0.0",
    lifespan=lifespan,
)

# No wildcard: /ingest is an unauthenticated-by-default write endpoint, so CORS is
# restricted to explicitly configured origins (CORS_ORIGINS env var, comma-separated).
app.add_middleware(
    CORSMiddleware,
    allow_origins=[o.strip() for o in settings.cors_origins.split(",") if o.strip()],
    allow_methods=["GET", "POST"],
    allow_headers=["Content-Type", "X-API-Key"],
)


_INDEX_HTML = Path(__file__).resolve().parent.parent / "static" / "index.html"


@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(_INDEX_HTML, media_type="text/html")


def _check_qdrant() -> str:
    try:
        get_client().get_collections()
        return "up"
    except Exception:
        return "down"


def _check_kafka() -> str:
    try:
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": settings.redpanda_brokers})
        cluster = admin.list_topics(timeout=3)
        return "up" if cluster.brokers else "down"
    except Exception:
        return "down"


@app.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    qdrant = _check_qdrant()
    kafka = _check_kafka()
    status = "ok" if qdrant == "up" else "degraded"
    return HealthResponse(status=status, qdrant=qdrant, kafka=kafka)


@app.get("/stats", response_model=StatsResponse)
def stats() -> StatsResponse:
    try:
        info = get_client().get_collection(settings.qdrant_collection)
        points = info.points_count or 0
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Qdrant unavailable: {exc}") from exc
    return StatsResponse(
        collection=settings.qdrant_collection,
        points_count=points,
        embed_model=settings.embed_model,
        embed_dim=settings.embed_dim,
        llm_mode="llm" if llm.llm_available() else "extractive",
    )


@app.post("/ingest", response_model=IngestResponse)
def ingest(req: IngestRequest, x_api_key: str = Header(default="")) -> IngestResponse:
    """Manually inject one document (bypasses Kafka — demo/testing path).

    If INGEST_API_KEY is configured, callers must send it in the X-API-Key header.
    Set it whenever the API is exposed beyond localhost — this endpoint writes to
    the vector store, and unauthenticated writes allow index poisoning.
    """
    if settings.ingest_api_key and x_api_key != settings.ingest_api_key:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key header.")
    event = Event(
        id=f"manual-{uuid.uuid4().hex[:12]}",
        source=req.source,
        type="manual",
        text=req.text,
        url=req.url,
        created_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    )
    chunks = chunk_event(event)
    if not chunks:
        raise HTTPException(status_code=400, detail="Text produced no indexable chunks.")

    try:
        ensure_collection()
        vectors = embed_texts([c.text for c in chunks])
        points = []
        for chunk, vector in zip(chunks, vectors):
            payload = dict(chunk.metadata)
            payload["text"] = chunk.text
            payload["chunk_id"] = chunk.id
            payload["event_id"] = chunk.event_id
            points.append(
                PointStruct(id=chunk_id_to_point_id(chunk.id), vector=vector, payload=payload)
            )
        get_client().upsert(
            collection_name=settings.qdrant_collection, points=points, wait=True
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Indexing failed: {exc}") from exc

    return IngestResponse(event_id=event.id, chunks_indexed=len(chunks))


@app.post("/search", response_model=SearchResponse)
def search(req: SearchRequest) -> SearchResponse:
    """Raw semantic search — no LLM."""
    try:
        hits = retriever.search(req.query, req.top_k)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Search failed: {exc}") from exc
    return SearchResponse(query=req.query, hits=[SearchHit(**h) for h in hits])


@app.post("/query", response_model=QueryResponse)
def query(req: QueryRequest) -> QueryResponse:
    """Full RAG: retrieve top-k context, synthesize an answer (Groq LLM or extractive fallback)."""
    try:
        hits = retriever.search(req.query, req.top_k)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Retrieval failed: {exc}") from exc
    answer, mode = llm.synthesize(req.query, hits)
    return QueryResponse(
        query=req.query,
        answer=answer,
        mode=mode,
        sources=[SearchHit(**h) for h in hits],
    )
