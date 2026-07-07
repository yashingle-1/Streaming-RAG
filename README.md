# Streaming-RAG

**Real-time Retrieval-Augmented Generation over a live GitHub event stream.**

New documents become semantically searchable **within seconds** of arriving -- no batch re-indexing, ever. Events flow through a streaming dataflow that embeds and upserts them into a vector store continuously.

```
GitHub API (poller)
      │  JSON events
      ▼
Redpanda / Kafka ──── topic: github-events
      │
      ▼
Bytewax dataflow ──── parse → dedupe (stateful) → chunk → embed (batched) → upsert
      │
      ▼
Qdrant vector store ─ collection: documents (384-dim, cosine)
      ▲
      │  top-k semantic search
      │
FastAPI ──── /health /stats /ingest /search /query
      │
      ▼
LLM synthesis (Groq, optional) ── or extractive fallback (zero keys needed)
```

## Stack

| Layer | Tech |
|---|---|
| Event broker | Redpanda (Kafka-compatible) |
| Stream processing | Bytewax (Python-native dataflow) |
| Embeddings | sentence-transformers `all-MiniLM-L6-v2` (local, 384-dim) |
| Vector store | Qdrant (cosine, HNSW) |
| API | FastAPI + Uvicorn |
| LLM (optional) | Groq free tier (`llama-3.1-8b-instant`) |
| Orchestration | Docker Compose (5 services) |

**No API keys required.** A Groq key upgrades answers from extractive to LLM-synthesized; a GitHub token raises the poll rate limit. Both optional.

## Quick start

```bash
cp .env.example .env        # optionally add GROQ_API_KEY / GITHUB_TOKEN
docker-compose up --build -d
```

That starts: `redpanda`, `qdrant`, `pipeline` (Bytewax), `producer` (GitHub poller), `api` (port 8000).

The producer immediately begins polling GitHub's public events feed; the pipeline indexes them continuously. Watch it grow:

```bash
curl localhost:8000/stats
# {"collection":"documents","points_count":142,...}   ← rises every few seconds
```

### Offline demo (no live GitHub needed)

```bash
docker-compose exec api python scripts/seed.py         # via Kafka → full streaming path
# or, without the broker:
docker-compose exec api python scripts/seed.py --direct
```

### Query

```bash
# raw semantic search
curl -X POST localhost:8000/search -H "Content-Type: application/json" \
  -d '{"query": "vector database index performance", "top_k": 3}'

# full RAG (LLM answer if GROQ_API_KEY set, extractive otherwise)
curl -X POST localhost:8000/query -H "Content-Type: application/json" \
  -d '{"query": "what recent work happened on LLM fine-tuning?", "top_k": 5}'
```

### Freshness proof

```bash
# ingest a doc and find it immediately — no re-index step exists in this system
curl -X POST localhost:8000/ingest -H "Content-Type: application/json" \
  -d '{"text": "The zanzibar telescope maintenance schedule was updated."}'
curl -X POST localhost:8000/search -H "Content-Type: application/json" \
  -d '{"query": "zanzibar telescope", "top_k": 1}'
```

## API

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | Liveness + dependency status (`qdrant`, `kafka`) |
| GET | `/stats` | Collection point count, model, LLM mode |
| POST | `/ingest` | Manually inject one document (demo path, bypasses Kafka) |
| POST | `/search` | Raw top-k semantic hits, no LLM |
| POST | `/query` | Full RAG: retrieve + synthesize answer with cited sources |

Interactive docs: `http://localhost:8000/docs`

## Why streaming beats batch re-indexing

A batch RAG system re-embeds and rebuilds its index on a schedule — hourly, nightly. Between runs, the index is **stale**: a document created one minute after a batch run is invisible for the entire next interval, and each rebuild re-processes *everything*, paying compute for documents that never changed.

This system treats indexing as a **continuous incremental operation**:

- each event is chunked and embedded **once**, the moment it arrives;
- Qdrant upserts are idempotent (deterministic chunk → UUID mapping), so replays and duplicates are harmless;
- freshness lag = seconds (Kafka hop + embed batch window), independent of index size;
- cost scales with the *rate of new data*, not the *total corpus size*.

The trade-off: you run a persistent pipeline (Bytewax) and a broker (Redpanda) instead of a cron job. For any workload where query relevance depends on recency — news, code activity, support tickets, logs — that trade is worth it.

## Tests

```bash
pytest tests/ -v
```

Unit tests (chunking) run anywhere. Integration tests (embedding, retrieval, API round-trip) auto-skip when the model or Qdrant is unavailable and run fully inside the compose stack:

```bash
docker-compose exec api pytest tests/ -v
```

## Project layout

```
config/      pydantic settings (.env driven)
common/      shared models + Qdrant bootstrap
producer/    GitHub events → Kafka poller
pipeline/    Bytewax dataflow: parse → dedupe → chunk → embed → Qdrant sink
api/         FastAPI: retrieval, LLM synthesis (Groq / extractive fallback)
scripts/     collection init, offline seeder
tests/       pytest suite
```
