"""Request/response models for the FastAPI layer."""

from pydantic import BaseModel, Field


class IngestRequest(BaseModel):
    text: str = Field(min_length=1)
    source: str = "manual"
    url: str = ""


class IngestResponse(BaseModel):
    event_id: str
    chunks_indexed: int


class SearchRequest(BaseModel):
    query: str = Field(min_length=1)
    top_k: int | None = Field(default=None, ge=1, le=50)


class SearchHit(BaseModel):
    text: str
    score: float
    source: str = ""
    type: str = ""
    url: str = ""
    created_at: str = ""


class SearchResponse(BaseModel):
    query: str
    hits: list[SearchHit]


class QueryRequest(BaseModel):
    query: str = Field(min_length=1)
    top_k: int | None = Field(default=None, ge=1, le=50)


class QueryResponse(BaseModel):
    query: str
    answer: str
    mode: str  # "llm" (Groq) or "extractive" (no key / LLM unavailable)
    sources: list[SearchHit]


class HealthResponse(BaseModel):
    status: str
    qdrant: str
    kafka: str


class StatsResponse(BaseModel):
    collection: str
    points_count: int
    embed_model: str
    embed_dim: int
    llm_mode: str
