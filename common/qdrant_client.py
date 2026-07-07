"""Qdrant connection + collection bootstrap. Idempotent, safe to call repeatedly."""

import uuid

from qdrant_client import QdrantClient
from qdrant_client.models import Distance, VectorParams

from config.settings import settings

_client: QdrantClient | None = None


def get_client() -> QdrantClient:
    """Singleton Qdrant client."""
    global _client
    if _client is None:
        _client = QdrantClient(url=settings.qdrant_url, timeout=10)
    return _client


def ensure_collection(client: QdrantClient | None = None) -> None:
    """Create the collection if it does not exist. Idempotent."""
    client = client or get_client()
    existing = {c.name for c in client.get_collections().collections}
    if settings.qdrant_collection not in existing:
        client.create_collection(
            collection_name=settings.qdrant_collection,
            vectors_config=VectorParams(size=settings.embed_dim, distance=Distance.COSINE),
        )


def chunk_id_to_point_id(chunk_id: str) -> str:
    """Deterministic UUID for a chunk id — re-upserting the same chunk overwrites, never duplicates."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, chunk_id))
