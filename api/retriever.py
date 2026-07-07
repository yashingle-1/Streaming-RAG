"""Semantic search over the Qdrant collection."""

from common.qdrant_client import get_client
from config.settings import settings
from pipeline.embed import embed_texts


def search(query: str, top_k: int | None = None) -> list[dict]:
    """Embed the query and return top-k hits with payload + score."""
    top_k = top_k or settings.top_k
    vector = embed_texts([query])[0]
    result = get_client().query_points(
        collection_name=settings.qdrant_collection,
        query=vector,
        limit=top_k,
        with_payload=True,
    )
    hits = []
    for point in result.points:
        payload = point.payload or {}
        hits.append(
            {
                "text": payload.get("text", ""),
                "score": float(point.score),
                "source": payload.get("source", ""),
                "type": payload.get("type", ""),
                "url": payload.get("url", ""),
                "created_at": payload.get("created_at", ""),
            }
        )
    return hits
