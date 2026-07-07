"""Custom Bytewax sink that upserts (Chunk, vector) pairs into Qdrant."""

from bytewax.outputs import DynamicSink, StatelessSinkPartition
from qdrant_client.models import PointStruct

from common.qdrant_client import chunk_id_to_point_id, ensure_collection, get_client
from config.settings import settings


class _QdrantPartition(StatelessSinkPartition):
    def __init__(self) -> None:
        self._client = get_client()
        ensure_collection(self._client)

    def write_batch(self, items: list) -> None:
        """items: list of (Chunk, vector) tuples."""
        points = []
        for chunk, vector in items:
            payload = dict(chunk.metadata)
            payload["text"] = chunk.text
            payload["chunk_id"] = chunk.id
            payload["event_id"] = chunk.event_id
            points.append(
                PointStruct(
                    id=chunk_id_to_point_id(chunk.id),
                    vector=vector,
                    payload=payload,
                )
            )
        if points:
            self._client.upsert(
                collection_name=settings.qdrant_collection,
                points=points,
                wait=True,
            )


class QdrantSink(DynamicSink):
    def build(self, step_id: str, worker_index: int, worker_count: int) -> _QdrantPartition:
        return _QdrantPartition()
