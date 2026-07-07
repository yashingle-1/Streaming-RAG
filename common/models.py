"""Shared data models passed between producer, pipeline, and API."""

from dataclasses import dataclass, field, asdict


@dataclass
class Event:
    """A raw event as produced to Kafka (one GitHub event or one manual ingest)."""

    id: str
    source: str  # e.g. "github", "manual"
    type: str  # e.g. "PushEvent", "IssuesEvent", "manual"
    text: str  # concatenated payload text to be indexed
    url: str
    created_at: str

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "Event":
        return cls(
            id=str(data["id"]),
            source=data.get("source", "unknown"),
            type=data.get("type", "unknown"),
            text=data.get("text", ""),
            url=data.get("url", ""),
            created_at=data.get("created_at", ""),
        )


@dataclass
class Chunk:
    """A chunk of cleaned text ready for embedding. id is deterministic: '{event_id}:{idx}'."""

    id: str
    event_id: str
    text: str
    metadata: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)
