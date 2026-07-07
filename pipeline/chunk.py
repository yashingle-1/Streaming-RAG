"""Text cleaning and chunking. Pure functions — no I/O, fully unit-testable."""

import re

from common.models import Chunk, Event

# ~200 tokens ≈ ~180 words for English text
WORDS_PER_CHUNK = 180
OVERLAP_WORDS = 20

_URL_RE = re.compile(r"https?://\S+")
_MD_NOISE_RE = re.compile(r"[#*_`>\[\]()|]+")
_WS_RE = re.compile(r"\s+")


def clean(text: str) -> str:
    """Strip URLs and markdown noise, normalize whitespace."""
    text = _URL_RE.sub(" ", text)
    text = _MD_NOISE_RE.sub(" ", text)
    text = _WS_RE.sub(" ", text)
    return text.strip()


def chunk_event(event: Event) -> list[Chunk]:
    """Split an event's cleaned text into overlapping word-window chunks.

    Deterministic ids ('{event_id}:{idx}') make re-processing idempotent.
    Empty/whitespace-only text produces no chunks.
    """
    cleaned = clean(event.text)
    if not cleaned:
        return []

    words = cleaned.split(" ")
    metadata = {
        "source": event.source,
        "type": event.type,
        "url": event.url,
        "created_at": event.created_at,
    }

    chunks: list[Chunk] = []
    step = WORDS_PER_CHUNK - OVERLAP_WORDS
    idx = 0
    for start in range(0, len(words), step):
        window = words[start : start + WORDS_PER_CHUNK]
        text = " ".join(window).strip()
        if not text:
            continue
        chunks.append(
            Chunk(
                id=f"{event.id}:{idx}",
                event_id=event.id,
                text=text,
                metadata=metadata,
            )
        )
        idx += 1
        # last window already covered the tail — stop, don't emit a redundant sub-window
        if start + WORDS_PER_CHUNK >= len(words):
            break
    return chunks
