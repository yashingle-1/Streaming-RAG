"""Unit tests for text cleaning + chunking. Pure functions — no services required."""

from common.models import Event
from pipeline.chunk import OVERLAP_WORDS, WORDS_PER_CHUNK, chunk_event, clean


def make_event(text: str, eid: str = "e1") -> Event:
    return Event(
        id=eid,
        source="github",
        type="PushEvent",
        text=text,
        url="https://github.com/org/repo",
        created_at="2026-07-07T00:00:00Z",
    )


def test_clean_strips_urls():
    assert "http" not in clean("see https://example.com/path?q=1 for details")


def test_clean_strips_markdown_noise():
    assert clean("## Header **bold** `code`") == "Header bold code"


def test_clean_normalizes_whitespace():
    assert clean("a\n\n  b\t c") == "a b c"


def test_empty_text_produces_no_chunks():
    assert chunk_event(make_event("")) == []
    assert chunk_event(make_event("   \n\t  ")) == []


def test_short_text_single_chunk():
    chunks = chunk_event(make_event("fix bug in parser"))
    assert len(chunks) == 1
    assert chunks[0].id == "e1:0"
    assert chunks[0].event_id == "e1"
    assert chunks[0].text == "fix bug in parser"


def test_chunk_ids_deterministic():
    a = chunk_event(make_event("some commit message", eid="x"))
    b = chunk_event(make_event("some commit message", eid="x"))
    assert [c.id for c in a] == [c.id for c in b]


def test_long_text_splits_with_overlap():
    words = [f"word{i}" for i in range(WORDS_PER_CHUNK * 2)]
    chunks = chunk_event(make_event(" ".join(words)))
    assert len(chunks) >= 2
    # consecutive chunks share the overlap window
    first_words = chunks[0].text.split(" ")
    second_words = chunks[1].text.split(" ")
    assert first_words[-OVERLAP_WORDS:] == second_words[:OVERLAP_WORDS]


def test_metadata_propagates():
    chunks = chunk_event(make_event("hello world"))
    md = chunks[0].metadata
    assert md["source"] == "github"
    assert md["type"] == "PushEvent"
    assert md["url"] == "https://github.com/org/repo"
