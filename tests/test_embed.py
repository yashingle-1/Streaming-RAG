"""Embedding tests. Skipped automatically if sentence-transformers is not installed
(e.g. on a dev machine without torch) — they run in the Docker image / CI."""

import math

import pytest

pytest.importorskip("sentence_transformers")

from pipeline.embed import embed_texts  # noqa: E402


def test_embed_dimension():
    vecs = embed_texts(["hello world"])
    assert len(vecs) == 1
    assert len(vecs[0]) == 384


def test_embed_normalized():
    vec = embed_texts(["normalize me"])[0]
    norm = math.sqrt(sum(x * x for x in vec))
    assert abs(norm - 1.0) < 1e-3


def test_embed_empty_batch():
    assert embed_texts([]) == []


def test_semantic_similarity_orders_correctly():
    vecs = embed_texts(
        [
            "machine learning model training",
            "deep neural network training loop",
            "cooking pasta with tomato sauce",
        ]
    )

    def dot(a, b):
        return sum(x * y for x, y in zip(a, b))

    ml_pair = dot(vecs[0], vecs[1])
    ml_vs_cooking = dot(vecs[0], vecs[2])
    assert ml_pair > ml_vs_cooking
