"""Embedding model wrapper. Lazy singleton so importing this module stays cheap —
the model (~90 MB) only loads on first embed call."""

from config.settings import settings

_model = None


def get_model():
    global _model
    if _model is None:
        from sentence_transformers import SentenceTransformer  # heavy import, deferred

        _model = SentenceTransformer(settings.embed_model)
    return _model


def embed_texts(texts: list[str]) -> list[list[float]]:
    """Embed a batch of texts. Returns normalized 384-dim vectors (cosine-ready)."""
    if not texts:
        return []
    model = get_model()
    vectors = model.encode(texts, normalize_embeddings=True, show_progress_bar=False)
    return [v.tolist() for v in vectors]
