"""Idempotent Qdrant collection init.  Usage: python scripts/create_collection.py"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.qdrant_client import ensure_collection, get_client  # noqa: E402
from config.settings import settings  # noqa: E402


def main() -> None:
    ensure_collection()
    info = get_client().get_collection(settings.qdrant_collection)
    print(
        f"collection {settings.qdrant_collection!r} ready "
        f"(points: {info.points_count}, dim: {settings.embed_dim}, distance: cosine)"
    )


if __name__ == "__main__":
    main()
