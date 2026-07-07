"""Central configuration. All values overridable via environment variables or .env file."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # Kafka / Redpanda
    redpanda_brokers: str = "localhost:19092"
    kafka_topic: str = "github-events"

    # Qdrant
    qdrant_url: str = "http://localhost:6333"
    qdrant_collection: str = "documents"

    # Embeddings
    embed_model: str = "all-MiniLM-L6-v2"
    embed_dim: int = 384

    # GitHub producer (token optional — raises rate limit from 60 to 5000 req/h)
    github_token: str = ""
    github_poll_interval: int = 10  # seconds

    # LLM (optional — empty key means extractive fallback mode, system still works)
    groq_api_key: str = ""
    llm_model: str = "llama-3.1-8b-instant"

    # Retrieval
    top_k: int = 5

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
