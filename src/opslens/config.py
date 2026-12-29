from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://opslens:opslens@localhost:5432/opslens"
    redis_url: str = "redis://localhost:6379/0"
    victorialogs_url: str = "http://localhost:9428"
    s3_endpoint_url: str = "http://localhost:8333"
    # Host the *client* uses to reach S3; presigned URLs are signed against this one.
    s3_public_endpoint_url: str | None = None
    s3_access_key: str = "opslens"
    s3_secret_key: str = "opslens123"
    s3_bucket: str = "opslens"
    org_id: str = "default"
    max_upload_bytes: int = 5 * 1024**3
    log_level: str = "INFO"

    # Auth: static bearer token for v1 (empty string disables the check).
    api_token: str = "dev-token"

    # "openai" for any OpenAI-compatible provider, "ollama" for local Ollama.
    llm_provider: str = "openai"
    ollama_url: str = "http://localhost:11434"
    llm_base_url: str = ""
    llm_api_key: str = ""
    embed_base_url: str | None = None
    embed_api_key: str | None = None
    chat_model: str = ""
    embed_model: str = ""
    embed_dim: int = 1024
    # Send `dimensions=EMBED_DIM` to /embeddings (supported by text-embedding-3-* and similar).
    embed_dimensions: bool = False
    llm_timeout_seconds: float = 300.0

    # Per-run budget, enforced by the agent loop.
    max_steps: int = 8
    max_tool_calls: int = 14
    max_run_seconds: int = 300

    checkpoint_pool_size: int = 5


@lru_cache
def get_settings() -> Settings:
    return Settings()
