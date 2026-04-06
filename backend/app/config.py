from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    temp_dir: str = "/tmp/stt_uploads"
    max_chunk_duration: float = 30.0
    chunk_overlap_seconds: float = 1.0
    openai_api_key: str = ""
    openai_base_url: str = "https://api.openai.com/v1"
    refine_model: str = "gpt-4o-mini"


settings = Settings()
