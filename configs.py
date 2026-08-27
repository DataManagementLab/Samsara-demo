import os

from dotenv import load_dotenv


load_dotenv()


def _env(name: str, default: str) -> str:
    value = os.getenv(name)
    if value is None:
        return default

    value = value.strip()
    return value or default


def _split_csv(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


SERVER_PORT = int(_env("SERVER_PORT", "6981"))

SERVER_WS_URL = _env("SERVER_WS_URL", f"ws://localhost:{SERVER_PORT}")
SERVER_HTTP_URL = _env("SERVER_HTTP_URL", f"http://localhost:{SERVER_PORT}")
QUEUE_WS_URL = _env("QUEUE_WS_URL", SERVER_WS_URL)
ACTIVE_QUERY_WS_URL = _env(
    "ACTIVE_QUERY_WS_URL",
    f"{SERVER_WS_URL}/ws-active-query",
)

KAFKA_BOOTSTRAP_SERVERS = _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_BOOTSTRAP_SERVER_LIST = _split_csv(KAFKA_BOOTSTRAP_SERVERS)
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "").strip()
KAFKA_SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "").strip()
KAFKA_SASL_USERNAME = os.getenv("KAFKA_SASL_USERNAME", "").strip()
KAFKA_SASL_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD", "").strip()
KAFKA_SSL_CAFILE = os.getenv("KAFKA_SSL_CAFILE", "").strip()

FLINK_REST_URL = _env("FLINK_REST_URL", "http://localhost:8085")
# Relative to server/, which is where uvicorn is started and where the Flink
# runtime and jobs now live. job_redeployment.py replaces either of these with
# a path derived from its own location whenever the value is not absolute, so
# these are a readable default rather than something load-bearing.
FLINK_BIN = _env("FLINK_BIN", "./environment/flink-1.20.3/bin/flink")
FLINK_JOB_DIR = _env("FLINK_JOB_DIR", "./queries/")

LLM_BASE_URL = _env("LLM_BASE_URL", "http://localhost:8000/v1")
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "").strip()
OPENAI_GEN_MODEL = _env("OPENAI_GEN_MODEL", "gpt-4o-mini")
OPENAI_GEN_TIMEOUT_SECONDS = float(_env("OPENAI_GEN_TIMEOUT_SECONDS", "8"))
OPENAI_GEN_MIN_DESCRIPTION_CHARS = int(_env("OPENAI_GEN_MIN_DESCRIPTION_CHARS", "12"))
OPENAI_GEN_MAX_DESCRIPTION_CHARS = int(_env("OPENAI_GEN_MAX_DESCRIPTION_CHARS", "280"))
OPENAI_GEN_ENABLED = _env_bool("OPENAI_GEN_ENABLED", True)

ADMIN_PASSWORD = _env("ADMIN_PASSWORD", "admin")
ADMIN_TOKEN_SECRET = _env("ADMIN_TOKEN_SECRET", "change-me")
ADMIN_TOKEN_TTL_SECONDS = int(_env("ADMIN_TOKEN_TTL_SECONDS", "43200"))
QUERY_DELAY_SECONDS = int(_env("QUERY_DELAY_SECONDS", "30"))
CORS_ORIGINS = _split_csv(_env("CORS_ORIGINS", "*"))
DEFAULT_QUERY = _env("DEFAULT_QUERY", "color-detect")


def kafka_client_config() -> dict:
    config = {
        "bootstrap_servers": KAFKA_BOOTSTRAP_SERVER_LIST,
    }
    optional_values = {
        "security_protocol": KAFKA_SECURITY_PROTOCOL,
        "sasl_mechanism": KAFKA_SASL_MECHANISM,
        "sasl_plain_username": KAFKA_SASL_USERNAME,
        "sasl_plain_password": KAFKA_SASL_PASSWORD,
        "ssl_cafile": KAFKA_SSL_CAFILE,
    }
    for key, value in optional_values.items():
        if value:
            config[key] = value
    return config