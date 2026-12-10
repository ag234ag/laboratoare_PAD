import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import dotenv_values

from errors import BooksApiError, ConfigError
from validation import check_house

DEFAULT_BASE_URL = (
    "http://ab708d2c2062d4f9691a266315ec16e2-5bf07ed2ad6919a6"
    ".elb.eu-central-1.amazonaws.com"
)
DEFAULT_HOUSE = "house-1"
ENV_FILE = Path(__file__).resolve().parent / ".env"


@dataclass(frozen=True)
class Settings:
    api_key: str = field(repr=False)
    base_url: str = DEFAULT_BASE_URL
    default_house: str = DEFAULT_HOUSE
    timeout_seconds: float = 10.0


def _check_base_url(url: str) -> str:
    parts = urlsplit(url)
    try:
        parts.port
    except ValueError as error:
        raise ConfigError(f"BOOKS_API_URL are un port invalid: {url}") from error
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ConfigError(
            f"BOOKS_API_URL trebuie sa fie de forma http://host[:port]: {url}"
        )
    if parts.path or parts.query or parts.fragment:
        raise ConfigError(
            f"BOOKS_API_URL nu trebuie sa contina o cale (de exemplu /docs): {url}"
        )
    return url


def load_settings(
    env: Mapping[str, str] | None = None, env_file: Path | None = None
) -> Settings:
    file_values = (
        dotenv_values(env_file) if env_file is not None and env_file.exists() else {}
    )
    source = {**file_values, **(os.environ if env is None else env)}

    api_key = (source.get("LAB_API_KEY") or "").strip()
    if not api_key:
        raise ConfigError(
            "LAB_API_KEY lipseste: seteaz-o in mcp-server/.env sau in mediu"
        )

    base_url = _check_base_url(
        (source.get("BOOKS_API_URL") or DEFAULT_BASE_URL).strip().rstrip("/")
    )

    try:
        default_house = check_house(
            (source.get("DEFAULT_HOUSE") or DEFAULT_HOUSE).strip()
        )
    except BooksApiError as error:
        raise ConfigError(f"DEFAULT_HOUSE: {error}") from error

    return Settings(api_key=api_key, base_url=base_url, default_house=default_house)
