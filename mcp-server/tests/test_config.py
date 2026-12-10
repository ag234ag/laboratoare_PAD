import pytest

from config import DEFAULT_BASE_URL, load_settings
from errors import ConfigError


def test_defaults_when_only_key_is_given():
    settings = load_settings(env={"LAB_API_KEY": "k"})
    assert settings.api_key == "k"
    assert settings.base_url == DEFAULT_BASE_URL
    assert settings.default_house == "house-1"
    assert settings.timeout_seconds == 10.0


def test_missing_key_raises_config_error():
    with pytest.raises(ConfigError, match="LAB_API_KEY"):
        load_settings(env={})


def test_blank_key_raises_config_error():
    with pytest.raises(ConfigError, match="LAB_API_KEY"):
        load_settings(env={"LAB_API_KEY": "   "})


def test_trailing_slash_is_removed_from_url():
    settings = load_settings(
        env={"LAB_API_KEY": "k", "BOOKS_API_URL": "http://gateway.test/"}
    )
    assert settings.base_url == "http://gateway.test"


def test_invalid_default_house_raises_config_error():
    with pytest.raises(ConfigError, match="DEFAULT_HOUSE"):
        load_settings(env={"LAB_API_KEY": "k", "DEFAULT_HOUSE": "house-9"})


def test_url_with_path_is_rejected():
    with pytest.raises(ConfigError, match="cale"):
        load_settings(
            env={"LAB_API_KEY": "k", "BOOKS_API_URL": "http://gateway.test/docs/"}
        )


@pytest.mark.parametrize(
    "url", ["gateway.test", "ftp://gateway.test", "http://", "http://gateway.test:abc"]
)
def test_malformed_url_is_rejected(url):
    with pytest.raises(ConfigError, match="BOOKS_API_URL"):
        load_settings(env={"LAB_API_KEY": "k", "BOOKS_API_URL": url})


def test_url_with_port_is_accepted():
    settings = load_settings(
        env={"LAB_API_KEY": "k", "BOOKS_API_URL": "http://localhost:8080"}
    )
    assert settings.base_url == "http://localhost:8080"


def test_values_come_from_env_file(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("LAB_API_KEY=from-file\nDEFAULT_HOUSE=house-2\n", encoding="utf-8")
    settings = load_settings(env={}, env_file=env_file)
    assert settings.api_key == "from-file"
    assert settings.default_house == "house-2"


def test_env_overrides_env_file(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("LAB_API_KEY=from-file\nDEFAULT_HOUSE=house-2\n", encoding="utf-8")
    settings = load_settings(env={"DEFAULT_HOUSE": "house-1"}, env_file=env_file)
    assert settings.api_key == "from-file"
    assert settings.default_house == "house-1"


def test_missing_env_file_is_ignored(tmp_path):
    settings = load_settings(env={"LAB_API_KEY": "k"}, env_file=tmp_path / "nope.env")
    assert settings.api_key == "k"


def test_repr_does_not_leak_the_key():
    settings = load_settings(env={"LAB_API_KEY": "super-secret"})
    assert "super-secret" not in repr(settings)
