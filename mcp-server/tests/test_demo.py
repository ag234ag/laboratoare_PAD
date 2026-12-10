from demo import server_env


def test_server_env_forwards_only_config_variables():
    environ = {
        "LAB_API_KEY": "k",
        "DEFAULT_HOUSE": "house-2",
        "PATH": "x",
        "OTHER": "y",
    }
    assert server_env(environ) == {"LAB_API_KEY": "k", "DEFAULT_HOUSE": "house-2"}


def test_server_env_is_empty_when_nothing_is_set():
    assert server_env({}) == {}
