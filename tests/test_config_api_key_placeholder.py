"""An unfilled Claude Desktop key setting counts as no key, so the Keychain is still consulted."""

import pytest

from src import config


@pytest.fixture
def keychain(monkeypatch):
    stored = {"value": None}
    monkeypatch.setattr(config, "_get_key_from_keychain", lambda name: stored["value"])
    return stored


def test_a_real_environment_key_wins_over_the_keychain(monkeypatch, keychain):
    monkeypatch.setenv("RAPID7_API_KEY", "env-key")
    keychain["value"] = "keychain-key"

    assert config._resolve_api_key() == "env-key"


@pytest.mark.parametrize("unfilled", ["", "   ", "${user_config.api_key}", " ${user_config.api_key}"])
def test_an_unfilled_setting_falls_back_to_the_keychain(monkeypatch, keychain, unfilled):
    monkeypatch.setenv("RAPID7_API_KEY", unfilled)
    keychain["value"] = "keychain-key"

    assert config._resolve_api_key() == "keychain-key"


@pytest.mark.parametrize("unfilled", ["", "${user_config.api_key}"])
def test_an_unfilled_setting_with_no_keychain_key_is_no_key(monkeypatch, keychain, unfilled):
    monkeypatch.setenv("RAPID7_API_KEY", unfilled)

    assert config._resolve_api_key() is None
    assert config.key_configured() is False
