import pytest

from src.controller.config import load_settings


def test_runtime_write_policy_environment(monkeypatch):
    monkeypatch.setenv("WRITE_LEASE_S", "7")
    monkeypatch.setenv("ALLOW_PARTIAL_WRITES", "off")
    settings = load_settings()
    assert settings.write_lease_s == 7
    assert settings.allow_partial_writes is False


@pytest.mark.parametrize("value", ["1", "true", "yes", "on"])
def test_boolean_environment_accepts_true_values(monkeypatch, value):
    monkeypatch.setenv("ALLOW_PARTIAL_WRITES", value)
    assert load_settings().allow_partial_writes is True


@pytest.mark.parametrize("value", ["0", "false", "no", "off"])
def test_boolean_environment_accepts_false_values(monkeypatch, value):
    monkeypatch.setenv("ALLOW_PARTIAL_WRITES", value)
    assert load_settings().allow_partial_writes is False


def test_invalid_boolean_environment_is_rejected(monkeypatch):
    monkeypatch.setenv("ALLOW_PARTIAL_WRITES", "sometimes")
    with pytest.raises(ValueError, match="ALLOW_PARTIAL_WRITES"):
        load_settings()


def test_write_lease_must_be_positive(monkeypatch):
    monkeypatch.setenv("WRITE_LEASE_S", "0")
    with pytest.raises(ValueError, match="WRITE_LEASE_S"):
        load_settings()
