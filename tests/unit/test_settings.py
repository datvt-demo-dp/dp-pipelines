"""Configuration must come entirely from the environment."""

from __future__ import annotations

import pytest

from dataplatform.ingestion.settings import Settings, get_settings


def test_defaults_are_safe_for_local_use() -> None:
    settings = Settings()
    assert settings.environment == "local"
    assert settings.destination == "snowflake"
    assert settings.landing_schema == "landing"
    assert settings.notify_on_success is False
    # DuckDB's catalog name comes from the file name, so it must not collide
    # with the dataset name or every qualified reference is ambiguous.
    assert "landing.duckdb" not in settings.duckdb_path


def test_values_are_read_from_dp_prefixed_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DP_ENVIRONMENT", "prod")
    monkeypatch.setenv("DP_DESTINATION", "duckdb")
    monkeypatch.setenv("DP_APPDB_TABLES", " users , sessions ,, events ")
    settings = Settings()
    assert settings.environment == "prod"
    assert settings.destination == "duckdb"
    assert settings.appdb_table_list == ("users", "sessions", "events")


def test_secrets_are_not_printed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DP_APPDB_DSN", "postgresql://u:p@h/db")
    settings = Settings()
    assert "p@h" not in str(settings.appdb_dsn)
    assert settings.appdb_dsn is not None
    assert settings.appdb_dsn.get_secret_value() == "postgresql://u:p@h/db"


def test_unknown_variables_are_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DP_SOMETHING_NEW", "x")
    assert Settings().environment == "local"


def test_invalid_environment_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DP_ENVIRONMENT", "staging")
    with pytest.raises(ValueError, match="environment"):
        Settings()


def test_page_size_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DP_ADS_API_PAGE_SIZE", "5000")
    with pytest.raises(ValueError, match="ads_api_page_size"):
        Settings()


def test_get_settings_is_cached() -> None:
    get_settings.cache_clear()
    assert get_settings() is get_settings()
    get_settings.cache_clear()
