"""Configuration must come entirely from the environment."""

from __future__ import annotations

import pytest

from dataplatform.ingestion.pipelines.ads_api import AdsApiSettings
from dataplatform.ingestion.pipelines.app_db import AppDbSettings
from dataplatform.ingestion.settings import Settings


def test_defaults_are_safe_for_local_use() -> None:
    settings = Settings()
    assert settings.environment == "local"
    assert settings.landing_schema == "landing"
    assert settings.notify_on_success is False


def test_values_are_read_from_dp_prefixed_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DP_ENVIRONMENT", "prod")
    monkeypatch.setenv("DP_APPDB_TABLES", " users , sessions ,, events ")
    monkeypatch.setenv("DP_APPDB_DSN", "postgresql://u:p@h/db")
    settings = AppDbSettings()
    assert settings.environment == "prod"
    assert settings.appdb_table_list == ("users", "sessions", "events")


def test_secrets_are_not_printed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DP_APPDB_DSN", "postgresql://u:p@h/db")
    settings = AppDbSettings()
    assert "p@h" not in str(settings.appdb_dsn)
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
    monkeypatch.setenv("DP_ADS_API_BASE_URL", "http://localhost:8000")
    with pytest.raises(ValueError, match="ads_api_page_size"):
        AdsApiSettings()


@pytest.mark.parametrize(
    ("settings", "missing"),
    [(AppDbSettings, "appdb_dsn"), (AdsApiSettings, "ads_api_base_url")],
)
def test_a_missing_pipeline_setting_is_named(settings: type[Settings], missing: str) -> None:
    with pytest.raises(ValueError, match=missing):
        settings()


def test_a_pipeline_does_not_need_another_pipelines_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DP_APPDB_DSN", "postgresql://u:p@h/db")
    assert AppDbSettings().environment == "local"


def test_a_validation_error_does_not_quote_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DP_SNOWFLAKE_PRIVATE_KEY", "topsecret")
    with pytest.raises(ValueError) as error:
        AppDbSettings()
    assert "topsecret" not in str(error.value)
