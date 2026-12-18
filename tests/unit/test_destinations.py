"""Destination construction must fail loudly on missing Snowflake settings."""

from __future__ import annotations

from pathlib import Path

import pytest

from dataplatform.ingestion.destinations import build_destination, build_staging
from dataplatform.ingestion.settings import Settings

KEY = "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----\n"


def _snowflake_settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "destination": "snowflake",
        "snowflake_account": "acct-xy12345",
        "snowflake_user": "SVC_DLT_NONPROD",
        "snowflake_database": "NONPROD",
        "snowflake_warehouse": "NONPROD_LOADING_WH",
        "snowflake_private_key": KEY,
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


def test_duckdb_destination_creates_its_directory(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "warehouse.duckdb"
    build_destination(Settings(destination="duckdb", duckdb_path=str(path)))
    assert path.parent.is_dir()


def test_snowflake_destination_is_built_from_settings() -> None:
    assert build_destination(_snowflake_settings()) is not None


@pytest.mark.parametrize(
    "missing",
    ["snowflake_account", "snowflake_user", "snowflake_database", "snowflake_warehouse"],
)
def test_missing_snowflake_setting_is_named_in_the_error(missing: str) -> None:
    with pytest.raises(RuntimeError, match=f"DP_{missing.upper()}"):
        build_destination(_snowflake_settings(**{missing: None}))


def test_missing_private_key_is_named_in_the_error() -> None:
    with pytest.raises(RuntimeError, match="DP_SNOWFLAKE_PRIVATE_KEY"):
        build_destination(_snowflake_settings(snowflake_private_key=None))


def test_staging_is_off_without_a_bucket() -> None:
    assert build_staging(_snowflake_settings()) is None


def test_staging_is_off_for_duckdb() -> None:
    assert build_staging(Settings(destination="duckdb", staging_bucket="b")) is None


def test_staging_is_on_with_a_bucket() -> None:
    assert build_staging(_snowflake_settings(staging_bucket="nonprod-dlt-staging")) is not None


def test_named_stage_is_passed_to_snowflake() -> None:
    """The stage is what keeps an AWS key out of the COPY.

    Without `stage_name`, dlt builds a temporary stage and has to supply
    credentials for the bucket with it. With it, the COPY names a stage that
    names a storage integration, and no key exists anywhere in that chain -- so
    silently dropping this argument would quietly reintroduce the credential.
    """
    destination = build_destination(
        _snowflake_settings(snowflake_stage_name="NONPROD.LANDING.DLT_STAGE")
    )
    assert destination.config_params["stage_name"] == "NONPROD.LANDING.DLT_STAGE"


def test_no_stage_is_configured_when_none_is_set() -> None:
    """A deployment without staging must still work, just without the stage.

    dlt drops a `None` keyword rather than storing it, so the absence of the
    key -- not a null value -- is what "no named stage" looks like.
    """
    destination = build_destination(_snowflake_settings())
    assert destination.config_params.get("stage_name") is None


def test_the_account_reaches_dlts_credentials_as_host() -> None:
    # dlt reads the account identifier from `host` and ignores `account`; the
    # check above only proved a destination object existed, which it also did
    # while the account was being dropped.
    credentials = build_destination(_snowflake_settings()).config_params["credentials"]
    assert credentials["host"] == "acct-xy12345"
    assert "account" not in credentials
