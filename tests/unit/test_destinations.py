"""Destination construction must fail loudly on missing Snowflake settings."""

from __future__ import annotations

import pytest

from dataplatform.ingestion.destinations import build_destination
from dataplatform.ingestion.settings import Settings

KEY = "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----\n"


def _snowflake_settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "snowflake_account": "acct-xy12345",
        "snowflake_user": "SVC_DLT_NONPROD",
        "snowflake_database": "NONPROD",
        "snowflake_warehouse": "NONPROD_LOADING_WH",
        "snowflake_private_key": KEY,
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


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


def test_the_account_reaches_dlts_credentials_as_host() -> None:
    # dlt reads the account identifier from `host` and ignores `account`; the
    # check above only proved a destination object existed, which it also did
    # while the account was being dropped.
    credentials = build_destination(_snowflake_settings()).config_params["credentials"]
    assert credentials["host"] == "acct-xy12345"
    assert "account" not in credentials
