"""Runtime configuration, read from the environment.

Every value an ECS task needs is injected either as a plain environment
variable (non-secret) or by the ECS agent from AWS Secrets Manager (secret).
Nothing is read from a file on disk, so the same image runs locally and in both
cloud environments with no baked-in configuration.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, computed_field
from pydantic_settings import BaseSettings, SettingsConfigDict

Environment = Literal["local", "nonprod", "prod"]
DestinationName = Literal["snowflake", "duckdb"]


class Settings(BaseSettings):
    """Platform settings shared by every ingestion task."""

    model_config = SettingsConfigDict(
        env_prefix="DP_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    environment: Environment = "local"

    # --- destination -----------------------------------------------------
    # `snowflake` everywhere that has credentials. `duckdb` exists so the
    # ingestion half of the platform can be exercised locally and in CI without
    # a Snowflake account; the dbt project itself is Snowflake-only.
    destination: DestinationName = "snowflake"
    duckdb_path: str = "./.local/warehouse.duckdb"

    snowflake_account: str | None = None
    snowflake_user: str | None = None
    snowflake_role: str | None = None
    snowflake_warehouse: str | None = None
    snowflake_database: str | None = None
    # PEM-encoded PKCS#8 private key. Snowflake deprecated password auth for
    # service users, so key-pair auth is the only supported option here.
    snowflake_private_key: SecretStr | None = None
    snowflake_private_key_passphrase: SecretStr | None = None

    # Optional S3 staging bucket. When set, dlt stages Parquet in S3 and
    # Snowflake COPYs from it, which is far cheaper than row-wise inserts.
    staging_bucket: str | None = None

    # A named external stage in Snowflake, backed by a storage integration.
    # Without it dlt builds a COPY with inline credentials, which means an AWS
    # access key has to exist and be handed to this task; with it, the COPY
    # names the stage, the stage names the integration, and the integration is
    # trusted by the bucket's IAM role. No key exists anywhere in that chain.
    snowflake_stage_name: str | None = None

    landing_schema: str = "landing"

    # --- source: application database (CDC) ------------------------------
    appdb_dsn: SecretStr | None = None
    appdb_schema: str = "app"
    appdb_tables: str = "users,subscriptions,sessions,events"
    replication_slot: str = "dp_app_slot"
    replication_publication: str = "dp_app_pub"

    # --- source: advertising API -----------------------------------------
    ads_api_base_url: str = "http://localhost:8000"
    ads_api_key: SecretStr | None = None
    ads_api_page_size: int = Field(default=100, ge=1, le=1000)
    # Days of already-ingested history the daily-stats resource re-reads on
    # every run. Ad platforms restate spend and conversions for several days
    # after the fact, and the landing zone keeps every version, so this is the
    # window in which a correction can still be caught. Zero would mean trusting
    # the first number the API ever gave for a day.
    ads_api_lookback_days: int = Field(default=7, ge=0, le=90)

    # --- observability ----------------------------------------------------
    discord_webhook_url: SecretStr | None = None
    notify_on_success: bool = False

    @computed_field  # type: ignore[prop-decorator]
    @property
    def appdb_table_list(self) -> tuple[str, ...]:
        """Source tables to replicate, as a tuple."""
        return tuple(t.strip() for t in self.appdb_tables.split(",") if t.strip())

    @computed_field  # type: ignore[prop-decorator]
    @property
    def dataset_name(self) -> str:
        """Landing schema the pipelines write into."""
        return self.landing_schema


@lru_cache
def get_settings() -> Settings:
    """Process-wide settings singleton."""
    return Settings()
