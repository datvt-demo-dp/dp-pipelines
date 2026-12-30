"""Runtime configuration, read from the environment.

Every value an ECS task needs is injected either as a plain environment
variable (non-secret) or by the ECS agent from AWS Secrets Manager (secret).
Nothing is read from a file on disk, so the same image runs locally and in both
cloud environments with no baked-in configuration.

`Settings` is what every pipeline needs. What only one pipeline needs is a
subclass beside that pipeline, in `pipelines/`, so a required value can be marked
as required: a missing one fails at start-up, by name.
"""

from __future__ import annotations

from typing import Literal

from pydantic import SecretStr, computed_field
from pydantic_settings import BaseSettings, SettingsConfigDict

Environment = Literal["local", "nonprod", "prod"]


class Settings(BaseSettings):
    """Settings shared by every pipeline."""

    model_config = SettingsConfigDict(
        env_prefix="DP_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        # A validation error otherwise quotes the values it was given, secrets too.
        hide_input_in_errors=True,
    )

    environment: Environment = "local"

    # --- destination -----------------------------------------------------
    snowflake_account: str | None = None
    snowflake_user: str | None = None
    snowflake_role: str | None = None
    snowflake_warehouse: str | None = None
    snowflake_database: str | None = None
    # PEM-encoded PKCS#8 private key. Snowflake deprecated password auth for
    # service users, so key-pair auth is the only supported option here.
    snowflake_private_key: SecretStr | None = None
    snowflake_private_key_passphrase: SecretStr | None = None

    landing_schema: str = "landing"

    # --- observability ----------------------------------------------------
    discord_webhook_url: SecretStr | None = None
    notify_on_success: bool = False

    @computed_field  # type: ignore[prop-decorator]
    @property
    def dataset_name(self) -> str:
        """Landing schema the pipelines write into."""
        return self.landing_schema
