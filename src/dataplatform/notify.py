"""Discord failure notifications, shared by ingestion tasks and Airflow DAGs.

Kept dependency-light (``requests`` only) so it can be imported both inside the
ingestion image and inside the Airflow image without pulling either one's extra
dependencies into the other.
"""

from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass
from typing import Any

import requests

logger = logging.getLogger(__name__)

#: Discord embed colours.
COLOUR_FAILURE = 0xD64550
COLOUR_SUCCESS = 0x3BA55D
COLOUR_WARNING = 0xE3A008

#: Discord rejects embed descriptions longer than this.
MAX_DESCRIPTION = 4000
#: ...and at most this many fields per embed.
MAX_FIELDS = 25


class NotifierError(RuntimeError):
    """Raised when Discord could not be reached after every retry."""


@dataclass(frozen=True)
class Notification:
    """A single message to post."""

    title: str
    description: str = ""
    colour: int = COLOUR_FAILURE
    fields: dict[str, str] | None = None
    url: str | None = None

    def to_payload(self, username: str) -> dict[str, Any]:
        """Renders the Discord webhook payload."""
        embed: dict[str, Any] = {
            "title": self.title[:256],
            "description": _truncate(self.description, MAX_DESCRIPTION),
            "color": self.colour,
        }
        if self.url:
            embed["url"] = self.url
        if self.fields:
            embed["fields"] = [
                {"name": name[:256], "value": _truncate(str(value), 1024) or "-", "inline": True}
                for name, value in list(self.fields.items())[:MAX_FIELDS]
            ]
        return {"username": username, "embeds": [embed]}


def _truncate(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return text[: limit - 3] + "..."


class DiscordNotifier:
    """Posts notifications to a Discord incoming webhook.

    When no webhook URL is configured the notifier becomes a no-op and logs
    instead, so local runs and unit tests need no network access.
    """

    def __init__(
        self,
        webhook_url: str | None = None,
        *,
        username: str = "data-platform",
        environment: str = "local",
        timeout: float = 10.0,
        max_attempts: int = 4,
        session: requests.Session | None = None,
        sleep: Any = time.sleep,
    ) -> None:
        configured = webhook_url or os.environ.get("DP_DISCORD_WEBHOOK_URL") or None
        # Terraform seeds the webhook secret with the placeholder `replace-me`, so
        # "configured" has to mean "is a URL", not "is non-empty". Otherwise an
        # environment that has deliberately not set Discord up retries a POST to
        # a non-URL four times and then raises.
        if configured and not configured.startswith(("https://", "http://")):
            logger.info("Discord webhook is not a URL; notifications are disabled")
            configured = None
        self.webhook_url = configured
        self.username = username
        self.environment = environment
        self.timeout = timeout
        self.max_attempts = max_attempts
        self._session = session or requests.Session()
        self._sleep = sleep

    @property
    def enabled(self) -> bool:
        """True when a webhook URL is configured."""
        return bool(self.webhook_url)

    def send(self, notification: Notification) -> bool:
        """Posts one notification. Returns False when the notifier is disabled."""
        titled = Notification(
            title=f"[{self.environment}] {notification.title}",
            description=notification.description,
            colour=notification.colour,
            fields=notification.fields,
            url=notification.url,
        )
        if not self.enabled:
            logger.info("Discord disabled, would have sent: %s", titled.title)
            return False

        payload = titled.to_payload(self.username)
        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                response = self._session.post(
                    self.webhook_url,  # type: ignore[arg-type]
                    json=payload,
                    timeout=self.timeout,
                )
            except requests.RequestException as exc:  # pragma: no cover - network
                last_error = exc
            else:
                if response.status_code < 300:
                    return True
                if response.status_code == 429:
                    retry_after = _retry_after(response)
                    logger.warning("Discord rate limited, retrying in %.1fs", retry_after)
                    self._sleep(retry_after)
                    continue
                if response.status_code < 500:
                    raise NotifierError(
                        "Discord rejected the webhook: "
                        f"{response.status_code} {response.text[:200]}"
                    )
                last_error = NotifierError(f"Discord returned {response.status_code}")
            if attempt < self.max_attempts:
                self._sleep(min(2 ** (attempt - 1), 8))
        raise NotifierError(f"Could not post to Discord after {self.max_attempts} attempts") from (
            last_error
        )

    def failure(self, title: str, description: str, **fields: str) -> bool:
        """Posts a failure notification."""
        return self.send(
            Notification(title=title, description=description, colour=COLOUR_FAILURE, fields=fields)
        )

    def success(self, title: str, description: str = "", **fields: str) -> bool:
        """Posts a success notification."""
        return self.send(
            Notification(title=title, description=description, colour=COLOUR_SUCCESS, fields=fields)
        )

    def warning(self, title: str, description: str = "", **fields: str) -> bool:
        """Posts a warning notification."""
        return self.send(
            Notification(title=title, description=description, colour=COLOUR_WARNING, fields=fields)
        )


def _retry_after(response: requests.Response) -> float:
    """Seconds to wait after a 429, from Discord's own hint when present."""
    header = response.headers.get("Retry-After")
    if header:
        try:
            return min(float(header), 30.0)
        except ValueError:
            pass
    try:
        body = response.json()
    except ValueError:
        return 1.0
    return min(float(body.get("retry_after", 1.0)), 30.0)
