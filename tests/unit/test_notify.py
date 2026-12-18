"""The Discord notifier must retry transient failures and never crash a task."""

from __future__ import annotations

import pytest
import requests

from dataplatform.notify import (
    COLOUR_FAILURE,
    MAX_DESCRIPTION,
    DiscordNotifier,
    Notification,
    NotifierError,
)

WEBHOOK = "https://discord.com/api/webhooks/1/token"


class FakeResponse:
    def __init__(
        self, status_code: int, headers: dict[str, str] | None = None, body: object = None
    ):
        self.status_code = status_code
        self.headers = headers or {}
        self.text = "body"
        self._body = body

    def json(self) -> object:
        if self._body is None:
            raise ValueError("no json")
        return self._body


class FakeSession:
    def __init__(self, responses: list[object]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def post(self, url: str, json: dict[str, object], timeout: float) -> FakeResponse:
        self.calls.append({"url": url, "json": json, "timeout": timeout})
        nxt = self._responses.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        assert isinstance(nxt, FakeResponse)
        return nxt


def _notifier(responses: list[object], **kwargs: object) -> tuple[DiscordNotifier, FakeSession]:
    session = FakeSession(responses)
    notifier = DiscordNotifier(
        WEBHOOK,
        environment="nonprod",
        session=session,  # type: ignore[arg-type]
        sleep=lambda _seconds: None,
        **kwargs,  # type: ignore[arg-type]
    )
    return notifier, session


def test_disabled_without_webhook_url() -> None:
    notifier = DiscordNotifier(None)
    assert notifier.enabled is False
    assert notifier.failure("title", "body") is False


def test_posts_once_on_success() -> None:
    notifier, session = _notifier([FakeResponse(204)])
    assert notifier.failure("Ingestion failed", "boom", rows="0") is True
    assert len(session.calls) == 1
    embed = session.calls[0]["json"]["embeds"][0]  # type: ignore[index]
    assert embed["title"] == "[nonprod] Ingestion failed"
    assert embed["color"] == COLOUR_FAILURE
    assert {field["name"] for field in embed["fields"]} == {"rows"}


def test_retries_rate_limit_then_succeeds() -> None:
    notifier, session = _notifier([FakeResponse(429, {"Retry-After": "0.1"}), FakeResponse(204)])
    assert notifier.failure("t", "d") is True
    assert len(session.calls) == 2


def test_retries_server_error_then_succeeds() -> None:
    notifier, session = _notifier([FakeResponse(503), FakeResponse(200)])
    assert notifier.success("t") is True
    assert len(session.calls) == 2


def test_client_error_raises_immediately() -> None:
    notifier, session = _notifier([FakeResponse(404)])
    with pytest.raises(NotifierError, match="rejected"):
        notifier.failure("t", "d")
    assert len(session.calls) == 1


def test_gives_up_after_max_attempts() -> None:
    notifier, session = _notifier([FakeResponse(500)] * 3, max_attempts=3)
    with pytest.raises(NotifierError, match="after 3 attempts"):
        notifier.failure("t", "d")
    assert len(session.calls) == 3


def test_network_error_is_retried() -> None:
    notifier, session = _notifier(
        [requests.ConnectionError("down"), FakeResponse(204)], max_attempts=2
    )
    assert notifier.warning("t") is True
    assert len(session.calls) == 2


def test_long_description_is_truncated() -> None:
    payload = Notification(title="t", description="x" * (MAX_DESCRIPTION + 500)).to_payload("bot")
    assert len(payload["embeds"][0]["description"]) == MAX_DESCRIPTION  # type: ignore[index]
    assert payload["embeds"][0]["description"].endswith("...")  # type: ignore[index]


@pytest.mark.parametrize("value", ["replace-me", "not a url"])
def test_a_webhook_that_is_not_a_url_disables_the_notifier(
    value: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Terraform seeds the secret with `replace-me`; that must mean "not set up".
    monkeypatch.delenv("DP_DISCORD_WEBHOOK_URL", raising=False)
    session = FakeSession([])
    notifier = DiscordNotifier(value, session=session)  # type: ignore[arg-type]
    assert not notifier.enabled
    assert notifier.failure("title", "body") is False
    assert session.calls == []


def test_a_failing_notification_does_not_replace_the_pipelines_error() -> None:
    from dataplatform.ingestion import cli

    def boom() -> None:
        raise RuntimeError("discord is down")

    cli._notify_safely(boom)  # must not raise
