"""The advertising API client must survive pagination, rate limits and 5xx."""

from __future__ import annotations

from typing import Any

import pytest
import requests

from dataplatform.ingestion.sources.ads_api import (
    AdsApiAuthError,
    AdsApiClient,
    AdsApiError,
)


class FakeResponse:
    def __init__(
        self,
        status_code: int = 200,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._body = body or {}
        self.headers = headers or {}
        self.text = "error body"

    def json(self) -> dict[str, Any]:
        return self._body


class FakeSession:
    def __init__(self, responses: list[object]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def get(self, url: str, params: dict[str, Any], headers: dict[str, str], timeout: float) -> Any:
        self.calls.append({"url": url, "params": params, "headers": headers})
        nxt = self._responses.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt


def _client(responses: list[object], **kwargs: Any) -> tuple[AdsApiClient, FakeSession]:
    session = FakeSession(responses)
    client = AdsApiClient(
        base_url="http://ads.test/",
        api_key="k",
        page_size=2,
        session=session,  # type: ignore[arg-type]
        sleep=lambda _s: None,
        **kwargs,
    )
    return client, session


def _page(rows: list[int], cursor: str | None) -> FakeResponse:
    return FakeResponse(
        200,
        {
            "data": [{"id": n} for n in rows],
            "next_cursor": cursor,
            "has_more": cursor is not None,
        },
    )


def test_api_key_is_sent() -> None:
    client, session = _client([_page([1], None)])
    client.request("/v1/campaigns")
    assert session.calls[0]["headers"]["X-API-Key"] == "k"


def test_none_params_are_dropped() -> None:
    client, session = _client([_page([1], None)])
    client.request("/v1/campaigns", {"cursor": None, "limit": 2})
    assert session.calls[0]["params"] == {"limit": 2}


def test_paginate_walks_every_page() -> None:
    client, session = _client([_page([1, 2], "c1"), _page([3, 4], "c2"), _page([5], None)])
    pages = list(client.paginate("/v1/campaigns"))
    assert [[row["id"] for row in page] for page in pages] == [[1, 2], [3, 4], [5]]
    assert [call["params"].get("cursor") for call in session.calls] == [None, "c1", "c2"]


def test_paginate_stops_when_has_more_is_false() -> None:
    client, _ = _client([_page([1], None)])
    assert len(list(client.paginate("/v1/campaigns"))) == 1


def test_repeated_cursor_is_rejected() -> None:
    client, _ = _client([_page([1], "same"), _page([2], "same")])
    with pytest.raises(AdsApiError, match="repeated cursor"):
        list(client.paginate("/v1/campaigns"))


def test_empty_page_is_not_yielded() -> None:
    client, _ = _client([_page([], None)])
    assert list(client.paginate("/v1/insights")) == []


@pytest.mark.parametrize("status", [401, 403])
def test_auth_failure_raises_without_retry(status: int) -> None:
    client, session = _client([FakeResponse(status)])
    with pytest.raises(AdsApiAuthError):
        client.request("/v1/campaigns")
    assert len(session.calls) == 1


def test_rate_limit_is_retried_and_honours_retry_after() -> None:
    waits: list[float] = []
    client, session = _client([FakeResponse(429, headers={"Retry-After": "2"}), _page([1], None)])
    client.sleep = waits.append
    assert client.request("/v1/campaigns")["data"] == [{"id": 1}]
    assert waits == [2.0]
    assert len(session.calls) == 2


def test_server_error_is_retried() -> None:
    client, session = _client([FakeResponse(500), FakeResponse(502), _page([9], None)])
    assert client.request("/v1/campaigns")["data"] == [{"id": 9}]
    assert len(session.calls) == 3


def test_client_error_is_not_retried() -> None:
    client, session = _client([FakeResponse(400)])
    with pytest.raises(AdsApiError, match="returned 400"):
        client.request("/v1/campaigns")
    assert len(session.calls) == 1


def test_gives_up_after_max_attempts() -> None:
    client, session = _client([FakeResponse(500)] * 3, max_attempts=3)
    with pytest.raises(AdsApiError, match="after 3 attempts"):
        client.request("/v1/campaigns")
    assert len(session.calls) == 3


def test_connection_error_is_retried() -> None:
    client, session = _client(
        [requests.ConnectionError("refused"), _page([1], None)], max_attempts=2
    )
    assert client.request("/v1/campaigns")["data"] == [{"id": 1}]
    assert len(session.calls) == 2


def test_base_url_trailing_slash_is_normalised() -> None:
    client, session = _client([_page([1], None)])
    client.request("v1/campaigns")
    assert session.calls[0]["url"] == "http://ads.test/v1/campaigns"
