"""A stand-in advertising API, served over a real socket.

The real one lives in `vuthanhdatt/data-platform-simulators` and is tested
there. What the ingestion side needs to prove is different: that dlt's
`rest_api` source, configured the way `sources/ads_api.py` configures it,
follows the cursor, retries a 429, and asks for the right window on a second
run. All three of those are observable only in the HTTP traffic, so the stub
records every request it is asked for.

It is a real `http.server` rather than a mocked transport on purpose. dlt builds
its own `requests` session with its own urllib3 retry policy, and that policy is
half of what is being tested; a patched `Session.get` would skip it entirely.
"""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

API_KEY = "test-key"


@dataclass
class FakeAdsApi:
    """What to serve, what went wrong, and what was asked for."""

    campaigns: list[dict[str, Any]] = field(default_factory=list)
    #: Daily stats, in the order the API would return them.
    stats: list[dict[str, Any]] = field(default_factory=list)
    #: Answer this many leading requests with 429 before serving anything.
    rate_limit_first: int = 0
    api_key: str | None = API_KEY

    rate_limited: int = 0
    requests_seen: list[tuple[str, dict[str, list[str]]]] = field(default_factory=list)

    def params_for(self, path: str) -> list[dict[str, list[str]]]:
        """Query parameters of every request to one path, in order."""
        return [params for seen_path, params in self.requests_seen if seen_path == path]

    def reset_requests(self) -> None:
        self.requests_seen.clear()
        self.rate_limited = 0


def _page(rows: list[dict[str, Any]], offset: int, limit: int) -> dict[str, Any]:
    window = rows[offset : offset + limit]
    next_offset = offset + len(window)
    has_more = next_offset < len(rows)
    return {
        "data": window,
        "next_cursor": str(next_offset) if has_more else None,
        "has_more": has_more,
    }


class _Handler(BaseHTTPRequestHandler):
    state: FakeAdsApi

    def do_GET(self) -> None:  # BaseHTTPRequestHandler's spelling, not ours
        state = type(self).state
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        state.requests_seen.append((parsed.path, params))

        if state.api_key is not None and self.headers.get("X-API-Key") != state.api_key:
            self._send(401, {"error": {"code": 401, "message": "Invalid X-API-Key."}})
            return

        if state.rate_limited < state.rate_limit_first:
            state.rate_limited += 1
            self.send_response(429)
            self.send_header("Retry-After", "0")
            self.end_headers()
            return

        limit = int(params.get("limit", ["100"])[0])
        offset = int(params.get("cursor", ["0"])[0])

        if parsed.path == "/v1/campaigns":
            since = params.get("updated_since", [""])[0]
            rows = [c for c in state.campaigns if not since or str(c["updated_at"]) >= since]
            self._send(200, _page(rows, offset, limit))
        elif parsed.path == "/v1/insights":
            start = params.get("start_date", [""])[0]
            end = params.get("end_date", [""])[0]
            rows = [
                s
                for s in state.stats
                if (not start or str(s["stat_date"]) >= start)
                and (not end or str(s["stat_date"]) <= end)
            ]
            self._send(200, _page(rows, offset, limit))
        else:
            self._send(404, {"error": {"code": 404, "message": "No such endpoint."}})

    def _send(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args: object) -> None:
        """Keeps the test output readable."""


@contextmanager
def serving(state: FakeAdsApi) -> Iterator[str]:
    """Serves `state` on a free local port; yields its base URL."""
    _Handler.state = state
    server = HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def campaign(campaign_id: str, updated_at: str) -> dict[str, Any]:
    return {
        "campaign_id": campaign_id,
        "name": f"Campaign {campaign_id}",
        "channel": "paid_search",
        "status": "active",
        "daily_budget_usd": 500.0,
        "updated_at": updated_at,
    }


def stat(
    campaign_id: str, stat_date: str, revision: int = 1, spend: float = 100.0
) -> dict[str, Any]:
    return {
        "campaign_id": campaign_id,
        "stat_date": stat_date,
        "revision": revision,
        "spend_usd": spend,
        "impressions": 10_000,
        "clicks": 250,
        "conversions": 12,
    }
