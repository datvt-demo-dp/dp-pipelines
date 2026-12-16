"""Advertising-campaign REST API source.

The upstream API behaves like a real ad platform: API-key auth, cursor
pagination, rate limiting with ``Retry-After``, and the occasional 5xx. The
client below handles all of that explicitly rather than relying on a generic
helper, so the retry and pagination behaviour is unit-testable without network
access.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

import dlt
import requests

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT = 30.0
DEFAULT_MAX_ATTEMPTS = 6
MAX_BACKOFF_SECONDS = 60.0
#: Guards against a server that keeps returning the same cursor.
MAX_PAGES = 10_000


class AdsApiError(RuntimeError):
    """A non-retryable API error, or one that outlived its retries."""


class AdsApiAuthError(AdsApiError):
    """The API rejected the API key."""


@dataclass
class Page:
    """One page of a cursor-paginated collection."""

    records: list[dict[str, Any]]
    next_cursor: str | None = None
    has_more: bool = False


@dataclass
class AdsApiClient:
    """Minimal, retrying client for the advertising API."""

    base_url: str
    api_key: str | None = None
    page_size: int = 100
    timeout: float = DEFAULT_TIMEOUT
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    session: requests.Session = field(default_factory=requests.Session)
    sleep: Any = time.sleep

    def __post_init__(self) -> None:
        self.base_url = self.base_url.rstrip("/")

    # -- low level --------------------------------------------------------
    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json", "User-Agent": "data-platform-ingestion/0.1"}
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        return headers

    def request(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """GETs one URL, retrying 429 and 5xx with exponential backoff."""
        url = f"{self.base_url}/{path.lstrip('/')}"
        clean_params = {k: v for k, v in (params or {}).items() if v is not None}
        last_error: Exception | None = None

        for attempt in range(1, self.max_attempts + 1):
            try:
                response = self.session.get(
                    url, params=clean_params, headers=self._headers(), timeout=self.timeout
                )
            except requests.RequestException as exc:
                last_error = exc
                logger.warning("GET %s failed (%s), attempt %s", url, exc, attempt)
            else:
                if response.status_code in (401, 403):
                    raise AdsApiAuthError(
                        f"The advertising API rejected the API key ({response.status_code})."
                    )
                if response.status_code == 429:
                    wait = _retry_after(response, attempt)
                    logger.warning("Rate limited by %s, waiting %.1fs", url, wait)
                    self.sleep(wait)
                    continue
                if response.status_code >= 500:
                    last_error = AdsApiError(f"{url} returned {response.status_code}")
                    logger.warning(
                        "GET %s returned %s, attempt %s", url, response.status_code, attempt
                    )
                elif response.status_code >= 400:
                    raise AdsApiError(
                        f"{url} returned {response.status_code}: {response.text[:300]}"
                    )
                else:
                    return response.json()

            if attempt < self.max_attempts:
                self.sleep(min(2.0 ** (attempt - 1), MAX_BACKOFF_SECONDS))

        raise AdsApiError(f"GET {url} failed after {self.max_attempts} attempts") from last_error

    def paginate(
        self, path: str, params: dict[str, Any] | None = None
    ) -> Iterator[list[dict[str, Any]]]:
        """Yields every page of a cursor-paginated collection."""
        cursor: str | None = None
        seen_cursors: set[str] = set()
        for page_number in range(MAX_PAGES):
            payload = self.request(
                path, {**(params or {}), "limit": self.page_size, "cursor": cursor}
            )
            page = Page(
                records=list(payload.get("data") or []),
                next_cursor=payload.get("next_cursor"),
                has_more=bool(payload.get("has_more")),
            )
            if page.records:
                yield page.records
            if not page.has_more or not page.next_cursor:
                return
            if page.next_cursor in seen_cursors:
                raise AdsApiError(
                    f"The advertising API repeated cursor {page.next_cursor!r} on {path}; "
                    "refusing to loop."
                )
            seen_cursors.add(page.next_cursor)
            cursor = page.next_cursor
            logger.debug("Fetched page %s of %s", page_number + 1, path)
        raise AdsApiError(f"Pagination of {path} exceeded {MAX_PAGES} pages.")


def _retry_after(response: requests.Response, attempt: int) -> float:
    """Seconds to wait after a 429, preferring the server's own hint."""
    header = response.headers.get("Retry-After")
    if header:
        try:
            return min(float(header), MAX_BACKOFF_SECONDS)
        except ValueError:
            pass
    return min(2.0 ** (attempt - 1), MAX_BACKOFF_SECONDS)


def _utc_now() -> datetime:
    return datetime.now(UTC)


#: Cursor defaults for a first run.
EPOCH = "1970-01-01T00:00:00+00:00"
INITIAL_STAT_DATE = "2024-01-01"


@dlt.source(name="ads_api")
def ads_api_source(
    base_url: str,
    api_key: str | None = None,
    page_size: int = 100,
    lookback_days: int = 7,
    client: AdsApiClient | None = None,
) -> Any:
    """dlt source for advertising campaigns and their daily performance.

    Both resources keep their own cursor in dlt's resource state rather than
    using `dlt.sources.incremental`. The incremental helper also *filters* rows
    at or below the stored cursor, which is wrong for two reasons here: the
    landing zone is append-only, so nothing should be silently dropped, and ad
    platforms restate spend and conversions for several days after the fact, so
    `lookback_days` deliberately re-reads days the cursor has already passed.
    Each restatement lands as an additional row and the dbt layer takes the
    latest version per day.
    """
    api = client or AdsApiClient(base_url=base_url, api_key=api_key, page_size=page_size)

    @dlt.resource(name="ads_campaigns", write_disposition="append")
    def campaigns() -> Iterator[list[dict[str, Any]]]:
        """Campaign metadata, fetched by server-side `updated_since` filter."""
        state = dlt.current.resource_state()
        since = state.get("updated_since", EPOCH)
        high_water = since
        for records in api.paginate("/v1/campaigns", {"updated_since": since}):
            for record in records:
                updated_at = str(record.get("updated_at") or "")
                if updated_at > high_water:
                    high_water = updated_at
            yield records
        state["updated_since"] = high_water

    @dlt.resource(name="ads_campaign_daily_stats", write_disposition="append")
    def campaign_daily_stats() -> Iterator[list[dict[str, Any]]]:
        """Daily spend and performance per campaign, with a restatement window."""
        state = dlt.current.resource_state()
        last_date = str(state.get("max_stat_date", INITIAL_STAT_DATE))
        start = date.fromisoformat(last_date) - timedelta(days=lookback_days)
        end = _utc_now().date()
        high_water = last_date
        for records in api.paginate(
            "/v1/insights",
            {"start_date": start.isoformat(), "end_date": end.isoformat()},
        ):
            for record in records:
                stat_date = str(record.get("stat_date") or "")
                if stat_date > high_water:
                    high_water = stat_date
            yield records
        state["max_stat_date"] = high_water

    return campaigns, campaign_daily_stats
