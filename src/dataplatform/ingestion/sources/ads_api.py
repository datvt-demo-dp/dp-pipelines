"""Advertising-campaign REST API source.

The upstream API behaves like a real ad platform: API-key auth, opaque cursor
pagination, rate limiting with `Retry-After`, the occasional 5xx, and -- the
behaviour that shapes everything downstream -- *restatement*: recent days are
revised, so the same `stat_date` comes back more than once over time with a
higher `revision`.

dlt's own `rest_api` source handles all of the first four. Its REST client
retries 429 and every 5xx by default (`DEFAULT_RETRY_STATUS`) and honours
`Retry-After` (`respect_retry_after_header=True`), and
`JSONResponseCursorPaginator` follows exactly this API's
`{"data": …, "next_cursor": …, "has_more": …}` envelope. A hand-written client
here would be a second, worse copy of code dlt already ships and tests.

The two settings that are *not* defaults are the ones restatement forces, and
they are worth reading carefully because they look like mistakes:

`primary_key: ()` disables dlt's boundary de-duplication. The landing zone is
append-only -- it is the immutable record every downstream model is derived
from -- so a restated day must land as an *additional* row carrying its new
`revision`, not replace the row before it. With de-duplication on, dlt would
drop the restatement and the history would quietly be wrong.

`lag` on the daily-stats cursor re-reads `ads_api_lookback_days` of history that
the cursor has already passed. Without it the incremental filter would reject
every restatement for a day it has already seen, which is the same loss by
another route. dlt applies lag in *days* for a date-shaped cursor and preserves
the string format, so a `"2024-01-01"`-shaped `stat_date` lags by whole days.

There is deliberately no `end_param`. dlt deactivates `lag` as soon as an end
value is set, and the API already defaults `end_date` to today.
"""

from __future__ import annotations

import logging
from typing import Any

import requests
from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import ClientConfig

logger = logging.getLogger(__name__)

#: Cursor defaults for a first run.
EPOCH = "1970-01-01T00:00:00+00:00"
INITIAL_STAT_DATE = "2024-01-01"

#: dlt's own default page cap for this API is 100; it accepts up to 250.
DEFAULT_PAGE_SIZE = 100


def ads_api_source(
    base_url: str,
    api_key: str | None = None,
    page_size: int = DEFAULT_PAGE_SIZE,
    lookback_days: int = 7,
    session: requests.Session | None = None,
) -> Any:
    """dlt source for advertising campaigns and their daily performance.

    `session` exists for the tests, which serve the API from a local socket so
    pagination, the 429 retry and the lag window are all exercised against real
    HTTP rather than against a mock of dlt.
    """
    client: ClientConfig = {
        "base_url": base_url.rstrip("/"),
        "headers": {"User-Agent": "data-platform-ingestion/0.1"},
        "paginator": JSONResponseCursorPaginator(
            cursor_path="next_cursor",
            cursor_param="cursor",
            has_more_path="has_more",
        ),
    }
    if api_key:
        client["auth"] = {
            "type": "api_key",
            "name": "X-API-Key",
            "api_key": api_key,
            "location": "header",
        }
    if session is not None:
        client["session"] = session

    return rest_api_source(
        {
            "client": client,
            "resource_defaults": {
                "write_disposition": "append",
                # See the module docstring: the landing zone keeps every version
                # of a day, so nothing may be de-duplicated away.
                "primary_key": [],
                "endpoint": {
                    "data_selector": "data",
                    "params": {"limit": page_size},
                },
            },
            "resources": [
                {
                    "name": "ads_campaigns",
                    "endpoint": {
                        "path": "v1/campaigns",
                        "incremental": {
                            "cursor_path": "updated_at",
                            "initial_value": EPOCH,
                            "start_param": "updated_since",
                            "primary_key": [],
                        },
                    },
                },
                {
                    "name": "ads_campaign_daily_stats",
                    "endpoint": {
                        "path": "v1/insights",
                        "incremental": {
                            "cursor_path": "stat_date",
                            "initial_value": INITIAL_STAT_DATE,
                            "start_param": "start_date",
                            # In days, because the cursor is a date. This is the
                            # restatement window.
                            "lag": lookback_days,
                            "primary_key": [],
                        },
                    },
                },
            ],
        },
        name="ads_api",
    )
