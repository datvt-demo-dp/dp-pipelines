"""Assets that connect the ingestion DAGs to the transformation DAG.

Airflow 3 schedules on assets, so `transform_dbt` starts when the application's
landing zone has been refreshed rather than on a clock guess about how long the
ingestion takes.

These are **named** assets with no URI scheme, deliberately. A
`snowflake://...` URI would be validated by the Snowflake provider's sanitizer,
which requires `account/database/schema/table` -- a single table. None of these
is a single table: `landing.app_db` stands for every replicated table, and
`marts` stands for every mart. Giving them a URI that claims otherwise would be
a lie that the provider is right to reject, and it would put a fictional
lineage edge in front of anyone reading the asset graph.

They are coordination signals between DAGs. A name is what they are.
"""

from __future__ import annotations

from airflow.sdk import Asset

#: Refreshed by `ingest_app_db`: the CDC'd tables in the landing zone.
APP_DB_LANDING = Asset(name="landing.app_db", group="landing")

#: Refreshed by `ingest_ads_api`: campaigns and their daily statistics. Nothing
#: waits for it, because that DAG is paused where there is no API to call.
ADS_API_LANDING = Asset(name="landing.ads_api", group="landing")

#: Refreshed by `transform_dbt`. Anything that reads the marts -- a reverse ETL
#: job, a report, a second dbt project -- can schedule on this instead of
#: guessing when the build finishes.
MARTS = Asset(name="marts", group="marts")
