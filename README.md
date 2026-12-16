# data-platform-pipelines

Ingestion tasks, simulated sources and Airflow DAGs for the AWS + Snowflake data
platform.

| Repository | Holds |
| --- | --- |
| [`data-platform-infra`](https://github.com/il-demo-datvt/data-platform-infra) | Terraform for AWS and Snowflake |
| **`data-platform-pipelines`** | this repository: dlt ingestion, mock sources, Airflow |
| [`data-platform-dbt`](https://github.com/il-demo-datvt/data-platform-dbt) | dbt models, tests and the `dbt-runner` image |

## What it does

```
app Postgres ──(logical replication)──┐
                                      ├──► dlt ──► Snowflake LANDING (append-only)
advertising REST API ─────(HTTPS)─────┘                      │
                                                             ▼
                                              data-platform-dbt: SCD2 → marts
```

Two sources, deliberately different in character:

* **Application database** — a product OLTP schema (`users`, `subscriptions`,
  `sessions`, `events`) read by **change data capture** over Postgres logical
  replication. Inserts, updates and hard deletes all reach the landing zone.
  Feeds retention and cohort analysis.
* **Advertising API** — a REST API with API-key auth, cursor pagination, rate
  limiting and restated history. Feeds campaign performance, and joins to the
  application data through `users.acquisition_campaign_id` for CAC and
  retention by acquisition channel.

Both land in an **append-only landing zone**. Nothing is ever updated or deleted
there; the SCD2 history and every mart are derived from it downstream, so the
whole warehouse can be rebuilt from the landing tables alone.

## Why the landing zone is append-only

dlt's `pg_replication` source normally keeps a destination table in step with
the source, using `merge` and `hard_delete`. That is the wrong shape here, and
not by a little:

* a `merge` collapses several changes to the same key **within one run** into
  only the last one;
* a `hard_delete` removes the row entirely, so there is nothing left to close
  an SCD2 validity window against.

Both losses are unrecoverable. `dataplatform.ingestion.landing.load_append_only`
therefore splits dlt's run into extract → normalize → load and rewrites the
schema in between, turning every table append-only and clearing the
`hard_delete` and `dedup_sort` column hints. It touches nothing else: the
`primary_key` and `nullable` hints stay, because rewriting them makes the next
extract look like a column change to the `data_type: freeze` contract.

The vendored copy of `pg_replication` under
`src/dataplatform/ingestion/vendor/` is byte-identical to upstream so it can be
re-synced, and all platform behaviour lives outside it.

### `init-replication` loads the first snapshot, and has to

Postgres exports a consistent snapshot **only at the moment it creates the
replication slot**. An `init-replication` that merely created the slot would
throw that snapshot away, and the failure mode is a quiet one: the next
`ingest-app-db` finds the slot already there, so no snapshot is offered to it,
and the change stream begins at the slot's creation. You get a green run, an
empty landing zone, and no error anywhere. This is not hypothetical -- it is
what the first local end-to-end run did, and why `init-replication` now loads
the snapshot itself. Run it once per environment before the first scheduled CDC
load.

## Schema evolution

The landing zone runs under this dlt schema contract:

```python
{"tables": "evolve", "columns": "evolve", "data_type": "freeze"}
```

A new table or a new column is adopted on the next run with no code change. A
**changed data type** stops the load and raises an alert, because silently
coercing it would corrupt history that cannot be reconstructed.

Try it:

```bash
make up                 # start the local stack
make ingest-app-db      # first load: snapshot + changes
make evolve-schema      # ALTER TABLE app.users ADD COLUMN marketing_opt_in
make ingest-app-db      # the new column appears
make landing            # see it
```

`_dlt_lsn` and `_dlt_deleted_ts` are declared on the initial-snapshot resources
as well as the change stream, so the landing schema is identical from the very
first load — without that, a freshly initialised environment whose first run has
no changes yet produces a table with no `_dlt_lsn`, and every downstream model
that orders by it breaks until the first change happens to arrive.

## Layout

```
src/dataplatform/
  ingestion/
    settings.py          configuration, entirely from the environment
    destinations.py      Snowflake (key-pair auth) or DuckDB, plus S3 staging
    landing.py           the append-only guarantee
    pipelines.py         the two pipelines as plain functions
    cli.py               one entry point for every containerised task
    sources/
      app_db_cdc.py      Postgres logical replication
      ads_api.py         retrying, paginating API client + dlt source
    vendor/pg_replication/   unmodified dlt verified source
  mock_ads_api/          FastAPI stand-in for an ad platform
  seeder/                the simulated application database
  notify.py              Discord notifications
dags/                    Airflow 3 DAGs, asset-scheduled
docker/                  one Dockerfile per image
compose/                 the local stack
scripts/                 DAG check, deploy helpers, landing inspector
tests/                   unit tests and end-to-end tests
```

## Local development

Requires Docker, [`uv`](https://docs.astral.sh/uv/) and Python 3.12.

```bash
make install        # development virtualenv
make up             # Postgres, Floci, mock API, Airflow, Metabase, seeder
make check          # lint, type-check, tests, DAG import check
```

| Service | URL |
| --- | --- |
| Airflow | <http://localhost:8081> (no login locally) |
| Metabase | <http://localhost:3000> |
| Advertising API | <http://localhost:8080/docs> |
| Floci (local AWS) | <http://localhost:4566/_floci/ui> |
| Postgres | `postgresql://postgres:postgres@localhost:55432/appdb` |

Locally the pipelines land into **DuckDB** (`DP_DESTINATION=duckdb`), so the
entire ingestion path — CDC, deletes, schema evolution, pagination, retries — is
exercised with no Snowflake account. Set `DP_DESTINATION=snowflake` and the
`DP_SNOWFLAKE_*` variables to load into a real account. The dbt project is
Snowflake-only and has no DuckDB target.

### Two virtualenvs, on purpose

`make install` builds `.venv` (dlt and the sources); `make dags-venv` builds
`.venv-dags` (Airflow). They are kept apart because when dlt and Airflow share
an environment, dlt registers Airflow's Variable store as a configuration
provider and every dlt config lookup starts querying Airflow's metadata
database. The two images are split the same way, and the Airflow image installs
this package with `--no-deps`, since the DAGs import only
`dataplatform.notify`.

### Pinned versions worth knowing about

* **SQLAlchemy is pinned to 2.0.** `pg_replication` opens its own psycopg2
  replication connection from the DSN, so the DSN must be a bare
  `postgresql://` URL — and SQLAlchemy must resolve that URL to psycopg2 too.
  SQLAlchemy 2.1 made psycopg v3 the default for it, and the source's type
  adapters reject a psycopg v3 connection.
* **The DuckDB file must not be named after the dataset.** DuckDB takes its
  catalog name from the file name, so `landing.duckdb` + dataset `landing`
  makes every qualified reference ambiguous. Hence `warehouse.duckdb`.

## The DAGs

| DAG | Schedule | Does |
| --- | --- | --- |
| `seed_appdb` | every 30 min | generates activity in the simulated source |
| `ingest_app_db` | hourly | CDC into the landing zone |
| `ingest_ads_api` | every 6h | campaigns and daily insights |
| `transform_dbt` | on both landing assets | `dbt snapshot`, `dbt build`, source freshness |
| `ops_init_replication` | manual | creates the publication and slot |
| `ops_reset_replication` | manual | recreates the slot and reloads the snapshot |
| `ops_dbt_full_refresh` | manual | rebuilds every incremental model |
| `ops_schema_evolution_demo` | manual | adds a source column, then lands it |

`transform_dbt` is scheduled on **assets**, not a clock: it starts when both
ingestion DAGs have refreshed their landing zone, so it never races a slow load.

Every pipeline step is one container run on Fargate, launched with
`EcsRunTaskOperator(deferrable=True)` — a waiting task releases its worker slot
to the triggerer, so the scheduler stays small. Each step can be reproduced by
hand with the same image and the same command.

Airflow runs each task definition **family's latest ACTIVE revision**, so a
deploy from this repository or from the dbt repository takes effect without
redeploying Airflow.

## Tests

```bash
make test              # unit tests plus the end-to-end tests that need nothing external
make test-integration  # adds CDC against a live Postgres
make check-dags        # every DAG imports, has tags, an owner and a failure callback
```

The tests that matter most prove the claims this platform makes:

* two updates to one key in a single run both survive
  (`test_every_change_lands_as_its_own_row`);
* a hard delete stays as a row carrying `_dlt_deleted_ts`;
* a new source column is adopted and older rows keep `NULL`;
* `_dlt_lsn` exists from the first load, before any change arrives;
* a restated advertising day lands as an extra row, not an overwrite;
* pagination, 429 with `Retry-After`, 5xx retry and auth failure all behave.

## CI/CD

```
feature/* ──PR──► nonprod ──(merge: deploy nonprod)──► PR ──► main ──(merge: deploy prod)
```

CI runs lint, type-check, the full test suite against a real Postgres, the DAG
import check, and builds all three images. A pull request builds images but
never publishes them. A push publishes to `ghcr.io/il-demo-datvt/` tagged
`sha-<commit>` plus the branch, and Trivy results go to code scanning.

Deploys assume an AWS role through **GitHub OIDC**; there are no long-lived AWS
keys. A deploy only swaps the image in each ECS task-definition family —
Terraform still owns cpu, memory, roles, secrets and logging — so a deploy can
never quietly undo an infrastructure change. `prod` is a GitHub Environment with
a required reviewer.

### Secrets and variables

| Name | Where | What |
| --- | --- | --- |
| `AWS_DEPLOY_ROLE_ARN` | environment secret | role GitHub OIDC assumes |
| `DISCORD_WEBHOOK_URL` | repository secret | failure notifications |
| `AWS_REGION` | repository variable | defaults to `ap-southeast-1` |
| `DOCKERHUB_USERNAME` | repository secret | optional, see below |
| `DOCKERHUB_TOKEN` | repository secret | optional, see below |
| `AIRFLOW_BASE_IMAGE` | repository variable | optional; overrides the Airflow base, for a mirror you control |

The two Docker Hub values are optional and exist for one reason: the Airflow
image's base, `apache/airflow`, is not in Docker Hub's *official* library, so it
is not on the AWS public ECR mirror that every other base image here uses.
Anonymous Hub pulls are rate-limited per IP, GitHub's hosted runners share a
pool of them, and the symptom is a 429 -- or, confusingly, a bare
`401 Unauthorized: incorrect username or password` on an image that needs no
password. A free Docker Hub account's read-only token removes the limit. Without
these secrets the image jobs still build whenever the shared limit has room,
which is most of the time but not all of it.

The other way out, if you would rather not have a Docker Hub account at all, is
to mirror that one tag into a registry you control and point the
`AIRFLOW_BASE_IMAGE` repository variable at it:

```bash
docker pull apache/airflow:3.4.1-python3.12
docker tag apache/airflow:3.4.1-python3.12 ghcr.io/il-demo-datvt/airflow-base:3.4.1-python3.12
docker push ghcr.io/il-demo-datvt/airflow-base:3.4.1-python3.12
gh variable set AIRFLOW_BASE_IMAGE \
  --repo il-demo-datvt/data-platform-pipelines \
  --body ghcr.io/il-demo-datvt/airflow-base:3.4.1-python3.12
```

The push needs a token with `write:packages`, and the package has to be made
visible to the repository (GHCR packages start private to the pusher).

## Configuration

Every setting is an environment variable prefixed `DP_`; see
[`.env.example`](.env.example) and `src/dataplatform/ingestion/settings.py`.
Secrets are injected by the ECS agent from AWS Secrets Manager, never baked into
an image. `dataplatform check-config` prints the resolved configuration with
secrets masked, which is the quickest way to debug a new environment.
