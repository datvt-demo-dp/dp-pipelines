# data-platform-pipelines

Ingestion tasks and Airflow DAGs for the AWS + Snowflake data
platform.

| Repository | Holds |
| --- | --- |
| [`data-platform-infra`](https://github.com/il-demo-datvt/data-platform-infra) | Terraform for AWS and Snowflake |
| **`data-platform-pipelines`** | this repository: dlt ingestion and Airflow |
| [`data-platform-dbt`](https://github.com/il-demo-datvt/data-platform-dbt) | dbt models, tests and the `dbt-runner` image |
| [`dlt-source-pg-replication`](https://github.com/vuthanhdatt/dlt-source-pg-replication) | the `pg_replication` verified source, packaged |

The last one is deliberately not here. A reader opening this repository should
find a CDC pipeline, a landing zone and a set of DAGs -- not three thousand
lines of vendored source standing in front of them.

## What it does

```
app Postgres ──(logical replication)──┐
                                      ├──► dlt ──► Snowflake LANDING (append-only)
advertising REST API ─────(HTTPS)─────┘                      │
                                                             ▼
                                              data-platform-dbt: SCD2 → marts
```

Two sources, deliberately different in character:

* **Application database** — a product OLTP schema (`users`, `sessions`,
  `events` and four workspace tables) read by **change data capture** over Postgres logical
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

`pg_replication` itself is installed, not vendored. dlt distributes verified
sources by copying them into your project; this one is packaged in
[`dlt-source-pg-replication`](https://github.com/vuthanhdatt/dlt-source-pg-replication)
and pinned to a tag, so its three thousand unmodified lines are a dependency
rather than something to read past.

## There is no CDC setup step

The first `ingest_app_db` run against a fresh database creates the publication
and the replication slot and loads the initial snapshot. There is no
`init-replication` command, no bootstrap DAG and nothing to remember.

That is not only convenience. Postgres exports a consistent snapshot **only at
the moment it creates the slot**, so the run that creates the slot is the only
run that can load what existed beforehand. A separate bootstrap step that
created the slot and discarded its snapshot would leave the landing zone
permanently missing the past, and every run after it would succeed with nothing
to do: a green pipeline over an empty table, with no error anywhere. That is not
hypothetical -- it is what the first local end-to-end run of this platform did.

## Schema evolution

The landing zone runs under this dlt schema contract:

```python
{"tables": "evolve", "columns": "evolve", "data_type": "freeze"}
```

A new column is adopted on the next run with no code change. A new *table* takes
two steps, one automatic and one deliberate:

1. **Ingestion is automatic.** Add the name to `DP_APPDB_TABLES`. The next run
   publishes the table, backfills just that table, and carries on with the change
   stream; nothing else is reloaded. The run waits (up to
   `DP_BACKFILL_OPEN_TRANSACTION_WAIT_SECONDS`, default 300) for transactions that
   were already open when the table was published, and fails rather than read
   around one -- it is safe to repeat. The table needs a primary key, and the
   role needs to own it for `ALTER PUBLICATION`.
2. **Modelling is deliberate.** Add the dbt source entry and a
   `stg_app__<table>.sql` model.

`ingest-app-db --reset` is something else: a true rebuild. It recreates the slot
and *replaces* every CDC landing table with a fresh snapshot, so rows deleted at
the source disappear from landing too. The incremental dbt models keep their old
versions of those keys, so **run `ops_dbt_full_refresh` afterwards**. Run it by
hand, never alongside a scheduled run. If it dies half-way, the next ordinary run
backfills every table again, which leaves a second copy of the rows in landing
(dbt drops identical versions); a later `--reset` clears it.

Removing a table from `DP_APPDB_TABLES` stops it being modelled but not being
published: its landing rows stay and the slot keeps decoding its changes. To stop
that, `ALTER PUBLICATION dp_app_pub DROP TABLE app.<table>` by hand.

A **changed data type** stops the load and raises an alert, because silently
coercing it would corrupt history that cannot be reconstructed.

Try it:

```bash
make up                 # start the local stack
make ingest-app-db      # first load: creates the slot, lands the snapshot
# in the application database: add a column and change a row, e.g.
#   ALTER TABLE app.users ADD COLUMN marketing_opt_in boolean;
#   UPDATE app.users SET marketing_opt_in = true WHERE ...;
make ingest-app-db      # the new column appears
```

Adding the column is the *source system's* business, which is why it happens
there rather than in a DAG in here. Nothing in this repository changes, and that
is the demonstration.

`_dlt_lsn` and `_dlt_deleted_ts` are declared on the initial-snapshot resources
as well as the change stream, so the landing schema is identical from the very
first load — without that, a freshly initialised environment whose first run has
no changes yet produces a table with no `_dlt_lsn`, and every downstream model
that orders by it breaks until the first change happens to arrive.

## Layout

```
src/dataplatform/
  ingestion/
    settings.py          the settings every pipeline shares, from the environment
    destinations.py      Snowflake (key-pair auth)
    landing.py           the append-only guarantee
    pipelines/           one file per pipeline: its settings and its run function
      app_db.py
      ads_api.py
    cli.py               one entry point for every containerised task
    sources/
      app_db_cdc.py      Postgres logical replication
      ads_api.py         dlt rest_api config: cursor, auth, restatement window
  notify.py              Discord notifications
dags/                    Airflow 3 DAGs, asset-scheduled
docker/                  one Dockerfile per image
compose/                 the local stack
scripts/                 DAG check, deploy helpers
tests/                   unit tests
```

## Local development

Everything runs on this machine except Snowflake. Airflow launches each task on
Floci (local AWS), which runs the image you built; the task loads into your own
prefixed schemas in the nonprod database.

```
demo data (by hand) -> Postgres -> Airflow -> Floci ECS -> ingestion:local  -> NONPROD.DAT_DEV_LANDING
                                               -> dbt-runner:local -> NONPROD.DAT_DEV_MARTS
```

```bash
make install                # development virtualenv
make images                 # build the ingestion and dbt images (needs docker buildx)
docker compose -f compose/docker-compose.yml up -d floci
make -C ../data-platform-infra local-apply       # cluster and task definitions, in Floci
make up                     # Postgres, Floci, Airflow, Metabase
# load the application's tables into localhost:55432/appdb by hand
```

Then run `ingest_app_db` at http://localhost:8081;
`transform_dbt` follows by itself. After a code change, `make images` is enough:
the next task uses the new image. One Postgres holds the app data, Airflow's
metadata and Metabase's.

| Service | URL |
| --- | --- |
| Airflow | <http://localhost:8081> (no login locally) |
| Metabase | <http://localhost:3000> |
| Floci (local AWS) | <http://localhost:4566/_floci/ui> |
| Postgres | `postgresql://postgres:postgres@localhost:55432/appdb` |

`make ingest-app-db` and `make ingest-ads` run the same pipelines straight from
your working tree, without an image. The advertising API is one Python file outside
this repository, `interview/seed/ads_api.py`, listening on port 8000.

### Two virtualenvs, on purpose

`make install` builds `.venv` (dlt and the sources); `make dags-venv` builds
`.venv-dags` (Airflow). They are kept apart because when dlt and Airflow share
an environment, dlt registers Airflow's Variable store as a configuration
provider and every dlt config lookup starts querying Airflow's metadata
database. The two images are split the same way, and the Airflow image installs
this package with `--no-deps`, since the DAGs import only
`dataplatform.notify`.

### Pinned versions worth knowing about

* **`dlt-source-pg-replication` is pinned to a git tag**, not to a version on
  an index — it is published nowhere else. `uv.lock` pins the commit as well, so
  the tag moving would not silently change a build.
* **SQLAlchemy is pinned to 2.0**, by that package rather than by this one,
  because it is a fact about that source: it opens its own psycopg2 replication
  connection from the DSN, so the DSN must be a bare `postgresql://` URL — and
  SQLAlchemy must resolve that URL to psycopg2 too. SQLAlchemy 2.1 made psycopg
  v3 the default for it, and the source's type adapters reject a psycopg v3
  connection.

## The DAGs

| DAG | Schedule | Does |
| --- | --- | --- |
| `ingest_app_db` | hourly | CDC into the landing zone; sets replication up on its first run and backfills added tables |
| `ingest_ads_api` | every 6h, paused | campaigns and daily insights; needs an ads API, which no environment runs |
| `transform_dbt` | on the `landing.app_db` asset | `dbt snapshot`, `dbt build`, source freshness |
| `ops_dbt_full_refresh` | manual | rebuilds every incremental model |

Four DAGs, and three of them are the platform. There used to be eight. The
others seeded the simulated source, bootstrapped the replication slot, reset it,
and added a column to demonstrate schema evolution -- all of which are things
done *to* this platform rather than *by* it. The slot now sets itself up, and
the source-system jobs live with the source system. What is left in Airflow is the work.

`transform_dbt` is scheduled on **assets**, not a clock: it starts when
`ingest_app_db` has refreshed its landing zone, so it never races a slow load.
It does not wait for `ingest_ads_api`, which is paused.

Every pipeline step is one container run on Fargate, launched with
`EcsRunTaskOperator(deferrable=True)` — a waiting task releases its worker slot
to the triggerer, so the scheduler stays small. Each step can be reproduced by
hand with the same image and the same command.

Airflow runs each task definition **family's latest ACTIVE revision**, so a
deploy from this repository or from the dbt repository takes effect without
redeploying Airflow.

### Adding a pipeline

1. `sources/<name>.py`: how to read the source.
2. `pipelines/<name>.py`: its settings class and its run function.
3. `cli.py`: its command, and its entry in `PIPELINE_SETTINGS`.
4. `dags/ingest_<name>.py`, with `run_ingestion(pipeline="<name>", ...)`, and its
   asset in `dags/assets.py`.
5. In data-platform-infra, an entry in `modules/environment/pipelines.tf` and one
   in `local/main.tf`. **Merge that first**: it creates the task definition the
   DAG launches and the deploy updates.

## Tests

```bash
make test              # unit tests
make check-dags        # every DAG imports, has tags, an owner and a failure callback
```

Pagination and a retried 429 are asserted on the HTTP traffic, against a stand-in
API served on a real socket, not on a mock of dlt. Nothing tests the CDC load
itself: run `ingest_app_db` locally after changing it.

## CI/CD

```
feature/* ──PR──► nonprod ──(merge: deploy nonprod)──► PR ──► main ──(deploy prod: by hand)
```

CI runs lint, type-check, the unit tests, the DAG
import check, and builds both images. A pull request builds images but never
publishes them. A push publishes to
`ghcr.io/il-demo-datvt/data-platform-pipelines/<name>` tagged `sha-<commit>`
plus the branch, and Trivy results go to code scanning.

That package path matters and was wrong for a while: CI published to
`ghcr.io/il-demo-datvt/data-platform-<name>` while the Terraform in the infra
repository pulled `.../data-platform-pipelines/<name>`. Every task definition
pointed at an image that did not exist, and nothing would have found out until
the first real deploy.

Deploys assume an AWS role through **GitHub OIDC**; there are no long-lived AWS
keys. A deploy saves its image tag in Parameter Store and swaps the image in each
ECS task-definition family. Terraform owns everything else in it, and reads the
saved tag so that an apply keeps the deployed image. Prod is
deployed only by starting its workflow by hand.

### Secrets and variables

| Name | Where | What |
| --- | --- | --- |
| `AWS_DEPLOY_ROLE_ARN` | environment secret | role GitHub OIDC assumes |
| `DISCORD_WEBHOOK_URL` | repository secret | failure notifications |
| `AWS_REGION` | repository variable | defaults to `ap-southeast-2` |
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
[`.env.example`](.env.example), `src/dataplatform/ingestion/settings.py` for the
shared ones and `src/dataplatform/ingestion/pipelines/` for each pipeline's own.
Secrets are injected by the ECS agent from AWS Secrets Manager, never baked into
an image. `dataplatform check-config app-db` prints the resolved configuration with
secrets masked, which is the quickest way to debug a new environment.
