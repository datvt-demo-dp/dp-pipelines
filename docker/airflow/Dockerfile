# Airflow image. Runs the scheduler, the API server, the DAG processor and the
# triggerer -- which component it is depends only on the command.
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12

# Overridable so the base can be pulled from somewhere other than Docker Hub.
# It is the one image here that has to come from Hub -- the AWS public ECR
# mirror carries Docker Hub's *official* library only, `apache/airflow` is not
# in it, and the Airflow project's own GHCR images are CI builds of `main`, not
# releases. Hub rate-limits anonymous pulls per IP and GitHub's runners share a
# pool, so if that bites, mirror this tag into a registry you control and set
# the AIRFLOW_BASE_IMAGE repository variable to it.
ARG AIRFLOW_BASE_IMAGE=apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}
FROM ${AIRFLOW_BASE_IMAGE}

ARG AIRFLOW_VERSION=3.4.1
# Not PYTHON_VERSION: the base image sets that to the full patch version, which
# wins over an ARG and names a constraints file that does not exist.
ARG CONSTRAINTS_PYTHON=3.12

USER root
RUN apt-get update \
    && apt-get install --no-install-recommends -y curl \
    && rm -rf /var/lib/apt/lists/*
USER airflow

# The constraint file is what keeps a provider upgrade from dragging Airflow's
# own pinned dependencies out from under it.
#
# `fab` is not optional here: it supplies the auth manager that gives Airflow
# real accounts. Without it the api-server will not start, and `airflow
# fab-db migrate` -- which creates the `ab_*` and `session` tables -- does not
# exist. The constraint file pins it to 3.12.0 for Airflow 3.4.1.
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${CONSTRAINTS_PYTHON}.txt" \
    "apache-airflow-providers-amazon" \
    "apache-airflow-providers-postgres" \
    "apache-airflow-providers-fab"

# `--no-deps` is deliberate. The DAGs only import `dataplatform.notify`, which
# needs nothing but `requests`. Installing the package's real dependency set
# would pull dlt into this image, and when dlt and Airflow share an environment
# dlt registers Airflow's Variable store as a configuration provider, so every
# dlt config lookup starts querying Airflow's metadata database.
COPY --chown=airflow:root pyproject.toml README.md /opt/dataplatform/
COPY --chown=airflow:root src /opt/dataplatform/src
RUN pip install --no-cache-dir --no-deps /opt/dataplatform

COPY --chown=airflow:root dags/ ${AIRFLOW_HOME}/dags/

ENV PYTHONPATH="${AIRFLOW_HOME}/dags:${PYTHONPATH}" \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True

HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=5 \
    CMD curl -fsS http://localhost:8080/api/v2/monitor/health || exit 1
