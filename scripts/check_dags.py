#!/usr/bin/env python3
"""Fails if any DAG in `dags/` cannot be imported, or if ids collide.

Catches the whole class of mistakes that otherwise only surface as a red banner
in the Airflow UI after a deploy: a bad import, a typo in an operator argument,
two DAGs sharing an id, a task with no owner.
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

# Overridable so the same script can run *inside* the Airflow image, where the
# DAGs live at /opt/airflow/dags and this file is mounted elsewhere. The
# virtualenv check can only approximate the image's provider set, and the
# provider set changes how DAGs parse, so running both is the point.
DAGS_DIR = Path(os.environ.get("DP_DAGS_DIR") or REPO_ROOT / "dags")


def main() -> int:
    os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-check-"))
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(DAGS_DIR))
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    # DAG modules import their siblings (`common`, `assets`) the same way the
    # scheduler does, by having the DAGs folder on the path.
    sys.path.insert(0, str(DAGS_DIR))

    from airflow.dag_processing.dagbag import DagBag

    dag_bag = DagBag(dag_folder=str(DAGS_DIR), safe_mode=False, bundle_path=DAGS_DIR)

    if dag_bag.import_errors:
        print("DAG import errors:", file=sys.stderr)
        for filename, error in dag_bag.import_errors.items():
            print(f"\n--- {filename} ---\n{error}", file=sys.stderr)
        return 1

    if not dag_bag.dags:
        print("No DAGs were found in dags/.", file=sys.stderr)
        return 1

    problems: list[str] = []
    for dag_id, dag in sorted(dag_bag.dags.items()):
        if not dag.tags:
            problems.append(f"{dag_id}: has no tags")
        if not dag.tasks:
            problems.append(f"{dag_id}: has no tasks")
        for task in dag.tasks:
            if not task.owner or task.owner == "airflow":
                problems.append(f"{dag_id}.{task.task_id}: owner is not set")
            if task.on_failure_callback in (None, []):
                problems.append(f"{dag_id}.{task.task_id}: has no on_failure_callback")

    if problems:
        print("DAG conventions not met:", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1

    print(f"{len(dag_bag.dags)} DAG(s) imported cleanly:")
    for dag_id, dag in sorted(dag_bag.dags.items()):
        timetable = dag.timetable
        schedule = getattr(timetable, "description", None) or type(timetable).__name__
        print(f"  {dag_id:28} tasks={len(dag.tasks):2}  schedule={schedule}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
