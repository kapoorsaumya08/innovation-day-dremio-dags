"""
Innovation Day demo DAG: operationalizes the Dremio sovereign lakehouse semantic
layer by periodically re-running `innovation_day.revenue_by_city` through
Dremio's REST API (SQL job submission + polling) and logging the result.

Auth: expects a Dremio Personal Access Token in an Airflow Variable named
`dremio_pat` (Admin -> Variables in the Workflows/Airflow UI) -- never hardcode
the token in this file, since DAG code is typically stored in a Git repo.

Dremio REST API v3 flow:
  1. POST {base_url}/api/v3/sql           -> submit the query, get a job id
  2. GET  {base_url}/api/v3/job/{id}      -> poll until jobState is COMPLETED
  3. GET  {base_url}/api/v3/job/{id}/results -> fetch the actual rows
"""
from __future__ import annotations

import time

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.models import Variable

DREMIO_BASE_URL = "https://92238fbc-cba3-486d-8aef-937f19b87bbe.dremio.eu01.onstackit.cloud"
QUERY = "SELECT * FROM innovation_day.revenue_by_city ORDER BY revenue DESC"
POLL_INTERVAL_SECONDS = 2
MAX_POLL_ATTEMPTS = 30


def _auth_headers() -> dict:
    pat = Variable.get("dremio_pat")
    return {"Authorization": f"Bearer {pat}", "Content-Type": "application/json"}


@dag(
    dag_id="revenue_by_city_refresh",
    description="Re-runs the Dremio revenue_by_city semantic view via REST API and logs the result",
    schedule=None,  # manually triggered for the demo; switch to e.g. timedelta(hours=1) once proven
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Berlin"),
    catchup=False,
    tags=["innovation-day", "dremio", "stackit"],
)
def revenue_by_city_refresh():

    @task
    def submit_query() -> str:
        resp = requests.post(
            f"{DREMIO_BASE_URL}/api/v3/sql",
            headers=_auth_headers(),
            json={"sql": QUERY},
            timeout=30,
        )
        resp.raise_for_status()
        job_id = resp.json()["id"]
        print(f"Submitted query, job id: {job_id}")
        return job_id

    @task
    def wait_for_completion(job_id: str) -> str:
        for attempt in range(MAX_POLL_ATTEMPTS):
            resp = requests.get(
                f"{DREMIO_BASE_URL}/api/v3/job/{job_id}",
                headers=_auth_headers(),
                timeout=30,
            )
            resp.raise_for_status()
            state = resp.json()["jobState"]
            print(f"Attempt {attempt + 1}: jobState={state}")
            if state == "COMPLETED":
                return job_id
            if state in ("FAILED", "CANCELLED"):
                raise RuntimeError(f"Dremio job {job_id} ended with state {state}")
            time.sleep(POLL_INTERVAL_SECONDS)
        raise TimeoutError(f"Dremio job {job_id} did not complete in time")

    @task
    def fetch_and_log_results(job_id: str) -> None:
        resp = requests.get(
            f"{DREMIO_BASE_URL}/api/v3/job/{job_id}/results",
            headers=_auth_headers(),
            timeout=30,
        )
        resp.raise_for_status()
        rows = resp.json().get("rows", [])
        print(f"revenue_by_city returned {len(rows)} rows:")
        for row in rows:
            print(row)

    job_id = submit_query()
    completed_job_id = wait_for_completion(job_id)
    fetch_and_log_results(completed_job_id)


revenue_by_city_refresh()
