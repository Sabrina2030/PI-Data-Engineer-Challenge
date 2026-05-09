from __future__ import annotations

import time
import requests
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator


DAG_ID = "dag_etl_unificado_pi_consulting"


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}


def trigger_databricks_job(**context):
    databricks_host = Variable.get("databricks_host").rstrip("/")
    databricks_token = Variable.get("databricks_token")
    databricks_job_id = Variable.get("databricks_job_id")

    bq_project = Variable.get("bq_project", default_var="pi-data-engineering-challenge")
    bq_dataset = Variable.get("bq_dataset", default_var="pi_challenge_etl")
    initial_unificado_gcs_uri = Variable.get("initial_unificado_gcs_uri", default_var="")

    headers = {
        "Authorization": f"Bearer {databricks_token}",
        "Content-Type": "application/json",
    }

    payload = {
        "job_id": int(databricks_job_id),
        "notebook_params": {
            "triggered_by": "airflow",
            "airflow_dag_id": context["dag"].dag_id,
            "airflow_run_id": context["run_id"],
            "bq_project": bq_project,
            "bq_dataset": bq_dataset,
            "secret_scope": "pi-challenge",
            "gcp_secret_key": "gcp-sa-json",
            "initial_unificado_gcs_uri": initial_unificado_gcs_uri,
            "csv_url": "",
        },
    }

    run_response = requests.post(
        f"{databricks_host}/api/2.1/jobs/run-now",
        headers=headers,
        json=payload,
        timeout=60,
    )
    run_response.raise_for_status()

    databricks_run_id = run_response.json()["run_id"]
    print(f"Databricks run_id: {databricks_run_id}")

    while True:
        status_response = requests.get(
            f"{databricks_host}/api/2.1/jobs/runs/get",
            headers=headers,
            params={"run_id": databricks_run_id},
            timeout=60,
        )
        status_response.raise_for_status()

        status_payload = status_response.json()
        state = status_payload.get("state", {})
        life_cycle_state = state.get("life_cycle_state")
        result_state = state.get("result_state")
        state_message = state.get("state_message")

        print(
            f"Databricks status: "
            f"life_cycle_state={life_cycle_state}, "
            f"result_state={result_state}, "
            f"message={state_message}"
        )

        if life_cycle_state in ["TERMINATED", "SKIPPED", "INTERNAL_ERROR"]:
            if result_state == "SUCCESS":
                print("Databricks Job finalizó correctamente.")
                return databricks_run_id

            raise RuntimeError(
                f"Databricks Job falló. "
                f"life_cycle_state={life_cycle_state}, "
                f"result_state={result_state}, "
                f"message={state_message}"
            )

        time.sleep(60)


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description="Orquesta Databricks + BigQuery para PI Consulting Challenge",
    start_date=datetime(2026, 1, 1),
    schedule="0 5 * * 1",
    catchup=False,
    tags=["pi-consulting", "databricks", "bigquery", "etl"],
) as dag:

    run_databricks_etl = PythonOperator(
        task_id="run_databricks_bigquery_etl",
        python_callable=trigger_databricks_job,
    )

    run_databricks_etl