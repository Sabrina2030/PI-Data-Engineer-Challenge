from __future__ import annotations

import csv
import os
from datetime import datetime

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from google.cloud import storage
from google.cloud.sql.connector import Connector, IPTypes


DAG_ID = "dag_bootstrap_unificado_backup"


def export_unificado_to_gcs():
    project_id = Variable.get("bootstrap_project_id")
    instance_name = Variable.get("bootstrap_instance_name")
    database_name = Variable.get("bootstrap_database_name")
    db_password = Variable.get("cloudsql_sqlserver_password")
    output_uri = Variable.get("initial_unificado_output_uri")

    # connectionName: project:region:instance
    instance_connection_name = os.popen(
        f"gcloud sql instances describe {instance_name} "
        f"--project={project_id} "
        f"--format='value(connectionName)'"
    ).read().strip()

    if not instance_connection_name:
        raise RuntimeError("No se pudo obtener connectionName de Cloud SQL.")

    connector = Connector(
        ip_type=IPTypes.PUBLIC,
        refresh_strategy="LAZY",
    )

    conn = connector.connect(
        instance_connection_name,
        "pytds",
        user="sqlserver",
        password=db_password,
        db=database_name,
    )

    output_file = "/tmp/unificado_backup.csv"

    query = """
    SELECT
        [CHROM],
        [POS],
        [ID],
        [REF],
        [ALT],
        [QUAL],
        [FILTER],
        [INFO],
        [FORMAT],
        [MUESTRA],
        [VALOR],
        [ORIGEN],
        [FECHA_COPIA],
        [RESULTADO]
    FROM dbo.Unificado
    """

    columns = [
        "chrom",
        "pos",
        "id",
        "ref",
        "alt",
        "qual",
        "filter",
        "info",
        "format",
        "muestra",
        "valor",
        "origen",
        "fecha_copia",
        "resultado",
    ]

    rows = 0

    try:
        cursor = conn.cursor()
        cursor.execute(query)

        with open(output_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(columns)

            for row in cursor:
                writer.writerow(["" if value is None else value for value in row])
                rows += 1

    finally:
        conn.close()
        connector.close()

    if not output_uri.startswith("gs://"):
        raise ValueError(f"URI inválida: {output_uri}")

    path = output_uri.replace("gs://", "", 1)
    bucket_name, blob_name = path.split("/", 1)

    storage_client = storage.Client(project=project_id)
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    blob.upload_from_filename(output_file, content_type="text/csv")

    Variable.set("initial_unificado_gcs_uri", output_uri)

    print(f"CSV generado localmente: {output_file}")
    print(f"CSV subido a: {output_uri}")
    print(f"Filas exportadas desde dbo.Unificado: {rows}")
    print("Variable initial_unificado_gcs_uri configurada correctamente.")


with DAG(
    dag_id=DAG_ID,
    description="Restaura backup SQL Server, exporta dbo.Unificado a CSV y configura carga inicial para BigQuery",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["pi-consulting", "bootstrap", "cloud-sql", "bigquery"],
) as dag:

    create_cloudsql_instance = BashOperator(
        task_id="create_cloudsql_instance_if_not_exists",
        bash_command=r"""
        set -e

        PROJECT_ID="{{ var.value.bootstrap_project_id }}"
        REGION="{{ var.value.bootstrap_region }}"
        INSTANCE_NAME="{{ var.value.bootstrap_instance_name }}"
        SQLSERVER_PASSWORD="{{ var.value.cloudsql_sqlserver_password }}"

        gcloud config set project "${PROJECT_ID}"

        if gcloud sql instances describe "${INSTANCE_NAME}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
          echo "Cloud SQL instance already exists: ${INSTANCE_NAME}"
        else
          echo "Creating Cloud SQL SQL Server instance: ${INSTANCE_NAME}"

          gcloud sql instances create "${INSTANCE_NAME}" \
            --project="${PROJECT_ID}" \
            --database-version=SQLSERVER_2019_STANDARD \
            --region="${REGION}" \
            --root-password="${SQLSERVER_PASSWORD}" \
            --storage-size=30GB \
            --storage-type=SSD \
            --availability-type=ZONAL \
            --tier=db-custom-2-7680
        fi
        """,
    )

    grant_cloudsql_sa_bucket_access = BashOperator(
        task_id="grant_cloudsql_sa_bucket_access",
        bash_command=r"""
        set -e

        PROJECT_ID="{{ var.value.bootstrap_project_id }}"
        INSTANCE_NAME="{{ var.value.bootstrap_instance_name }}"
        BACKUP_URI="{{ var.value.backup_bak_uri }}"

        BUCKET_NAME=$(echo "${BACKUP_URI}" | sed 's|gs://||' | cut -d '/' -f 1)

        CLOUDSQL_SA=$(gcloud sql instances describe "${INSTANCE_NAME}" \
          --project="${PROJECT_ID}" \
          --format="value(serviceAccountEmailAddress)")

        echo "Cloud SQL service account: ${CLOUDSQL_SA}"
        echo "Granting objectViewer on bucket: ${BUCKET_NAME}"

        gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
          --member="serviceAccount:${CLOUDSQL_SA}" \
          --role="roles/storage.objectViewer" || true
        """,
    )

    import_bak_if_needed = BashOperator(
        task_id="import_bak_if_needed",
        bash_command=r"""
        set -e

        PROJECT_ID="{{ var.value.bootstrap_project_id }}"
        INSTANCE_NAME="{{ var.value.bootstrap_instance_name }}"
        DATABASE_NAME="{{ var.value.bootstrap_database_name }}"
        BACKUP_URI="{{ var.value.backup_bak_uri }}"

        if gcloud sql databases describe "${DATABASE_NAME}" \
          --instance="${INSTANCE_NAME}" \
          --project="${PROJECT_ID}" >/dev/null 2>&1; then
          echo "Database already exists: ${DATABASE_NAME}. Skipping BAK import."
        else
          echo "Importing BAK into database: ${DATABASE_NAME}"

          gcloud sql import bak "${INSTANCE_NAME}" "${BACKUP_URI}" \
            --project="${PROJECT_ID}" \
            --database="${DATABASE_NAME}" \
            --quiet
        fi
        """,
    )

    export_initial_csv = PythonOperator(
        task_id="export_unificado_to_gcs",
        python_callable=export_unificado_to_gcs,
    )

    (
        create_cloudsql_instance
        >> grant_cloudsql_sa_bucket_access
        >> import_bak_if_needed
        >> export_initial_csv
    )