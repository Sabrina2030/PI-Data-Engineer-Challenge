# ============================================================
# PI Data Engineering Challenge
#
# Databricks hace:
# - busca CSV en GCS landing
# - si no existe, intenta descargar desde Azure Blob
# - si descarga desde Azure, guarda copia en GCS
# - completa FECHA_COPIA
# - carga BigQuery
# - conserva histórico
# - reconstruye tabla final deduplicada
# - guarda logs append-only
# ============================================================

import uuid
import csv
import json
import time
import traceback
import requests
import pandas as pd

from io import StringIO
from datetime import datetime, timezone
from typing import Any

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from google.cloud import bigquery
from google.cloud import storage
from google.oauth2 import service_account
from google.api_core.exceptions import NotFound


# ============================================================
# Widgets / parámetros
# ============================================================

dbutils.widgets.text("csv_url", "")
dbutils.widgets.text("csv_gcs_uri", "")
dbutils.widgets.text("landing_bucket", "pi-challenge-etl-sabrina")
dbutils.widgets.text("landing_blob", "pi_challenge/source/nuevas_filas.csv")

dbutils.widgets.text("bq_project", "pi-data-engineering-challenge")
dbutils.widgets.text("bq_dataset", "pi_challenge_etl")

dbutils.widgets.text("secret_scope", "pi-challenge")
dbutils.widgets.text("gcp_secret_key", "gcp-sa-json")

dbutils.widgets.text("triggered_by", "manual")
dbutils.widgets.text("airflow_dag_id", "")
dbutils.widgets.text("airflow_run_id", "")

dbutils.widgets.text("initial_unificado_gcs_uri", "")


DEFAULT_CSV_URL = (
    "https://storagechallengede.blob.core.windows.net/challenge/"
    "nuevas_filas%201.csv?sp=r&st=2026-02-04T14:26:43Z&se=2026-12-31T22:41:43Z"
    "&sv=2024-11-04&sr=b&sig=9%2Fnsh4qSw6E6fDkdEx8QLBH7kKlC4szAv2Z%2F%2BmLLF4A%3D"
)

CSV_URL = dbutils.widgets.get("csv_url") or DEFAULT_CSV_URL
CSV_GCS_URI = dbutils.widgets.get("csv_gcs_uri")
LANDING_BUCKET = dbutils.widgets.get("landing_bucket")
LANDING_BLOB = dbutils.widgets.get("landing_blob")

BQ_PROJECT = dbutils.widgets.get("bq_project")
BQ_DATASET = dbutils.widgets.get("bq_dataset")

SECRET_SCOPE = dbutils.widgets.get("secret_scope")
GCP_SECRET_KEY = dbutils.widgets.get("gcp_secret_key")

TRIGGERED_BY = dbutils.widgets.get("triggered_by")
AIRFLOW_DAG_ID = dbutils.widgets.get("airflow_dag_id")
AIRFLOW_RUN_ID = dbutils.widgets.get("airflow_run_id")

INITIAL_UNIFICADO_GCS_URI = dbutils.widgets.get("initial_unificado_gcs_uri")

RUN_ID = str(uuid.uuid4())
PROCESS_NAME = "etl_unificado_databricks_bigquery"
STARTED_AT = datetime.now(timezone.utc)


# ============================================================
# Columnas y esquemas
# ============================================================

BUSINESS_COLS = [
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

COLUMN_LENGTHS = {
    "chrom": 20,
    "pos": 20,
    "id": 50,
    "ref": 30,
    "alt": 20,
    "qual": 30,
    "filter": 10,
    "info": 700,
    "format": 100,
    "muestra": 20,
    "valor": 100,
    "origen": 900,
    "resultado": 20,
}

BUSINESS_SCHEMA = [
    bigquery.SchemaField("chrom", "STRING"),
    bigquery.SchemaField("pos", "STRING"),
    bigquery.SchemaField("id", "STRING"),
    bigquery.SchemaField("ref", "STRING"),
    bigquery.SchemaField("alt", "STRING"),
    bigquery.SchemaField("qual", "STRING"),
    bigquery.SchemaField("filter", "STRING"),
    bigquery.SchemaField("info", "STRING"),
    bigquery.SchemaField("format", "STRING"),
    bigquery.SchemaField("muestra", "STRING"),
    bigquery.SchemaField("valor", "STRING"),
    bigquery.SchemaField("origen", "STRING"),
    bigquery.SchemaField("fecha_copia", "TIMESTAMP"),
    bigquery.SchemaField("resultado", "STRING"),
]

UNIFICADO_SCHEMA = BUSINESS_SCHEMA + [
    bigquery.SchemaField("source_run_id", "STRING"),
    bigquery.SchemaField("loaded_at", "TIMESTAMP"),
]

HIST_SCHEMA = [
    bigquery.SchemaField("run_id", "STRING"),
    bigquery.SchemaField("source_row_number", "INT64"),
    bigquery.SchemaField("source_file_url", "STRING"),
    bigquery.SchemaField("source_type", "STRING"),
    bigquery.SchemaField("inserted_at", "TIMESTAMP"),
] + BUSINESS_SCHEMA

LOG_SCHEMA = [
    bigquery.SchemaField("run_id", "STRING"),
    bigquery.SchemaField("process_name", "STRING"),
    bigquery.SchemaField("started_at", "TIMESTAMP"),
    bigquery.SchemaField("ended_at", "TIMESTAMP"),
    bigquery.SchemaField("status", "STRING"),
    bigquery.SchemaField("rows_source", "INT64"),
    bigquery.SchemaField("rows_inserted_unificado", "INT64"),
    bigquery.SchemaField("rows_inserted_hist", "INT64"),
    bigquery.SchemaField("rows_final", "INT64"),
    bigquery.SchemaField("duplicated_keys", "INT64"),
    bigquery.SchemaField("error_message", "STRING"),
    bigquery.SchemaField("instance_name", "STRING"),
    bigquery.SchemaField("triggered_by", "STRING"),
    bigquery.SchemaField("airflow_dag_id", "STRING"),
    bigquery.SchemaField("airflow_run_id", "STRING"),
    bigquery.SchemaField("created_at", "TIMESTAMP"),
]


# ============================================================
# Clientes GCP
# ============================================================

def get_credentials():
    sa_json = dbutils.secrets.get(SECRET_SCOPE, GCP_SECRET_KEY)
    info = json.loads(sa_json)
    return service_account.Credentials.from_service_account_info(info)


credentials = get_credentials()


def get_bq_client() -> bigquery.Client:
    return bigquery.Client(
        project=BQ_PROJECT,
        credentials=credentials,
    )


def get_storage_client() -> storage.Client:
    return storage.Client(
        project=BQ_PROJECT,
        credentials=credentials,
    )


client = get_bq_client()
storage_client = get_storage_client()


# ============================================================
# Helpers BigQuery
# ============================================================

def table_id(table_name: str) -> str:
    return f"{BQ_PROJECT}.{BQ_DATASET}.{table_name}"


def qtable(table_name: str) -> str:
    return f"`{table_id(table_name)}`"


def qcols(cols: list[str]) -> str:
    return ", ".join([f"`{c}`" for c in cols])


def create_table_if_not_exists(
    table_name: str,
    schema: list[bigquery.SchemaField],
):
    full_table_id = table_id(table_name)

    try:
        client.get_table(full_table_id)
        print(f"Tabla existente: {full_table_id}")
    except NotFound:
        table = bigquery.Table(full_table_id, schema=schema)
        client.create_table(table)
        print(f"Tabla creada: {full_table_id}")


def ensure_dataset_and_tables():
    dataset_id = f"{BQ_PROJECT}.{BQ_DATASET}"

    try:
        client.get_dataset(dataset_id)
        print(f"Dataset existente: {dataset_id}")
    except NotFound:
        dataset = bigquery.Dataset(dataset_id)
        dataset.location = "US"
        client.create_dataset(dataset)
        print(f"Dataset creado: {dataset_id}")

    create_table_if_not_exists("unificado", UNIFICADO_SCHEMA)
    create_table_if_not_exists("unificado_hist", HIST_SCHEMA)
    create_table_if_not_exists("unificado_final", HIST_SCHEMA)
    create_table_if_not_exists("etl_run_log", LOG_SCHEMA)


def scalar_query(sql: str) -> Any:
    rows = list(client.query(sql).result())
    if not rows:
        return None
    return rows[0][0]


def load_dataframe_to_bq(
    df: pd.DataFrame,
    table_name: str,
    schema: list[bigquery.SchemaField],
    write_disposition: str = "WRITE_APPEND",
) -> int:
    if df.empty:
        return 0

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=write_disposition,
    )

    load_job = client.load_table_from_dataframe(
        df,
        table_id(table_name),
        job_config=job_config,
    )
    load_job.result()

    return len(df)


# ============================================================
# Helpers GCS
# ============================================================

def parse_gcs_uri(gcs_uri: str) -> tuple[str, str]:
    if not gcs_uri.startswith("gs://"):
        raise ValueError(f"URI inválida: {gcs_uri}")

    path = gcs_uri.replace("gs://", "", 1)
    bucket_name, blob_name = path.split("/", 1)

    return bucket_name, blob_name


def read_text_from_gcs_uri(gcs_uri: str) -> str:
    bucket_name, blob_name = parse_gcs_uri(gcs_uri)

    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    print(f"Leyendo CSV desde GCS: {gcs_uri}")

    return blob.download_as_text(encoding="utf-8-sig")


def upload_text_to_gcs(
    text: str,
    bucket_name: str,
    blob_name: str,
) -> str:
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    blob.upload_from_string(
        text,
        content_type="text/csv",
    )

    gcs_uri = f"gs://{bucket_name}/{blob_name}"
    print(f"CSV copiado a GCS landing: {gcs_uri}")

    return gcs_uri


def gcs_blob_exists(gcs_uri: str) -> bool:
    bucket_name, blob_name = parse_gcs_uri(gcs_uri)

    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(blob_name)

    exists = blob.exists()
    print(f"Existe en GCS {gcs_uri}: {exists}")

    return exists


# ============================================================
# Logs append-only
# ============================================================

def append_log_row(
    status: str,
    rows_source: int | None = None,
    rows_inserted_unificado: int | None = None,
    rows_inserted_hist: int | None = None,
    rows_final: int | None = None,
    duplicated_keys: int | None = None,
    error_message: str | None = None,
):
    now = datetime.now(timezone.utc)

    row = {
        "run_id": RUN_ID,
        "process_name": PROCESS_NAME,
        "started_at": STARTED_AT,
        "ended_at": None if status == "RUNNING" else now,
        "status": status,
        "rows_source": rows_source,
        "rows_inserted_unificado": rows_inserted_unificado,
        "rows_inserted_hist": rows_inserted_hist,
        "rows_final": rows_final,
        "duplicated_keys": duplicated_keys,
        "error_message": error_message[:4000] if error_message else None,
        "instance_name": f"{BQ_PROJECT}.{BQ_DATASET}",
        "triggered_by": TRIGGERED_BY,
        "airflow_dag_id": AIRFLOW_DAG_ID,
        "airflow_run_id": AIRFLOW_RUN_ID,
        "created_at": now,
    }

    df_log = pd.DataFrame([row])

    load_dataframe_to_bq(
        df=df_log,
        table_name="etl_run_log",
        schema=LOG_SCHEMA,
        write_disposition="WRITE_APPEND",
    )


def insert_running_log():
    append_log_row(status="RUNNING")


def update_log_success(
    rows_source: int,
    rows_inserted_unificado: int,
    rows_inserted_hist: int,
    rows_final: int,
    duplicated_keys: int,
):
    append_log_row(
        status="SUCCESS",
        rows_source=rows_source,
        rows_inserted_unificado=rows_inserted_unificado,
        rows_inserted_hist=rows_inserted_hist,
        rows_final=rows_final,
        duplicated_keys=duplicated_keys,
    )


def update_log_failed(error_message: str):
    append_log_row(
        status="FAILED",
        error_message=error_message,
    )


# ============================================================
# Descarga HTTP con retry
# ============================================================

def build_retry_session() -> requests.Session:
    retry_strategy = Retry(
        total=5,
        connect=5,
        read=5,
        backoff_factor=3,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        raise_on_status=False,
    )

    adapter = HTTPAdapter(max_retries=retry_strategy)

    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    return session


def http_get_with_retry(url: str) -> requests.Response:
    session = build_retry_session()

    headers = {
        "User-Agent": "Mozilla/5.0 Databricks ETL Client",
        "Accept": "text/csv,*/*",
        "Connection": "close",
    }

    last_error = None

    for attempt in range(1, 6):
        try:
            print(f"Descargando CSV desde Azure. Intento {attempt}/5...")

            response = session.get(
                url,
                headers=headers,
                timeout=(30, 180),
            )

            response.raise_for_status()

            print("CSV descargado correctamente desde Azure.")
            return response

        except Exception as error:
            last_error = error
            print(f"Error descargando CSV en intento {attempt}: {error}")
            time.sleep(attempt * 5)

    raise RuntimeError(
        f"No se pudo descargar el CSV luego de 5 intentos: {last_error}"
    )


# ============================================================
# Normalización
# ============================================================

def clean_string(value: Any, max_len: int | None = None):
    if value is None or pd.isna(value):
        return None

    value = str(value).strip()

    if value == "":
        return None

    if max_len:
        value = value[:max_len]

    return value


def normalize_business_dataframe(
    df: pd.DataFrame,
    force_fecha_copia: bool,
) -> pd.DataFrame:
    df = df.copy()

    df.columns = [str(c).strip().lower() for c in df.columns]

    for col in BUSINESS_COLS:
        if col not in df.columns:
            df[col] = None

    df = df[BUSINESS_COLS]

    for col, max_len in COLUMN_LENGTHS.items():
        df[col] = df[col].apply(lambda x: clean_string(x, max_len))

    if force_fecha_copia:
        df["fecha_copia"] = pd.Timestamp(datetime.now(timezone.utc))
    else:
        df["fecha_copia"] = pd.to_datetime(
            df["fecha_copia"],
            errors="coerce",
            utc=True,
        )

    return df


def download_weekly_csv() -> pd.DataFrame:
    landing_gcs_uri = CSV_GCS_URI or f"gs://{LANDING_BUCKET}/{LANDING_BLOB}"

    if gcs_blob_exists(landing_gcs_uri):
        print("Archivo encontrado en GCS landing.")
        csv_text = read_text_from_gcs_uri(landing_gcs_uri)
        source_used = landing_gcs_uri
    else:
        print("Archivo no encontrado en GCS landing.")
        print("Intentando descargar desde Azure Blob...")

        response = http_get_with_retry(CSV_URL)
        csv_text = response.content.decode("utf-8-sig")

        source_used = upload_text_to_gcs(
            text=csv_text,
            bucket_name=LANDING_BUCKET,
            blob_name=LANDING_BLOB,
        )

    try:
        sample = csv_text[:5000]
        dialect = csv.Sniffer().sniff(
            sample,
            delimiters=[",", ";", "\t", "|"],
        )
        separator = dialect.delimiter
    except Exception:
        separator = ","

    print(f"Fuente CSV utilizada: {source_used}")
    print(f"Separador detectado: {separator}")

    df_raw = pd.read_csv(
        StringIO(csv_text),
        sep=separator,
        dtype=str,
        keep_default_na=False,
    )

    return normalize_business_dataframe(
        df_raw,
        force_fecha_copia=True,
    )


def add_metadata(
    df_business: pd.DataFrame,
    source_file_url: str,
    source_type: str,
    run_id: str,
) -> pd.DataFrame:
    df_hist = df_business.copy()

    df_hist.insert(0, "inserted_at", pd.Timestamp(datetime.now(timezone.utc)))
    df_hist.insert(0, "source_type", source_type)
    df_hist.insert(0, "source_file_url", source_file_url)
    df_hist.insert(0, "source_row_number", range(1, len(df_hist) + 1))
    df_hist.insert(0, "run_id", run_id)

    return df_hist


def build_unificado_dataframe(
    df_business: pd.DataFrame,
    run_id: str,
) -> pd.DataFrame:
    df_unificado = df_business.copy()
    df_unificado["source_run_id"] = run_id
    df_unificado["loaded_at"] = pd.Timestamp(datetime.now(timezone.utc))

    return df_unificado


# ============================================================
# Carga inicial del backup exportado
# ============================================================

def load_initial_backup_if_needed() -> tuple[int, int]:
    existing = scalar_query(f"""
        SELECT COUNT(*)
        FROM {qtable("unificado_hist")}
        WHERE run_id = 'initial-load'
    """)

    if existing and int(existing) > 0:
        print("Carga inicial ya existe en BigQuery.")
        return 0, 0

    if not INITIAL_UNIFICADO_GCS_URI:
        print("No se informó initial_unificado_gcs_uri. Se omite carga inicial.")
        return 0, 0

    tmp_table = f"initial_backup_tmp_{RUN_ID.replace('-', '_')}"

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        schema=BUSINESS_SCHEMA,
        write_disposition="WRITE_TRUNCATE",
    )

    load_job = client.load_table_from_uri(
        INITIAL_UNIFICADO_GCS_URI,
        table_id(tmp_table),
        job_config=job_config,
    )
    load_job.result()

    business_cols_sql = qcols(BUSINESS_COLS)

    client.query(f"""
        INSERT INTO {qtable("unificado")} (
            {business_cols_sql},
            source_run_id,
            loaded_at
        )
        SELECT
            {business_cols_sql},
            'initial-load' AS source_run_id,
            CURRENT_TIMESTAMP() AS loaded_at
        FROM {qtable(tmp_table)}
    """).result()

    client.query(
        f"""
        INSERT INTO {qtable("unificado_hist")} (
            run_id,
            source_row_number,
            source_file_url,
            source_type,
            inserted_at,
            {business_cols_sql}
        )
        SELECT
            'initial-load' AS run_id,
            ROW_NUMBER() OVER() AS source_row_number,
            @source_file_url AS source_file_url,
            'backup' AS source_type,
            CURRENT_TIMESTAMP() AS inserted_at,
            {business_cols_sql}
        FROM {qtable(tmp_table)}
        """,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "source_file_url",
                    "STRING",
                    INITIAL_UNIFICADO_GCS_URI,
                )
            ]
        ),
    ).result()

    rows_initial = scalar_query(f"""
        SELECT COUNT(*)
        FROM {qtable("unificado_hist")}
        WHERE run_id = 'initial-load'
    """)

    client.delete_table(table_id(tmp_table), not_found_ok=True)

    print(f"Carga inicial insertada desde backup exportado: {rows_initial}")

    return int(rows_initial), int(rows_initial)


# ============================================================
# Carga semanal CSV
# ============================================================

def load_weekly_csv_to_bigquery() -> tuple[int, int, int]:
    df_business = download_weekly_csv()

    landing_gcs_uri = CSV_GCS_URI or f"gs://{LANDING_BUCKET}/{LANDING_BLOB}"

    df_unificado = build_unificado_dataframe(
        df_business=df_business,
        run_id=RUN_ID,
    )

    df_hist = add_metadata(
        df_business=df_business,
        source_file_url=landing_gcs_uri,
        source_type="csv",
        run_id=RUN_ID,
    )

    rows_unificado = load_dataframe_to_bq(
        df=df_unificado,
        table_name="unificado",
        schema=UNIFICADO_SCHEMA,
        write_disposition="WRITE_APPEND",
    )

    rows_hist = load_dataframe_to_bq(
        df=df_hist,
        table_name="unificado_hist",
        schema=HIST_SCHEMA,
        write_disposition="WRITE_APPEND",
    )

    return len(df_business), rows_unificado, rows_hist


# ============================================================
# Deduplicación y validación
# ============================================================

def rebuild_final_table():
    client.query(f"""
    CREATE OR REPLACE TABLE {qtable("unificado_final")} AS
    SELECT * EXCEPT(rn)
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY id, muestra, resultado
                ORDER BY
                    fecha_copia DESC NULLS LAST,
                    inserted_at DESC,
                    run_id DESC,
                    source_row_number DESC
            ) AS rn
        FROM {qtable("unificado_hist")}
    )
    WHERE rn = 1
    """).result()


def get_final_metrics() -> tuple[int, int]:
    rows_final = scalar_query(f"""
        SELECT COUNT(*)
        FROM {qtable("unificado_final")}
    """)

    duplicated_keys = scalar_query(f"""
        SELECT COUNT(*)
        FROM (
            SELECT id, muestra, resultado
            FROM {qtable("unificado_hist")}
            GROUP BY id, muestra, resultado
            HAVING COUNT(*) > 1
        )
    """)

    duplicated_final = scalar_query(f"""
        SELECT COUNT(*)
        FROM (
            SELECT id, muestra, resultado
            FROM {qtable("unificado_final")}
            GROUP BY id, muestra, resultado
            HAVING COUNT(*) > 1
        )
    """)

    if int(duplicated_final) > 0:
        raise RuntimeError(
            f"unificado_final tiene duplicados: {duplicated_final}"
        )

    return int(rows_final), int(duplicated_keys)


# ============================================================
# Ejecución principal
# ============================================================

print(f"RUN_ID: {RUN_ID}")
print(f"Proceso: {PROCESS_NAME}")
print(f"Trigger: {TRIGGERED_BY}")
print(f"Airflow DAG: {AIRFLOW_DAG_ID}")
print(f"Airflow Run: {AIRFLOW_RUN_ID}")
print(f"BigQuery destino: {BQ_PROJECT}.{BQ_DATASET}")
print(f"CSV_GCS_URI: {CSV_GCS_URI}")
print(f"LANDING_BUCKET: {LANDING_BUCKET}")
print(f"LANDING_BLOB: {LANDING_BLOB}")

rows_source = 0
rows_inserted_unificado = 0
rows_inserted_hist = 0
rows_final = 0
duplicated_keys = 0

try:
    ensure_dataset_and_tables()
    insert_running_log()

    initial_unificado, initial_hist = load_initial_backup_if_needed()

    (
        rows_source,
        rows_inserted_unificado,
        rows_inserted_hist,
    ) = load_weekly_csv_to_bigquery()

    rows_inserted_unificado += initial_unificado
    rows_inserted_hist += initial_hist

    rebuild_final_table()

    rows_final, duplicated_keys = get_final_metrics()

    update_log_success(
        rows_source=rows_source,
        rows_inserted_unificado=rows_inserted_unificado,
        rows_inserted_hist=rows_inserted_hist,
        rows_final=rows_final,
        duplicated_keys=duplicated_keys,
    )

    print("ETL BigQuery finalizado correctamente.")
    print(f"Filas CSV leídas: {rows_source}")
    print(f"Filas insertadas en unificado: {rows_inserted_unificado}")
    print(f"Filas insertadas en unificado_hist: {rows_inserted_hist}")
    print(f"Filas finales deduplicadas: {rows_final}")
    print(f"Claves duplicadas detectadas en histórico: {duplicated_keys}")

except Exception:
    error = traceback.format_exc()
    print(error)

    try:
        update_log_failed(error)
    except Exception as log_error:
        print("No se pudo actualizar el log de error.")
        print(log_error)

    raise