from datetime import datetime, timedelta
import json
import os
import boto3
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator


# Настройки подключения из переменных окружения (.env / docker-compose.yml)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = "raw-data"

CH_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
CH_USER = os.getenv("CLICKHOUSE_USER", "default")
CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse_pass")
CH_DB = "belarus_fx_dwh"


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )


def extract_nbrb_to_minio(**context):
    """Забирает курсы валют НБРБ на дату запуска DAG (ds) и сохраняет сырой JSON в MinIO."""
    execution_date = context["ds"]  # Формат YYYY-MM-DD
    base_url = "https://api." + "nbrb.by" + "/exrates/rates"
    params = {"ondate": execution_date, "periodicity": 0}

    response = requests.get(base_url, params=params, timeout=15)
    response.raise_for_status()
    data = response.json()

    if not data:
        raise ValueError(f"API НБРБ вернуло пустой список на дату {execution_date}")

    s3_key = f"nbrb_rates/{execution_date}/rates.json"
    s3 = get_s3_client()
    s3.put_object(
        Bucket=MINIO_BUCKET,
        Key=s3_key,
        Body=json.dumps(data, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Успешно сохранено {len(data)} курсов в s3://{MINIO_BUCKET}/{s3_key}")
    return s3_key


def load_minio_to_clickhouse(**context):
    """Читает сырой JSON из MinIO и загружает записи в ClickHouse (bronze_nbrb_rates)."""
    ti = context["ti"]
    s3_key = ti.xcom_pull(task_ids="extract_nbrb_to_minio")

    s3 = get_s3_client()
    obj = s3.get_object(Bucket=MINIO_BUCKET, Key=s3_key)
    rates = json.loads(obj["Body"].read().decode("utf-8"))

    rows_ndjson = []
    for item in rates:
        row = {
            "cur_id": item["Cur_ID"],
            "rate_date": item["Date"][:10],  # Берем только YYYY-MM-DD из '2026-12-05T00:00:00'
            "cur_abbreviation": item["Cur_Abbreviation"],
            "cur_scale": item["Cur_Scale"],
            "cur_name": item["Cur_Name"],
            "cur_official_rate": item["Cur_OfficialRate"],
            "_source_file": f"s3://{MINIO_BUCKET}/{s3_key}",
        }
        rows_ndjson.append(json.dumps(row, ensure_ascii=False))

    payload = "\n".join(rows_ndjson).encode("utf-8")

    ch_url = f"http://{CH_HOST}:{CH_PORT}/"
    params = {
        "query": f"INSERT INTO {CH_DB}.bronze_nbrb_rates FORMAT JSONEachRow"
    }
    auth = (CH_USER, CH_PASSWORD) if CH_PASSWORD else None

    resp = requests.post(ch_url, params=params, data=payload, auth=auth, timeout=15)
    if resp.status_code != 200:
        raise RuntimeError(f"Ошибка вставки в ClickHouse: {resp.text}")

    print(f"Загружено {len(rows_ndjson)} строк в {CH_DB}.bronze_nbrb_rates")


default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="nbrb_rates_to_bronze",
    default_args=default_args,
    description="Ежедневная выгрузка курсов валют НБРБ в MinIO и ClickHouse (Bronze)",
    schedule_interval="0 10 * * *",  # Запуск каждый день в 10:00
    start_date=datetime(2026, 12, 1),
    catchup=True,  # Позволит автоматически догрузить историю начиная с start_date
    tags=["bronze", "nbrb", "fx"],
) as dag:

    task_extract = PythonOperator(
        task_id="extract_nbrb_to_minio",
        python_callable=extract_nbrb_to_minio,
    )

    task_load = PythonOperator(
        task_id="load_minio_to_clickhouse",
        python_callable=load_minio_to_clickhouse,
    )

    dbt_env = {
        **os.environ,
        "CLICKHOUSE_HOST": CH_HOST,
        "CLICKHOUSE_USER": CH_USER,
        "CLICKHOUSE_PASSWORD": CH_PASSWORD,
    }

    task_dbt_run = BashOperator(
        task_id="dbt_run_models",
        bash_command="cd /opt/airflow/dbt_project && dbt run --profiles-dir .",
        env=dbt_env,
    )

    task_dbt_test = BashOperator(
        task_id="dbt_test_models",
        bash_command="cd /opt/airflow/dbt_project && dbt test --profiles-dir .",
        env=dbt_env,
    )


    task_extract >> task_load >> task_dbt_run >> task_dbt_test

