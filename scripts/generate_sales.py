from datetime import datetime, timedelta
import io
import json
import os
import random
import uuid
import boto3
import pandas as pd
import requests

# Настройки подключения (подхватываются из переменных окружения или берутся по умолчанию)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = "raw-data"

CH_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
CH_USER = os.getenv("CLICKHOUSE_USER", "default")
CH_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "clickhouse_pass")
CH_DB = "belarus_fx_dwh"


CATEGORIES = ["Electronics", "Software Licenses", "Cloud Services", "Consulting", "Hardware"]
CURRENCIES = ["BYN", "USD", "EUR", "RUB"]
CURRENCY_WEIGHTS = [0.45, 0.25, 0.15, 0.15]  # Доля каждой валюты в заказах

# Диапазоны сумм для реалистичности (чтобы 100 RUB не равнялись 100 USD)
AMOUNT_RANGES = {
    "BYN": (50.0, 2500.0),
    "USD": (20.0, 800.0),
    "EUR": (20.0, 750.0),
    "RUB": (1500.0, 60000.0),
}


def generate_daily_sales(target_date: str, num_orders: int = 150) -> pd.DataFrame:
    """Генерирует синтетические транзакции за указанную дату (YYYY-MM-DD)."""
    base_dt = datetime.strptime(target_date, "%Y-%m-%d")
    records = []

    for _ in range(num_orders):
        currency = random.choices(CURRENCIES, weights=CURRENCY_WEIGHTS, k=1)[0]
        min_amt, max_amt = AMOUNT_RANGES[currency]
        amount = round(random.uniform(min_amt, max_amt), 2)

        # Случайное время покупки в течение дня
        random_seconds = random.randint(0, 86399)
        tx_ts = (base_dt + timedelta(seconds=random_seconds)).strftime("%Y-%m-%d %H:%M:%S")

        records.append({
            "transaction_id": str(uuid.uuid4()),
            "transaction_ts": tx_ts,
            "store_id": random.randint(1, 5),
            "product_category": random.choice(CATEGORIES),
            "currency": currency,
            "amount": amount,
        })

    return pd.DataFrame(records)


def upload_to_minio_and_ch(df: pd.DataFrame, target_date: str):
    """Сохраняет CSV в MinIO и загружает записи в ClickHouse (bronze_sales)."""
    s3_key = f"sales/{target_date}/sales_{target_date}.csv"
    s3_path = f"s3://{MINIO_BUCKET}/{s3_key}"

    # 1. Запись CSV в MinIO
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )
    s3.put_object(
        Bucket=MINIO_BUCKET,
        Key=s3_key,
        Body=csv_buffer.getvalue().encode("utf-8"),
        ContentType="text/csv",
    )

    # 2. Запись в ClickHouse
    df["_source_file"] = s3_path
    payload = "\n".join(df.to_json(orient="records", lines=True).splitlines()).encode("utf-8")

    ch_url = f"http://{CH_HOST}:{CH_PORT}/"
    params = {"query": f"INSERT INTO {CH_DB}.bronze_sales FORMAT JSONEachRow"}
    auth = (CH_USER, CH_PASSWORD) if CH_PASSWORD else None

    resp = requests.post(ch_url, params=params, data=payload, auth=auth, timeout=15)
    if resp.status_code != 200:
        raise RuntimeError(f"Ошибка вставки в ClickHouse: {resp.text}")

    print(f"[{target_date}] Загружено {len(df)} заказов в MinIO ({s3_key}) и ClickHouse.")


if __name__ == "__main__":
    # Генерируем продажи за 1-4 декабря 2026 (те же даты, что и курсы НБРБ)
    dates = ["2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04"]
    for dt in dates:
        sales_df = generate_daily_sales(dt, num_orders=150)
        upload_to_minio_and_ch(sales_df, dt)
