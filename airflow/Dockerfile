FROM apache/airflow:2.10.2-python3.11

USER root
RUN apt-get update && apt-get install -y git && apt-get clean

USER airflow
RUN pip install --no-cache-dir \
    dbt-core==1.8.7 \
    dbt-clickhouse==1.8.3 \
    boto3==1.35.0 \
    requests==2.32.3 \
    clickhouse-connect==0.8.3
