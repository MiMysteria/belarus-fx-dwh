# Belarus FX & Sales Analytics DWH

End-to-end Data Engineering проект по сбору официальных курсов валют Национального банка Республики Беларусь (НБРБ), генерации мультивалютных продаж и построению аналитического хранилища по архитектуре **Medallion (Bronze → Silver → Gold)**.

## Архитектура и поток данных

```text
[API НБРБ (nbrb.by)] ──┐
                       ├──► [Apache Airflow] ──► [MinIO (S3 Data Lake)] ──► [ClickHouse (Bronze)]
[Генератор продаж] ────┘                                                           │
                                                                                   ▼
                                          [Metabase (BI Dashboard)] ◄── [dbt (Silver & Gold + Tests)]
```

### Стек технологий
* **Оркестрация:** Apache Airflow 2.x (ежедневный EL-пайплайн с поддержкой Backfill и запуском dbt)
* **Data Lake (S3):** MinIO (хранение сырых слепков JSON и CSV)
* **DWH:** ClickHouse 24.8 (`ReplacingMergeTree` для идемпотентности загрузки)
* **Трансформации и Data Quality:** dbt-clickhouse (моделирование слоёв Silver/Gold и автоматические тесты `unique` / `not_null`)
* **BI и визуализация:** Metabase
* **Инфраструктура:** Docker & Docker Compose

## Структура проекта
```text
belarus-fx-dwh/
├── airflow/
│   ├── dags/               # DAG ежедневной выгрузки курсов НБРБ и запуска dbt
│   ├── logs/               # Логи выполнения задач
│   ├── plugins/            # Кастомные плагины
│   └── Dockerfile          # Образ Airflow с dbt-clickhouse и boto3
├── dbt_project/
│   └── models/
│       ├── silver/         # Очистка, дедупликация (FINAL), приведение масштаба валют к 1 ед.
│       └── gold/           # Таблица фактов fct_sales_byn и витрина mart_daily_revenue + тесты
├── docs/
│   └── dashboard.png       # Скриншот финального дашборда в Metabase
├── scripts/
│   └── generate_sales.py   # Генератор синтетических заказов (BYN, USD, EUR, RUB)
└── docker-compose.yml      # Конфигурация всех сервисов
```

## Быстрый старт

1. **Клонировать репозиторий и создать файл окружения:**
   ```bash
   git clone <URL_вашего_репозитория>
   cd belarus-fx-dwh
   cp .env.example .env
   ```

2. **Запустить инфраструктуру в Docker:**
   ```bash
   docker compose up -d --build
   ```

3. **Доступ к сервисам:**
   * **Airflow UI:** `http://localhost:8080`
   * **MinIO Console:** `http://localhost:9001`
   * **ClickHouse Play:** `http://localhost:8123/play`
   * **Metabase BI:** `http://localhost:3000`

## Визуализация (Metabase)
![Belarus FX & Sales Analytics Dashboard](docs/dashboard.png)
