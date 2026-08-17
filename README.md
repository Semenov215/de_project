# Brewery Data Pipeline (E2E ETL/ELT)

Этот проект представляет собой завершенный современный конвейер обработки данных (data pipeline), построенный на принципах **ETL/ELT**. Конвейер собирает данные из внешнего API (Open Brewery DB), сохраняет их в реляционную базу данных PostgreSQL, выполняет очистку, нормализацию и агрегацию данных с помощью **dbt** (data build tool), а оркестрация всего процесса управляется через **Apache Airflow** в среде **Docker Compose**.

---

## Архитектура данных

Процесс обработки данных делится на три ключевые стадии:

1. **Extraction (Сбор данных)**: Python-скрипт запрашивает данные о пивоварнях из API Open Brewery DB и загружает их «как есть» (raw layer) в таблицу `raw_breweries` в PostgreSQL. Для обеспечения идемпотентности используется конструкция `ON CONFLICT DO UPDATE`.
2. **Staging (Очистка и приведение к типам)**: dbt считывает сырые данные, выполняет тримминг строк, обработку пустых значений (заполнение значений по умолчанию) и сохраняет их в виде таблицы во вспомогательной схеме `public_staging.stg_breweries`.
3. **Marts (Витрины данных)**: dbt агрегирует очищенные данные, группируя их по странам и типам пивоварен для подсчета общего количества. Результат сохраняется в витрину `public_marts.fact_brewery_summary`.

```mermaid
graph TD
    API[Open Brewery DB API] -->|extract_api.py| RawDB[(PostgreSQL: public.raw_breweries)]
    RawDB -->|dbt run: stg_breweries| StgDB[(PostgreSQL: public_staging.stg_breweries)]
    StgDB -->|dbt run: fact_brewery_summary| MartsDB[(PostgreSQL: public_marts.fact_brewery_summary)]
    MartsDB -->|dbt test| QualityCheck{Проверка качества данных}
```

---

## Технологический стек

*   **Оркестрация**: [Apache Airflow 2.8.1 (Python 3.11)](https://airflow.apache.org/)
*   **Трансформация данных**: [dbt-postgres 1.11.0](https://docs.getdbt.com/)
*   **База данных / Хранилище**: [PostgreSQL 15-alpine](https://www.postgresql.org/)
*   **Среда выполнения**: [Docker & Docker Compose](https://www.docker.com/)
*   **Язык разработки**: Python 3.11 (библиотеки `requests`, `psycopg2-binary`, `python-dotenv`)

---

## Структура проекта

```text
de_project/
├── dags/
│   └── brewery_pipeline_dag.py     # DAG Airflow для запуска и контроля всего пайплайна
├── dbt_transforms/                 # Проект dbt для трансформации данных
│   ├── models/
│   │   ├── stg_breweries.sql       # Модель очистки и нормализации (Staging)
│   │   ├── fact_brewery_summary.sql# Модель агрегации/витрина (Marts)
│   │   ├── schema.yml              # Тесты качества данных (unique, not_null)
│   │   └── sources.yml             # Определение источников (raw_breweries)
│   ├── dbt_project.yml             # Главный конфигурационный файл dbt
│   └── profiles.yml                # Профиль подключения dbt к PostgreSQL
├── src/                            # Вспомогательные Python-скрипты
│   ├── extract_api.py              # Скрипт экстракции данных из API в PostgreSQL
│   ├── test_connect.py             # Скрипт тестирования соединения с БД
│   ├── init_staging.py             # Python-версия шага staging (устарела, заменена на dbt)
│   └── build_marts.py              # Python-версия шага marts (устарела, заменена на dbt)
├── .env                            # Файл с переменными окружения (БД, Airflow UID)
├── docker-compose.yml              # Конфигурация Docker-контейнеров (Postgres, Airflow)
└── README.md                       # Документация проекта
```

---

## Быстрый запуск

### 1. Подготовка окружения
Убедитесь, что у вас установлены `docker` и `docker-compose`.

Создайте файл переменных окружения `.env` в корневом каталоге проекта:
```env
POSTGRES_DB=raw_data
POSTGRES_USER=de_user
POSTGRES_PASSWORD=de_password
POSTGRES_PORT=5432
AIRFLOW_UID=1000
```

### 2. Запуск контейнеров
Запустите базу данных и сервисы Airflow в фоновом режиме:
```bash
docker compose up -d
```

### 3. Инициализация базы данных Airflow
При первом запуске необходимо инициализировать служебную базу данных Airflow:
```bash
docker compose run --rm airflow-webserver airflow db init
```

### 4. Доступ к веб-интерфейсу
После успешного запуска веб-интерфейс Airflow будет доступен по адресу:
**[http://localhost:8080](http://localhost:8080)**


---

## Описание Airflow DAG (`brewery_end_to_end_pipeline`)

Весь ETL/ELT процесс автоматизирован внутри DAG `brewery_end_to_end_pipeline`, который запускается ежедневно (`@daily`). Он состоит из трех последовательных шагов:

1.  **`extract_api_to_raw`** (`BashOperator`):
    Запускает скрипт `src/extract_api.py`, который делает GET-запрос к API, получает данные о пивоварнях и сохраняет их в таблицу `public.raw_breweries`.
2.  **`dbt_run_models`** (`BashOperator`):
    Переходит в папку `dbt_transforms` и выполняет команду `dbt run`. Это компилирует SQL-запросы в представления/таблицы в PostgreSQL и создает схемы `public_staging` и `public_marts`.
3.  **`dbt_test_quality`** (`BashOperator`):
    Выполняет тесты `dbt test`, проверяя целостность данных: уникальность и непустоту идентификаторов пивоварен, а также обязательное наличие страны в витрине данных.

---

## Проверка результатов в PostgreSQL

Вы можете подключиться к PostgreSQL напрямую или выполнить команду через Docker-контейнер для проверки содержимого витрины данных:

```bash
docker compose exec postgres psql -U de_user -d raw_data -c "SELECT * FROM public_marts.fact_brewery_summary;"
```

Пример вывода:
```text
    country    | brewery_type | total_breweries |          updated_at           
---------------+--------------+-----------------+-------------------------------
 Germany       | brewpub      |               2 | 2026-08-13 16:17:39.026696+00
 United States | large        |               3 | 2026-08-13 16:17:39.026696+00
 United States | micro        |               3 | 2026-08-13 16:17:39.026696+00
 Belgium       | micro        |               2 | 2026-08-13 16:17:39.026696+00
(4 rows)
```

---

## Разработка и отладка

*   **Логи выполнения**: логи каждой задачи Airflow доступны через веб-интерфейс, а также дублируются в локальную директорию `./logs` для удобства анализа на хост-машине.
*   **Тестирование соединения с БД**: для проверки сетевого подключения к БД из окружения можно запустить:
    ```bash
    python3 src/test_connect.py
    ```
*   **Управление контейнерами**:
    *   Остановить контейнеры: `docker compose down`
    *   Перезапустить: `docker compose restart`
    *   Просмотреть статус: `docker ps`
