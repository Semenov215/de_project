import os
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'data_engineer',
    'retries': 1,
}

with DAG(
    dag_id='brewery_end_to_end_pipeline',
    default_args=default_args,
    description='E2E pipeline: Extract API -> PostgreSQL -> dbt Run & Test',
    schedule_interval='@daily',
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=['de_project', 'dbt', 'postgres'],
) as dag:

    # 1. Шаг экстракции из API в raw-слой PostgreSQL
    extract_api = BashOperator(
        task_id='extract_api_to_raw',
        bash_command='python3 /opt/airflow/src/extract_api.py',
        env={
            'POSTGRES_DB': os.getenv('POSTGRES_DB', 'raw_data'),
            'POSTGRES_USER': os.getenv('POSTGRES_USER', 'de_user'),
            'POSTGRES_PASSWORD': os.getenv('POSTGRES_PASSWORD', 'de_password'),
            'DB_HOST': 'postgres',
            'POSTGRES_PORT': '5432',
        },
    )

    # 2. Шаг трансформации через dbt
    dbt_run = BashOperator(
        task_id='dbt_run_models',
        bash_command='cd /opt/airflow/dbt_transforms && dbt run --profiles-dir .',
    )

    # 3. Шаг проверки качества данных через dbt test
    dbt_test = BashOperator(
        task_id='dbt_test_quality',
        bash_command='cd /opt/airflow/dbt_transforms && dbt test --profiles-dir .',
    )

    extract_api >> dbt_run >> dbt_test