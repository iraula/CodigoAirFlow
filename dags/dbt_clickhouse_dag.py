from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
}

with DAG(
    dag_id='dbt_clickhouse_dag',
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['dbt', 'clickhouse']
) as dag:

    dbt_run = BashOperator(
        task_id='run_dbt',
        bash_command='cd /opt/airflow/proyecto_dbt_clickhouse && dbt run --profiles-dir .',
    )

    dbt_test = BashOperator(
        task_id='test_dbt',
        bash_command='cd /opt/airflow/proyecto_dbt_clickhouse && dbt test --profiles-dir .',
    )

    dbt_run >> dbt_test
