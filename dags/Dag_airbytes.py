from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.utils.dates import days_ago
from datetime import timedelta
import json
import time

CONNECTION_ID = "c92632ea-b740-40c2-8b86-f5ee7197ab8e"

default_args = {
    "owner": "airflow",
    "retries": 0,
}

# -------------------------
# 🔹 Función para esperar Airbyte
# -------------------------
def wait_for_job_completion(**context):
    ti = context['ti']
    response = ti.xcom_pull(task_ids='trigger_airbyte_sync')
    job_data = json.loads(response)
    job_id = job_data.get('job', {}).get('id')
    
    if not job_id:
        raise Exception(f"No se pudo obtener job_id. Respuesta: {job_data}")
    
    print(f"🔍 Monitoreando Job ID: {job_id}")
    
    hook = HttpHook(http_conn_id='airbyte_http')
    wait_seconds = 3
    timeout = 3600
    start_time = time.time()
    
    while True:
        elapsed = time.time() - start_time
        if elapsed > timeout:
            raise Exception(f"⏰ Timeout alcanzado después de {timeout} segundos")
        
        try:
            response = hook.run(
                endpoint="/api/v1/jobs/get",
                data=json.dumps({"id": job_id}),
                headers={"Content-Type": "application/json"},
                extra_options={"method": "POST"}
            )
            job_status = response.json()
            job_info = job_status.get('job', {})
            status = job_info.get('status')
            
            print(f"📊 Estado actual: {status} (tiempo transcurrido: {int(elapsed)}s)")
            
            if status == 'succeeded':
                print("✅ Job completado exitosamente")
                return job_status
            elif status == 'failed':
                raise Exception("❌ Job falló")
            elif status in ['pending', 'running', 'incomplete']:
                print(f"⏳ Job aún en proceso. Esperando {wait_seconds} segundos...")
                time.sleep(wait_seconds)
            else:
                print(f"⚠️ Estado desconocido: {status}. Esperando...")
                time.sleep(wait_seconds)
                
        except Exception as e:
            print(f"⚠️ Error consultando estado: {e}. Reintentando...")
            time.sleep(wait_seconds)

def success_message(**context):
    print("=" * 50)
    print("🎉 Pipeline completado correctamente (Airbyte + dbt)")
    print("=" * 50)

# -------------------------
# 🚀 DAG principal
# -------------------------
with DAG(
    dag_id="airbyte_dbt_pipeline_por_etapas",
    default_args=default_args,
    description="Pipeline Airbyte + dbt ClickHouse (por etapas)",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["airbyte", "dbt", "clickhouse"],
) as dag:

    # ① Ejecutar sincronización de Airbyte
    trigger_airbyte_sync = SimpleHttpOperator(
        task_id="trigger_airbyte_sync",
        http_conn_id="airbyte_http",
        endpoint="/api/v1/connections/sync",
        method="POST",
        headers={"Content-Type": "application/json"},
        data=json.dumps({"connectionId": CONNECTION_ID}),
        response_check=lambda response: response.status_code == 200,
        log_response=True,
    )

    # ② Esperar que termine la sincronización
    wait_for_completion = PythonOperator(
        task_id="wait_for_completion",
        python_callable=wait_for_job_completion,
        execution_timeout=timedelta(hours=1),
    )

    # ③ Ejecutar modelos STAGING
    run_dbt_staging = BashOperator(
        task_id="run_dbt_staging",
        bash_command=(
            "cd /opt/airflow/proyecto_dbt_clickhouse && "
            "dbt run --select staging --profiles-dir ."
        ),
    )

    # ④ Ejecutar modelos DIMENSIONES
    run_dbt_dimensions = BashOperator(
        task_id="run_dbt_dimensions",
        bash_command=(
            "cd /opt/airflow/proyecto_dbt_clickhouse && "
            "dbt run --select dim --profiles-dir ."
        ),
    )

    # ⑤ (Opcional) Ejecutar modelos FACT (solo si existen)
    run_dbt_facts = BashOperator(
        task_id="run_dbt_facts",
        bash_command=(
            "cd /opt/airflow/proyecto_dbt_clickhouse && "
            "dbt run --select fact --profiles-dir ."
        ),
        trigger_rule="all_done"  # opcional: no detiene el DAG si no hay facts
    )

    # ⑥ Mensaje final de éxito
    notify_success = PythonOperator(
        task_id="notify_success",
        python_callable=success_message,
    )

    # 🔗 Flujo de dependencias
    (
        trigger_airbyte_sync
        >> wait_for_completion
        >> run_dbt_staging
        >> run_dbt_dimensions
        >> run_dbt_facts
        >> notify_success
    )
