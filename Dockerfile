FROM apache/airflow:2.10.3

USER root

RUN apt-get update && apt-get install -y \
    build-essential \
    unixodbc-dev \
    curl \
    gnupg \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Usar constraints oficiales de Airflow para garantizar compatibilidad
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.3/constraints-3.12.txt" \
    pyspark==3.5.3 \
    apache-airflow-providers-odbc \
    apache-airflow-providers-microsoft-mssql \
    apache-airflow-providers-mongo \
    apache-airflow-providers-http \
    apache-airflow-providers-postgres \
    clickhouse-driver \
    clickhouse-sqlalchemy \
    pymongo \
    pyodbc

# 2️⃣ Instala dbt después, SIN constraints
RUN pip install --no-cache-dir \
    dbt-core==1.8.8 \
    dbt-clickhouse==1.8.3

# (opcional) Asegurar que el PATH incluya la ruta de dbt
ENV PATH="/home/airflow/.local/bin:$PATH"