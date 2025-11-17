from airflow import DAG
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import time

# === Configuración general del DAG ===
default_args = {
    'owner': 'radar365',
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    dag_id='sync_vendedores_radar',
    description='Sincroniza datos de vendedores desde SQL Server a MongoDB',
    default_args=default_args,
    schedule_interval=None,  # ❌ no programado, solo manual
    start_date=datetime(2025, 10, 29),
    catchup=False,
    tags=['sync', 'vendedores', 'mongo', 'sqlserver']
)


# === Funciones del proceso ===
def obtener_ids_auditoria():
    mssql_hook = MsSqlHook(mssql_conn_id='sqlserver_digalimenta')
    query = """
      
	     SELECT ClavePrimaria as IdAuditoria
              FROM AuditoriaCambiosRadar
              WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT')
                AND Tabla = 'Vendedor'
    """
    rows = mssql_hook.get_records(query)
    return [r[0] for r in rows]


def obtener_datos_clientes():
    mssql_hook = MsSqlHook(mssql_conn_id='sqlserver_digalimenta')
    query = """
       

				 WITH auditoriaradar AS (
           
            
	     SELECT ClavePrimaria  AS idvendedor
              FROM AuditoriaCambiosRadar
              WHERE TipoOperacion IN ('DELETE','UPDATE','INSERT')
                AND Tabla = 'Vendedor'
        )
        SELECT p.PKID AS ID_Vega,
               RTRIM(p.Codigo) AS VendedorCodigo,
               RTRIM(p.Nombre) AS VendedorNombreCompleto,
               p.Activo AS VendedorActivo,
               RTRIM(p.Email) AS VendedorEmail,
               p.FechaCumpleaños AS VendedorFechaNacimiento,
               RTRIM(f.Codigo) AS VendedorCodigoFuerzaVentas,
               RTRIM(g.Nombre) AS VendedorNombreEquipoVentas,
               RTRIM(s.Nombre) AS VendedorNombreSucursal,
               RTRIM(s.Codigo) AS VendedorCodigoSucursal,
               RTRIM(f.Nombre) AS VendedorNombreFuerzaVentas,
               RTRIM(f.Observacion) AS VendedorObservacionFuerzaVentas,
               RTRIM(p.DocIdentidad) AS VendedorDocIdentidad
        FROM Vendedor c
        INNER JOIN Persona p ON c.PKID = p.PKID
        INNER JOIN GrupoVentas g ON g.PKID = c.IdGrupoVentas
        INNER JOIN FuerzaVentas f ON f.PKID = g.IdFuerzaVentas
        INNER JOIN Sucursal s ON s.PKID = c.IdSucursal
        INNER JOIN auditoriaradar aa ON aa.idvendedor = p.PKID
    """
    rows = mssql_hook.get_pandas_df(query)
    return rows.to_dict(orient='records')

def sincronizar_con_mongo(**context):
    from pymongo import MongoClient
    from airflow.hooks.base import BaseHook
    from datetime import datetime, date
    
    datos = context['ti'].xcom_pull(task_ids='obtener_datos_clientes')
    ids_auditoria = context['ti'].xcom_pull(task_ids='obtener_ids_auditoria')

    # ✅ Obtener la conexión de Airflow
    conn = BaseHook.get_connection('mongo_tradde_mixtos')
    
    # Construir URI con parámetros para conexión directa
    mongo_uri = f"mongodb://{conn.host}:{conn.port}/?directConnection=true"
    mongo_client = MongoClient(mongo_uri)
    
    try:
        db = mongo_client['tradde-mixtos']
        collection = db['vista_testdokcer']

        insertados, actualizados = 0, 0

        for doc in datos:
            # ✅ Convertir datetime.date a datetime.datetime
            doc_convertido = {}
            for key, value in doc.items():
                if isinstance(value, date) and not isinstance(value, datetime):
                    # Convertir date a datetime (a las 00:00:00)
                    doc_convertido[key] = datetime.combine(value, datetime.min.time())
                else:
                    doc_convertido[key] = value
            
            pkid = doc_convertido['ID_Vega']
            result = collection.replace_one({'ID_Vega': pkid}, doc_convertido, upsert=True)
            if result.matched_count:
                actualizados += 1
            else:
                insertados += 1

        print(f"Insertados: {insertados}, Actualizados: {actualizados}")

        # Registrar auditoría
        mssql_hook = MsSqlHook(mssql_conn_id='sqlserver_digalimenta')
        for id_audit in ids_auditoria:
            mssql_hook.run(
                "INSERT INTO Auditoria_actualizacionRadar (IdAuditoria, VistaAuditada, procesado) VALUES (%s, 'VG_Tiendas_Vendedor', 1)",
                parameters=(id_audit,)
            )
    
    finally:
        mongo_client.close()





# === Tareas del DAG ===
t1 = PythonOperator(
    task_id='obtener_ids_auditoria',
    python_callable=obtener_ids_auditoria,
    dag=dag
)

t2 = PythonOperator(
    task_id='obtener_datos_clientes',
    python_callable=obtener_datos_clientes,
    dag=dag
)

t3 = PythonOperator(
    task_id='sincronizar_con_mongo',
    python_callable=sincronizar_con_mongo,
    provide_context=True,
    dag=dag
)

# Flujo
t1 >> t2 >> t3
