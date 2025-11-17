from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.exceptions import AirflowException
from etl.utils.logger import ETLLogger



class SQLServerConnection:
    """Manejador de conexión a SQL Server"""
    
    def __init__(self, conn_id: str):
        self.conn_id = conn_id
        self.logger = ETLLogger("sql_connection")

    def obtener_datos(self, query: str):
        try:
            hook = MsSqlHook(mssql_conn_id=self.conn_id)
            self.logger.info("Ejecutando query en SQL Server", query=query)
            return hook.get_pandas_df(query)
        except Exception as e:
            self.logger.error("Error al ejecutar query en SQL Server", error=str(e))
            raise AirflowException(str(e))



