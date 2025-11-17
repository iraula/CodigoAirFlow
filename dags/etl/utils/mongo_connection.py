from airflow.hooks.base import BaseHook
from pymongo import MongoClient
from airflow.exceptions import AirflowException
from etl.utils.logger import ETLLogger






class MongoConnection:
    """Manejador de conexión a MongoDB"""
    
    def __init__(self, conn_id: str):
        self.conn_id = conn_id
        self.client = None
        self.logger = ETLLogger("mongo_connection")
    
    def __enter__(self):
        try:
            conn = BaseHook.get_connection(self.conn_id)
            mongo_uri = f"mongodb://{conn.host}:{conn.port}/?directConnection=true"
            self.client = MongoClient(mongo_uri)
            self.client.admin.command('ping')
            self.logger.info("Conexión establecida", host=conn.host, port=conn.port)
            return self.client
        except Exception as e:
            self.logger.error("Error al conectar a MongoDB", error=str(e))
            raise AirflowException(str(e))
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            self.client.close()
            self.logger.info("Conexión a MongoDB cerrada")
