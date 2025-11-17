import logging


class ETLLogger:
    
    def __inti__(self,task_id:str):

        self.logger = logging.getLogger(f"etl.{task_id}")
        self.logger.setLevel(logging.INFO)

    def info(self,message:str, **kwargs):
        self.logger.info(f"{message} | {kwargs}" if kwargs else message)

    
    def error(self, message:str, **kwargs):
        self.logger.error(f"{message} | {kwargs}" if kwargs else message)
    
    def warning(self, message:str, **kwargs):
        self.logger.warning(f"{message} | {kwargs}" if kwargs else message)

    
