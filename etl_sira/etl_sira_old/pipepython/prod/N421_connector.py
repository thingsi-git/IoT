
from sqlalchemy import create_engine
from urllib.parse import quote_plus
from mail import ErrorNotificationService
import psycopg2

email = ErrorNotificationService()
curr_file_path = "CentralServer/etl_sira_old/pipepython/prod/connector"

class Connector:
    def __init__(self):
        self.host='localhost'
        self.port=5432
        self.database='ibg_sira_old'
        self.user='postgres'
        self.sqpassword=quote_plus('Nmnv@12021976')
        self.pgpassword='Nmnv@12021976'
        self.engine = None

    def connect(self):
        self.conn = psycopg2.connect(
            host=self.host, 
            database=self.database,
            user=self.user, 
            password=self.pgpassword, 
            port=self.port)
        
        print("[INFO] Database connection established...")

        self.cur = self.conn.cursor()
        
        self.engine = create_engine(f"postgresql+psycopg2://{self.user}:{self.sqpassword}@{self.host}:{self.port}/{self.database}")
        
        print("[INFO] SQLAlchemy engine created...")

    def close(self):
        if hasattr(self, 'conn') and self.conn:
            self.conn.close()
            print("\n[INFO] Database connection closed...")
        if self.engine:
            self.engine.dispose()
            print("[INFO] SQLAlchemy engine disposed...")