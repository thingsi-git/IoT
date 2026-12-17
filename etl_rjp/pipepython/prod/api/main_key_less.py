import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import json
import psycopg2
from psycopg2 import sql
from datetime import datetime
from config import CENTRAL_CREDS, TABLE_PROC_MAPPING
import traceback


app = FastAPI(
    title="OPC Data Sync API",
    version="1.0"
)

class SyncRequest(BaseModel):
    table_name: str
    records: list


# Database Connection Class
class Database:
    def __init__(self):
        self.host = CENTRAL_CREDS['host']
        self.database = CENTRAL_CREDS['database']
        self.user = CENTRAL_CREDS['user']
        self.password = CENTRAL_CREDS['password']
        self.port = CENTRAL_CREDS['port']
        self.conn = None
        self.cur = None

    def connect(self):
        self.conn = psycopg2.connect(
            host=self.host, database=self.database,
            user=self.user, password=self.password, port=self.port
        )
        self.cur = self.conn.cursor()
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Central server connection established...")

    def close(self):
        if self.cur: self.cur.close()
        if self.conn: self.conn.close()
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Central server connection closed...")

class Ingestor:
    def __init__(self):
        self.db = Database()

    def ingest_data(self, table_name: str, records: list):
        procedure = TABLE_PROC_MAPPING.get(table_name)
        print(procedure)
        if procedure is None:
            raise ValueError(f"Unsupported table : {table_name}")
        db = self.db
        db.connect()
        connec = db.conn
        cur = db.cur
        try:
            cur.execute(
                sql.SQL("CALL {}(%s)")
                .format(sql.Identifier(procedure)),
                (json.dumps(records),)
            )
            connec.commit()

            # print(f"  [INFO] Inserted {len(records)} rows into {table} via {proc_name}")
            print(f"  [INFO] Inserted rows into {table_name} via {procedure}")

        except Exception:
            if connec:
                connec.rollback()

            traceback.print_exc()
            raise
        
        finally:
            if cur:
                cur.close()
            if connec:
                connec.close()

@app.get("/")
def health():

    return {
        "status": "UP"
    }

@app.post("/api/v1/cssync")
def sync_data(request: SyncRequest):
    print("API hit...")
    print(request.model_dump_json(indent=2))
    try:
        print(f"[INFO] Syncing data for Table {request.table_name} with total {len(request.records)} rows!")
        sync = Ingestor()
        sync.ingest_data(
            request.table_name,
            request.records
        )
        return {
            "status": "SUCCESS",
            "table_name": request.table_name,
            "rows_received": len(request.records)
        }
    except ValueError as ex:
        print(f"[ERROR] {str(ex)}")
        raise HTTPException(
            status_code=400,
            detail=str(ex)
        )
    except Exception:
        print(f"[ERROR] Unexpected error during ingestion")
        raise HTTPException(
            status_code=500,
            detail="Internal Server Error"
        )

if __name__ == "__main__":
    
    uvicorn.run(
        "main_key_less:app",
        host="0.0.0.0",
        port=9050
    )