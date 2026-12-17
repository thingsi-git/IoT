import psycopg2
import json
import time
from decimal import Decimal
from datetime import datetime, timedelta
from static import get_table_schema, get_proc_name
from mail import ErrorNotificationService
import os


email = ErrorNotificationService()
current_file_path = "home/plcadmin/etl_mjf/pipepython/prod/tag.py"


# ------------- Utility for chunking -------------
def chunked(iterable, size):
    """Yield successive size-sized chunks from iterable (list/tuple)."""
    for i in range(0, len(iterable), size):
        yield iterable[i:i + size]

# ------------- Data cleaning/serialization -------------
def rows_to_json_dicts(rows, columns):
    """Convert rows (tuples) to list of dicts with cleaning."""
    dicts = []
    for row in rows:
        d = {}
        for i, col in enumerate(columns):
            val = row[i] if i < len(row) else None
            # Clean types
            if isinstance(val, datetime):
                val = val.strftime("%Y-%m-%d %H:%M:%S")
            elif isinstance(val, Decimal):
                val = float(val)
            d[col] = val
        dicts.append(d)
    return dicts

# ------------- PostgreSQL Handler -------------
class CentralDB:
    def __init__(self, host, database, user, password, port=5432):
        self.host = host
        self.database = database
        self.user = user
        self.password = password
        self.port = port
        self.conn = None
        self.cur = None

    def connect(self):
        try:
            self.conn = psycopg2.connect(
                host=self.host, database=self.database,
                user=self.user, password=self.password, port=self.port
            )
            self.cur = self.conn.cursor()
            print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Central server connection established...")
        
        except psycopg2.Error as e:
            print(f"[Connection Error]: {e}")
            raise

    def close(self):
        if self.cur: self.cur.close()
        if self.conn: self.conn.close()
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Central server connection closed...")


    def get_last_timestamp(self, table):
        try:         
            query = f"SELECT ts FROM {table} WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1;"
            self.cur.execute(query)
            result = self.cur.fetchone()
            return result[0] if result and result[0] else None
        
        except psycopg2.Error as e:
            print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
            return None

        except Exception as e:
            print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Get Last TimeStamp Method' + str(e), table_name=table)
            return None


    def insert_rows_jsonb(self, table, rows):
        try:
            proc_name = get_proc_name(table)
            print(f"  [INFO] Insert procedure for {table} is: {proc_name}")
            
            if not proc_name:
                print(f"  [ERROR] No insert proc found for table {table}")
                return
            
            columns = get_table_schema(table)
            json_rows = json.dumps(rows_to_json_dicts(rows, columns))
            self.cur.execute(f"CALL {proc_name}(%s);", (json_rows,))
            self.conn.commit()
            print(f"  [INFO] Inserted {len(rows)} rows into {table} via {proc_name}")
        
        except psycopg2.Error as e:
            self.conn.rollback()
            print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] General DB error during insert into {table}: {e}")

        except Exception as e:
            print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] While inserting into {table}: {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Insert Rows Jsonb Method' + str(e), table_name=table)


# ------------- OPC Handler -------------
class OpcDB:
    def __init__(self, host, database, user, password, port=5432):
        self.host = host
        self.database = database
        self.user = user
        self.password = password
        self.port = port
        self.conn = None
        self.cur = None

    def connect(self):
        try:
            self.conn = psycopg2.connect(
                host=self.host, database=self.database,
                user=self.user, password=self.password, port=self.port
            )
            self.cur = self.conn.cursor()
            print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: OPC server connection established...")
        except psycopg2.Error as e:
            print(f"[Connection Error]: {e}")
            raise

    def close(self):
        if self.cur: self.cur.close()
        if self.conn: self.conn.close()
        print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: OPC server connection closed...")


    def fetch_table_data(self, table, last_ts=None):
        try:
            if last_ts:
                query = f"SELECT * FROM {table} WHERE ts > %s"
                print(f"  [INFO] {query}--> {last_ts}")
                self.cur.execute(query, (last_ts,))
            
            else:
                print(f"[INFO] No last timestamp found for table {table}. Fetching all data.")
                query = f"SELECT * FROM {table}"
                print(f"  [INFO] {query}")
                self.cur.execute(query)
            
            rows = self.cur.fetchall()
            return rows

        except psycopg2.Error as e:
            print(f"[SQLSERVER ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] fetch_table_data({table}): {e}")
            return []

        except Exception as e:
            print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] fetch_table_data({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Fetch Table Data Method' + str(e), table_name=table)
            return []


# ------------- Main ETL Pipeline -------------

def main():

    print(
        "------------------------------------------ " 
        "N416 MUZZAFFARPUR ETL Tag Pipeline Started "
        "------------------------------------------ "
    )
    
    # ------ CONFIG ------
    cent = CentralDB(
        host="172.16.0.186",
        database="ibg_muzaffarpur",
        user="postgres",
        password="Nmnv@12021976"
    )

    opc = OpcDB(
        host="192.168.27.21",
        database="ibg_mjf",
        user="postgres",
        password="Nmnv@12021977"
    )

    tables = ['run_floattable', 'float_table']
    print("[INFO] Available source tables:", tables)
    
    BATCH_SIZE = 5000
    error_count = 0
    ERROR_THRESHOLD = 6

    print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Starting ETL cycle...")
    try:
        cent.connect()
        opc.connect()
        
        error_count = 0
        
        for tbl in tables:
            print(f"\n[INFO] Processing table: {tbl}")
            
            last_ts = cent.get_last_timestamp(tbl)
            print(f"  [INFO] Last timestamp for table: {tbl} is {last_ts}")
            
            rows = opc.fetch_table_data(tbl, last_ts)
            print(f"  [INFO] Got {len(rows)} rows from SQL Server for {tbl}")
            
            if not rows:
                print(f"  [INFO] No new rows for {tbl}")
                continue
            
            for chunk in chunked(rows, BATCH_SIZE):
                print(f"  [INFO] Inserting chunk of {len(chunk)} rows...")
                cent.insert_rows_jsonb(tbl, chunk)
    
    except Exception as e:
        print(f"\n[FATAL ERROR]: {e}")
        error_count += 1
        print(f"[ERROR COUNT]: {error_count}")
        if error_count >= ERROR_THRESHOLD:
            email.send_email(filename=current_file_path, message='[ERROR] In Tag:- \n' + str(e))
            error_count = 0
    
    finally:
        opc.close()
        cent.close()
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Cycle complete. Restarting in 15 minutes...\n")


if __name__ == "__main__":
    main()
