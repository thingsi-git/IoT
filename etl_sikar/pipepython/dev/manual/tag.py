import psycopg2
import json
import time
from decimal import Decimal
from datetime import datetime, timedelta
from static import get_table_schema, get_proc_name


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

    def get_last_timestamp(self, table):
        try:         
            query = f"SELECT ts FROM {table} WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1;"
            self.cur.execute(query)
            result = self.cur.fetchone()
            return result[0] if result and result[0] else None

        except Exception as e:
            print(f"[UNEXPECTED ERROR] get_last_timestamp({table}): {e}")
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

        except Exception as e:
            print(f"[UNEXPECTED ERROR] While inserting into {table}: {e}")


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
        self.conn = psycopg2.connect(
            host=self.host, database=self.database,
            user=self.user, password=self.password, port=self.port
        )
        self.cur = self.conn.cursor()
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: OPC server connection established...")

    def close(self):
        if self.cur: self.cur.close()
        if self.conn: self.conn.close()
        print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: OPC server connection closed...")

    def fetch_table_data(self, table, last_ts=None):
        try:
            last_ts = '2026-06-01 00:00:00'
            if last_ts:
                query = f"""SELECT * FROM {table} WHERE ts >= %s AND tagindex IN (39,42,45,51,57,60,63,108,111,114,120,126,66,69,48,36,33,1,2,4,5,7,8,10,11,13,14,16,17,19,20,22,23,25,26,139,140,
                 31,32,34,35,37,38,40,41,43,44,46,47,49,50,52,53,58,59,61,
                 62,64,65,67,68,70,71,73,74,76,77,79,80,82,83,85,86,88,89,
                 91,92,94,95,97,98,100,101,103,104,106,107,109,110,112,113,
                 115,116,118,119,121,122,124,125,127,128,130,131,133,134,136,
                 137,155,156,0,3,6,9,12,15,18,21,24,138,30,72,75,78,81,84,87,90,
                 93,96,99,102,105,117,123,129,132,135,154)"""
                print(f"  [INFO] {query}--> {last_ts}")
                self.cur.execute(query, (last_ts,))
            else:
                print(f"[INFO] No last timestamp found for table {table}. Fetching all data.")
                query = f"SELECT * FROM {table}"
                print(f"  [INFO] {query}")
                self.cur.execute(query)
                
            rows = self.cur.fetchall()
            return rows

        except Exception as e:
            print(f"[UNEXPECTED ERROR] fetch_table_data({table}): {e}")
            return []


# ------------- Main ETL Pipeline -------------
def main():

    print(
        "----------------------------------- "
        "N441 SIKAR ETL Tag Pipeline Started "
        "----------------------------------- "
    )

    # ------ CONFIG ------
    cent = CentralDB(
        host="172.16.0.186",
        database="ibg_sikar",
        user="postgres",
        password="Nmnv@12021976"
    )

    opc = OpcDB(
        host="192.168.46.40",
        database="ibg_sikar",
        user="postgres",
        password="Nmnv@12021977"
    )

    # tables = ['runfloattable', 'energy_floattable', 'totalizer_floattable']
    tables = ['energy_floattable']
    print("[INFO] Available source tables:", tables)
    BATCH_SIZE = 5000

    print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Starting ETL cycle...")
    try:
        cent.connect()
        opc.connect()
        
        for tbl in tables:
            print(f"\n[INFO] Processing table: {tbl}")
            
            last_ts = cent.get_last_timestamp(tbl)
            print(f"  [INFO] Last timestamp for table: {tbl} is {last_ts}")
            
            rows = opc.fetch_table_data(tbl, last_ts)
            print(f"  [INFO] Got {len(rows)} rows from SQL Server for {tbl}")
            
            if not rows:
                print(f"  [INFO] No new rows for {tbl}")
                continue
            
            print("  [INFO] Wait for 30 seconds to start insert data...")
            time.sleep(30)
            
            for chunk in chunked(rows, BATCH_SIZE):
                print(f"  [INFO] Inserting chunk of {len(chunk)} rows...")
                cent.insert_rows_jsonb(tbl, chunk)
                
    except Exception as e:
        print(f"[ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Error is:", e)
        # email.send_email(filename=current_file_path, message='[ERROR] In Main Method:- \n' + str(e))
    
    finally:
        opc.close()
        cent.close()
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Cycle complete. Restarting in 15 minutes...\n")


if __name__ == "__main__":
    main()
