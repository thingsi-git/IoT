import psycopg2
import json
import time
from decimal import Decimal
from datetime import datetime, timedelta
from static import get_table_schema, get_proc_name
from mail import ErrorNotificationService
import os


email = ErrorNotificationService()
current_file_path = os.path.abspath(__file__)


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
        print("Central server connection established.")

    def close(self):
        if self.cur: self.cur.close()
        if self.conn: self.conn.close()
        print("Central server connection closed.")


    def get_last_timestamp(self, table):
        try:         
            query = f"SELECT ts FROM {table} WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1;"
            self.cur.execute(query)
            result = self.cur.fetchone()
            return result[0] if result and result[0] else None
        
        except psycopg2.Error as e:
            print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Get Last TimeStamp Method:- \n' + str(e), table_name=table)
            return None

        except Exception as e:
            print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Get Last TimeStamp Method:- \n' + str(e), table_name=table)
            return None


    def insert_rows_jsonb(self, table, rows):
        try:
            proc_name = get_proc_name(table)
            print(f"[INFO] Insert procedure for {table} is: {proc_name}")
            if not proc_name:
                print(f"[ERROR] No insert proc found for table {table}")
                return
            columns = get_table_schema(table)
            json_rows = json.dumps(rows_to_json_dicts(rows, columns))
            # print(f"[DEBUG] Inserting rows JSON: {json_rows[:1000]}...")  # Print first 100 chars

            self.cur.execute(f"CALL {proc_name}(%s);", (json_rows,))
            self.conn.commit()
            print(f"Inserted {len(rows)} rows into {table} via {proc_name}")
        
        except psycopg2.Error as e:
            self.conn.rollback()
            print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] General DB error during insert into {table}: {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Insert Rows Jsonb Method:- \n' + str(e), table_name=table)

        except Exception as e:
            print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] While inserting into {table}: {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Insert Rows Jsonb Method:- \n' + str(e), table_name=table)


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
        print("OPC server connection established.")

    def close(self):
        if self.cur: self.cur.close()
        if self.conn: self.conn.close()
        print("OPC server connection closed.")


    def fetch_table_data(self, table, last_ts=None):
        try:
            if last_ts:
                query = f"SELECT * FROM {table} WHERE ts > %s"
                self.cur.execute(query, (last_ts,))
            else:
                print(f"[INFO] No last timestamp found for table {table}. Fetching all data.")
                query = f"SELECT * FROM {table}"
                self.cur.execute(query)
            rows = self.cur.fetchall()
            return rows

        except psycopg2.Error as e:
            print(f"[SQLSERVER ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] fetch_table_data({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Fetch Table Data Method:- \n' + str(e), table_name=table)
            return []

        except Exception as e:
            print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] fetch_table_data({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Fetch Table Data Method:- \n' + str(e), table_name=table)
            return []


# ------------- Main ETL Pipeline -------------

def main():

    print("--------------------------------------------------------------------- N411 RAJPURA ETL Tag Pipeline Started --------------------------------------------")
    print(f"\n current_timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
    # ------ CONFIG ------
    cent = CentralDB(
        host="172.16.0.186",
        database="ibg_rajpura",
        user="postgres",
        password="Nmnv@12021976"
    )

    opc = OpcDB(
        host="192.168.25.49",
        database="ibg_rajpura",
        user="postgres",
        password="Nmnv@12021977"
    )

    tar_tables = ['runfloattable', 'floattable']
    print("[INFO] Available Targeted tar_tables:", tar_tables)
    
    source_tables = {
        'runfloattable': 'runfloattable', 
        'floattable': 'floattable'
        }
    print("[INFO] Available Source source_tables:", source_tables)
    
    BATCH_SIZE = 5000

    try:
        cent.connect()
        opc.connect()

        while True:
            print(f"\n[ETL {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Starting ETL cycle...")
            for tbl in tar_tables:
                print(f"\n[ETL] Processing table: {tbl}")
                
                last_ts = cent.get_last_timestamp(tbl)
                print(f"  [ETL] Last timestamp for table: {tbl} is {last_ts}")

                rows = opc.fetch_table_data(source_tables[tbl], last_ts)
                print(f"  [ETL] Got {len(rows)} rows from OPC server for {tbl}")
                
                if not rows:
                    print(f"  [ETL] No new rows for {tbl}")
                    continue

                for chunk in chunked(rows, BATCH_SIZE):
                    print(f"    [ETL] Inserting chunk of {len(chunk)} rows...")
                    cent.insert_rows_jsonb(tbl, chunk)
                    
            print(f"\n[ETL {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Cycle complete. Sleeping for 300 seconds...\n")
            time.sleep(300)  # Wait before next cycle
    except Exception as e:
        print(f"[ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Error is:", e)
        email.send_email(filename=current_file_path, message='[ERROR] In Main Method:- \n' + str(e))
    finally:
        cent.close()
        opc.close()

if __name__ == "__main__":
    main()
