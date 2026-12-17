import psycopg2
import json
import time
from decimal import Decimal
from datetime import datetime, timedelta
from static import get_table_schema, get_proc_name
from mail import ErrorNotificationService
import os
import psutil


email = ErrorNotificationService()
current_file_path = "home/plcadmin/etl_jgp/pipepython/prod/tag.py"
process = psutil.Process(os.getpid())

#------------- Utility for memory consmption -----------
def print_memory(label):
    rss = process.memory_info().rss / 1024 / 1024
    print(f"[MEMORY] {label}: {rss:.2f} MB")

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
        
        except psycopg2.Error as e:
            print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
            # email.send_email(filename=current_file_path, message='[ERROR] In Get Last TimeStamp Method:- \n' + str(e), table_name=table)
            return None

        except Exception as e:
            print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Get Last TimeStamp Method:- \n' + str(e), table_name=table)
            return None


    def insert_rows_jsonb(self, table, rows):
        try:
            print_memory("insert_rows_jsonb - start")
            
            proc_name = get_proc_name(table)
            print(f"  [INFO] Insert procedure for {table} is: {proc_name}")
            if not proc_name:
                print(f"  [ERROR] No insert proc found for table {table}")
                return
            columns = get_table_schema(table)
            dict_rows = rows_to_json_dicts(rows, columns)
            print_memory("after rows_to_json_dicts")

            json_rows = json.dumps(dict_rows)

            print(
            f"[MEMORY] JSON size: "
            f"{len(json_rows) / 1024 / 1024:.2f} MB")

            print_memory("after json.dumps")

            self.cur.execute(f"CALL {proc_name}(%s);", (json_rows,))
            print_memory("after CALL")
            self.conn.commit()
            print_memory("after commit")
            print(f"  [INFO] Inserted {len(rows)} rows into {table} via {proc_name}")
        
        except psycopg2.Error as e:
            self.conn.rollback()
            print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] General DB error during insert into {table}: {e}")
            # email.send_email(filename=current_file_path, message='[ERROR] In Insert Rows Jsonb Method:- \n' + str(e), table_name=table)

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
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: OPC server connection established...")

    def close(self):
        if self.cur: self.cur.close()
        if self.conn: self.conn.close()
        print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: OPC server connection closed.")


    def fetch_table_data(self, table, last_ts=None):
        try:
            if last_ts:
                query = f" SELECT * FROM {table} WHERE ts > %s;"
                print(f"  [INFO]{query} --> {last_ts}")
                self.cur.execute(query, (last_ts,))
            else:
                print(f"  [INFO] No last timestamp found for table {table}. Fetching all data.")
                email.send_email(filename=current_file_path, message='[ERROR] Timestamp Not Found:- \n' + str(e), table_name=table)
                exit(0)
                # query = f"SELECT * FROM {table}"
                # self.cur.execute(query)
            rows = self.cur.fetchall()
            return rows

        except psycopg2.Error as e:
            print(f"[SQLSERVER ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Fetch Table Data({table}): {e}")
            # email.send_email(filename=current_file_path, message='[ERROR] In Fetch Table Data Method:- \n' + str(e), table_name=table)
            return []

        except Exception as e:
            print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Fetch Table Data({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Fetch Table Data Method:- \n' + str(e), table_name=table)
            return []


# ------------- Main ETL Pipeline -------------

def main():

    print(
        "\n"
        "---------------------------------------- "
        "N431 JAGDISHPUR ETL Tag Pipeline Started " 
        "---------------------------------------- "
    )
    
    # ------ CONFIG ------
    cent = CentralDB(
        host="172.16.0.186",
        database="ibg_jgp",
        user="postgres",
        password="Nmnv@12021976"
    )

    opc = OpcDB(
        host="192.168.33.42",
        database="ibg_jgp",
        user="postgres",
        password="Nmnv@12021977"
    )

    tables = ['runfloattable', 'floattable']
    print("[INFO] Available source tables:", tables)
    BATCH_SIZE = 5000

    # while True:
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
                print_memory(f"After fetchall - {tbl}")
                
                if not rows:
                    print(f"  [INFO] No new rows for {tbl}")
                    continue

                # for chunk in chunked(rows, BATCH_SIZE):
                #     print(f"  [INFO] Inserting chunk of {len(chunk)} rows...")
                #     cent.insert_rows_jsonb(tbl, chunk)
                for chunk_no, chunk in enumerate(chunked(rows, BATCH_SIZE), start=1):
                    print_memory(f"Before chunk {chunk_no}")
                    print(f"  [INFO] Inserting chunk of {len(chunk)} rows...")
                    cent.insert_rows_jsonb(tbl, chunk)
                    print_memory(f"After chunk {chunk_no}")

    except Exception as e:
        print(f"[ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Error is:", e)
        email.send_email(filename=current_file_path, message='[ERROR] In Main Method:- \n' + str(e))

    finally:
        opc.close()
        cent.close()
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Cycle complete. Restarting in 30 minutes...\n")
        # time.sleep(300)

if __name__ == "__main__":
    main()
