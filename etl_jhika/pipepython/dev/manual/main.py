import psycopg2
import json
import time
from decimal import Decimal
from datetime import datetime, timedelta
from static import get_table_schema, get_proc_name, TABLE_LIST, CENTRAL_CREDS, OPC_CREDS
# from mail import ErrorNotificationService
import os


# email_notify = ErrorNotificationService()
# current_file_path = 'Central_Server/etl_jhika/pipepython/build/main.bin'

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

# ------------- Central Server Handler -------------
class CentralDB:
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


    # def get_last_timestamp(self, table):
    #     try:         
    #         today = datetime.now()
    #         seven_days = today - timedelta(days=7)
    #         query = f"SELECT ts FROM {table} WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1;"
    #         self.cur.execute(query)
    #         result = self.cur.fetchone()
    #         return result[0] if result and result[0] else seven_days
        
    #     except psycopg2.Error as e:
    #         print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
    #         return None

    #     except Exception as e:
    #         print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
    #         return None

    def get_last_timestamp(self, table):
        try:
            if table in ("tagtable", "run_tagtable"):
                return None

            today = datetime.now()
            seven_days = today - timedelta(days=7)

            query = f"SELECT ts FROM {table} WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1;"
            self.cur.execute(query)
            result = self.cur.fetchone()
            return result[0] if result and result[0] else seven_days

        except psycopg2.Error as e:
            print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
            return None


    def insert_rows_jsonb(self, table, rows):
        try:
            proc_name = get_proc_name(table)
            print(f"  [INFO] Insert procedure for {table} is: {proc_name}")
            if not proc_name:
                print(f"[ERROR] No insert proc found for table {table}")
                return
            columns = get_table_schema(table)
            json_rows = json.dumps(rows_to_json_dicts(rows, columns))
            # print(f"[DEBUG] Inserting rows JSON: {json_rows[:1000]}...")  # Print first 100 chars

            self.cur.execute(f"CALL {proc_name}(%s);", (json_rows,))
            self.conn.commit()
            print(f"  [INFO] Inserted {len(rows)} rows into {table} via {proc_name}")
        
        except psycopg2.Error as e:
            self.conn.rollback()
            print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] General DB error during insert into {table}: {e}")
            # email_notify.send_email(current_file_path, e, table)

        except Exception as e:
            print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] While inserting into {table}: {e}")
            # email_notify.send_email(current_file_path, e, table)


# ------------- OPC Handler -------------
class OpcDB:
    def __init__(self):
        self.host = OPC_CREDS['host']
        self.database = OPC_CREDS['database']
        self.user = OPC_CREDS['user']
        self.password = OPC_CREDS['password']
        self.port = OPC_CREDS['port']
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
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: OPC server connection closed...")


    # def fetch_table_data(self, table, last_ts=None):
    #     try:
    #         if last_ts:
    #             query = f"SELECT * FROM {table} WHERE ts > %s"
    #             self.cur.execute(query, (last_ts,))
    #         else:
    #             print(f"[INFO] No last timestamp found for table {table}. Fetching all data.")
    #             query = f"SELECT * FROM {table} WHERE ts > %s"
    #             self.cur.execute(query, (datetime(2026, 1, 1),))
    #         rows = self.cur.fetchall()
    #         return rows

    #     except psycopg2.Error as e:
    #         print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] fetch_table_data({table}): {e}")
    #         email_notify.send_email(current_file_path, e, table)
    #         raise

    #     except Exception as e:
    #         print(f"[UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] fetch_table_data({table}): {e}")
    #         email_notify.send_email(current_file_path, e, table)
    #         raise

    def fetch_table_data(self, table, last_ts=None):
        try:
            if table in ("tagtable", "run_tagtable"):
                query = f"SELECT * FROM {table}"
                self.cur.execute(query)

            elif last_ts:
                query = f"SELECT * FROM {table} WHERE ts > %s"
                self.cur.execute(query, (last_ts,))

            else:
                print(f"[INFO] No last timestamp found for table {table}. Fetching data from 2026-01-01.")
                query = f"SELECT * FROM {table} WHERE ts > %s"
                self.cur.execute(query, (datetime(2026, 1, 1),))

            rows = self.cur.fetchall()
            return rows

        except psycopg2.Error as e:
            print(f"[DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] fetch_table_data({table}): {e}")
            # email_notify.send_email(current_file_path, e, table)
            raise



# ------------- ETL Orchestration -------------

def main():

    print("\n-------------------------------------------- N505 JHIKA ETL Main Pipeline Started --------------------------------------------")

    cent = CentralDB()
    opc = OpcDB()
    
    tables = TABLE_LIST
    print("\n[INFO] Available source tables:", tables)
    BATCH_SIZE = 5000

    while True:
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

                    # for chunk in chunked(rows, BATCH_SIZE):
                    #     cent.insert_rows_jsonb(tbl, chunk)

        except Exception as e:
            print(f"[ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Error is:", e)
            # email_notify.send_email(current_file_path, e)
        finally:
            print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Cycle complete. Restarting in 30 minutes...")
            opc.close()
            cent.close()
            time.sleep(1800)  # Wait before next cycle

if __name__ == "__main__":
    main()
