import psycopg2
import json
import time
from decimal import Decimal
from datetime import datetime, timedelta
from static import get_table_schema, get_proc_name, TABLE_LIST, CENTRAL_CREDS, OPC_CREDS
from mail import ErrorNotificationService


email = ErrorNotificationService()
current_file_path = "home/plcadmin/etl_jjp/pipepython/prod/main.py"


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
            if not table in ('runtagtable', 'energy_tagtable', 'totalizer_tagtable'):
                table_column = 'batchstarttime' if table == 'batchqtytable1' else 'ts'
                query = f"SELECT {table_column} FROM {table} WHERE {table_column} IS NOT NULL ORDER BY {table_column} DESC LIMIT 1;"
                self.cur.execute(query)
                result = self.cur.fetchone()
                return result[0] if result and result[0] else None
        
        except Exception as e:
            print(f"  [UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] get_last_timestamp({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Get Last TimeStamp Method:- \n' + str(e))
            return None

    def delete_table_data(self, tbl, tmstmp):
        try:
            print(f"  [INFO] Deleteing data of last 4 hours from the table: {tbl}")
            
            query = f"DELETE FROM {tbl} WHERE ts >= %s;"
            self.cur.execute(query, (tmstmp,))
            deleted_rows = self.cur.rowcount

            print(f"  [INFO] Deleted {deleted_rows} rows from public.{tbl} where ts >= {tmstmp}")
            return deleted_rows

        except psycopg2.Error as e:
            print(
                f"  [DB ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
                f"Failed deleting packing_table2 data: {e}"
            )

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
            print(f"  [UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] While inserting into {table}: {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Insert Rows Jsonb Method:- \n' + str(e), table_name=table)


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
        print(f"  [INFO] Fetching records for table: {table}")
        try:
            full_reload_tables = {
            'tagtable': 'tagtable', 
            'runtagtable': 'run_tagtable',
            }

            timestamp_tables = {
                'batchqtytable1': 'batchstarttime',
                'packingtable': 'ts'
            }

            if last_ts and table in timestamp_tables:
                
                last_ts_4 = last_ts - timedelta(hours=4)
                timestamp_column = timestamp_tables[table]

                query = f"""
                    SELECT *
                    FROM {table}
                    WHERE {timestamp_column} > %s
                """
                print(f"  [INFO] Executing query for {table} with last_ts: {last_ts_4}")
                self.cur.execute(query, (last_ts_4,))

            elif last_ts is None and table in timestamp_tables:
                return None

            else:
                # Full fetch for master/static tables
                query = f"SELECT * FROM {table}"
                self.cur.execute(query)

            rows = self.cur.fetchall()
            return rows

        except Exception as e:
            print(f"  [UNEXPECTED ERROR {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Fetch Table Data({table}): {e}")
            email.send_email(filename=current_file_path, message='[ERROR] In Fetch Table Data Method:- \n' + str(e), table_name=table)
        




# ------------- ETL Orchestration -------------
def main():

    print(
        "\n------------------------------------ "
        "N446 JAJJPUR ETL Main Pipeline Started "
        "-------------------------------------- "
    )

    cent = CentralDB()
    opc = OpcDB()
    tables = TABLE_LIST
    print("\n[INFO] Available source tables:", tables)
    BATCH_SIZE = 5000
    error_count = 0
    ERROR_THRESHOLD = 2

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
                
                if tbl == 'packingtable':
                    last_ts_4 = last_ts - timedelta(hours=4)
                    cent.delete_table_data(tbl, last_ts_4)

                for chunk in chunked(rows, BATCH_SIZE):
                    print(f"  [INFO] Inserting chunk of {len(chunk)} rows...")
                    cent.insert_rows_jsonb(tbl, chunk)

    except Exception as e:
        print(f"\n[FATAL ERROR]: {e}")
        error_count += 1
        print(f"[ERROR COUNT]: {error_count}")
        if error_count >= ERROR_THRESHOLD:
            email.send_email(filename=current_file_path, message='[ERROR] In Main:- \n' + str(e))
            error_count = 0

    finally:
        opc.close()
        cent.close()
        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: Cycle complete. Restarting in 30 minutes...\n")
        # time.sleep(300)  # Wait before next cycle

if __name__ == "__main__":
    main()
