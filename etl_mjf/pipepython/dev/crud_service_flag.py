import psycopg2
import json
import time

from decimal import Decimal
from datetime import datetime, timedelta

from static import (
    get_table_schema,
    get_proc_name,
    TABLE_LIST,
    CENTRAL_CREDS,
    OPC_CREDS,
)

# from mail import ErrorNotificationService


# email = ErrorNotificationService()
current_file_path = "home/plcadmin/etl_mjf/pipepython/prod/main.py"


# -------------------------------------------------------------------
# ETL flag configuration
# -------------------------------------------------------------------

FLAG_TABLE = "public.crud_service_flag"
CRUD_SERVICE = "N416_MUZAFFARPUR_ETL"

SOURCE_ALLOWED_FLAG = 0
TARGET_ALLOWED_FLAG = 1

FLAG_RETRY_SECONDS = 5
ETL_RESTART_SECONDS = 30


# -------------------------------------------------------------------
# Utility for chunking
# -------------------------------------------------------------------

def chunked(iterable, size):
    """Yield successive size-sized chunks from iterable."""
    for i in range(0, len(iterable), size):
        yield iterable[i:i + size]


# -------------------------------------------------------------------
# Data cleaning/serialization
# -------------------------------------------------------------------

def rows_to_json_dicts(rows, columns):
    """Convert rows to a list of cleaned dictionaries."""
    dicts = []

    for row in rows:
        row_dict = {}

        for i, col in enumerate(columns):
            val = row[i] if i < len(row) else None

            if isinstance(val, datetime):
                val = val.strftime("%Y-%m-%d %H:%M:%S")
            elif isinstance(val, Decimal):
                val = float(val)

            row_dict[col] = val

        dicts.append(row_dict)

    return dicts


# -------------------------------------------------------------------
# Central Server Handler
# -------------------------------------------------------------------

class CentralDB:
    def __init__(self):
        self.host = CENTRAL_CREDS["host"]
        self.database = CENTRAL_CREDS["database"]
        self.user = CENTRAL_CREDS["user"]
        self.password = CENTRAL_CREDS["password"]
        self.port = CENTRAL_CREDS["port"]

        self.conn = None
        self.cur = None

    def connect(self):
        try:
            self.conn = psycopg2.connect(
                host=self.host,
                database=self.database,
                user=self.user,
                password=self.password,
                port=self.port,
            )

            self.cur = self.conn.cursor()

            print(
                f"[INFO "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
                f"Central server connection established..."
            )

        except psycopg2.Error as e:
            print(f"[Connection Error]: {e}")
            raise

    def close(self):
        try:
            if self.cur:
                self.cur.close()
        finally:
            self.cur = None

        try:
            if self.conn:
                self.conn.close()
        finally:
            self.conn = None

        print(
            f"[INFO "
            f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
            f"Central server connection closed..."
        )

    def get_last_timestamp(self, table):
        try:
            if table not in ("tagtable", "run_tagtable"):
                if table == "batchqty_table1":
                    print("running for batchqty table")

                    query = f"""
                        SELECT batchstarttime
                        FROM {table}
                        WHERE batchstarttime IS NOT NULL
                        ORDER BY batchstarttime DESC
                        LIMIT 1;
                    """

                    # print(query)

                    self.cur.execute(query)
                    result = self.cur.fetchone()

                    return (
                        result[0]
                        if result and result[0]
                        else None
                    )

                query = f"""
                    SELECT ts
                    FROM {table}
                    WHERE ts IS NOT NULL
                    ORDER BY ts DESC
                    LIMIT 1;
                """

                self.cur.execute(query)
                result = self.cur.fetchone()

                return (
                    result[0]
                    if result and result[0]
                    else None
                )

            return None

        except psycopg2.Error as e:
            self.conn.rollback()

            print(
                f"[DB ERROR "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] "
                f"get_last_timestamp({table}): {e}"
            )
            raise

        except Exception as e:
            print(
                f"[UNEXPECTED ERROR "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] "
                f"get_last_timestamp({table}): {e}"
            )
            raise

    def delete_table_data(self, tbl, tmstmp):
        try:
            print("deleting")

            query = f"""
                DELETE FROM {tbl}
                WHERE ts >= %s;
            """

            self.cur.execute(query, (tmstmp,))

            deleted_rows = self.cur.rowcount

            print(
                f"[INFO] Deleted {deleted_rows} rows from "
                f"public.{tbl} where ts >= {tmstmp}"
            )

            return deleted_rows

        except psycopg2.Error as e:
            self.conn.rollback()

            print(
                f"[DB ERROR "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
                f"Failed deleting data from {tbl}: {e}"
            )

            raise

    def insert_rows_jsonb(self, table, rows):
        try:
            proc_name = get_proc_name(table)

            print(
                f"  [INFO] Insert procedure for "
                f"{table} is: {proc_name}"
            )

            if not proc_name:
                raise RuntimeError(
                    f"No insert procedure found for table {table}"
                )

            columns = get_table_schema(table)

            json_rows = json.dumps(
                rows_to_json_dicts(rows, columns)
            )

            self.cur.execute(
                f"CALL {proc_name}(%s);",
                (json_rows,),
            )

            self.conn.commit()

            print(
                f"  [INFO] Inserted {len(rows)} rows into "
                f"{table} via {proc_name}"
            )

        except psycopg2.Error as e:
            self.conn.rollback()

            print(
                f"[DB ERROR "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] "
                f"General DB error during insert into "
                f"{table}: {e}"
            )

            raise

        except Exception as e:
            if self.conn:
                self.conn.rollback()

            print(
                f"[UNEXPECTED ERROR "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] "
                f"While inserting into {table}: {e}"
            )

            raise


# -------------------------------------------------------------------
# OPC Handler
# -------------------------------------------------------------------

class OpcDB:
    def __init__(self):
        self.host = OPC_CREDS["host"]
        self.database = OPC_CREDS["database"]
        self.user = OPC_CREDS["user"]
        self.password = OPC_CREDS["password"]
        self.port = OPC_CREDS["port"]

        self.conn = None
        self.cur = None

    def connect(self):
        try:
            self.conn = psycopg2.connect(
                host=self.host,
                database=self.database,
                user=self.user,
                password=self.password,
                port=self.port,
            )

            self.cur = self.conn.cursor()

            print(
                f"[INFO "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
                f"OPC server connection established..."
            )

        except psycopg2.Error as e:
            print(f"[Connection Error]: {e}")
            raise

    def close(self):
        try:
            if self.cur:
                self.cur.close()
        finally:
            self.cur = None

        try:
            if self.conn:
                self.conn.close()
        finally:
            self.conn = None

        print(
            f"[INFO "
            f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
            f"OPC server connection closed..."
        )

    # ---------------------------------------------------------------
    # Flag-table methods
    # ---------------------------------------------------------------

    def ensure_flag_record(self):
        """
        Ensure that the shared ETL flag record exists.

        Initial flag 0 means source executes first.
        """
        try:
            query = f"""
                INSERT INTO {FLAG_TABLE}
                (
                    crud_service,
                    f_flag,
                    ts
                )
                VALUES
                (
                    %s,
                    %s,
                    CURRENT_TIMESTAMP
                )
                ON CONFLICT (crud_service) DO NOTHING;
            """

            self.cur.execute(
                query,
                (
                    CRUD_SERVICE,
                    SOURCE_ALLOWED_FLAG,
                ),
            )

            self.conn.commit()

        except psycopg2.Error:
            self.conn.rollback()
            raise

    def get_service_flag(self):
        """Read the shared ETL flag from the OPC/source database."""
        try:
            query = f"""
                SELECT f_flag, ts
                FROM {FLAG_TABLE}
                WHERE crud_service = %s;
            """

            self.cur.execute(query, (CRUD_SERVICE,))
            result = self.cur.fetchone()

            if not result:
                raise RuntimeError(
                    f"No flag record found for "
                    f"crud_service={CRUD_SERVICE}"
                )

            return result[0], result[1]

        except psycopg2.Error:
            self.conn.rollback()
            raise

    def wait_for_flag(self, expected_flag):
        """
        Wait until the flag matches the expected value.

        Target expects flag 1.
        """
        while True:
            current_flag, flag_ts = self.get_service_flag()

            if current_flag == expected_flag:
                print(
                    f"[FLAG "
                    f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
                    f"Required flag {expected_flag} is available. "
                    f"Current flag timestamp: {flag_ts}"
                )
                return

            print(
                f"[FLAG "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
                f"Current flag is {current_flag}. "
                f"Target requires flag {expected_flag}. "
                f"Retrying in {FLAG_RETRY_SECONDS} seconds..."
            )

            time.sleep(FLAG_RETRY_SECONDS)

    def change_service_flag(self, expected_current_flag, new_flag):
        """
        Change the flag only when the current value matches the
        expected value.
        """
        try:
            query = f"""
                UPDATE {FLAG_TABLE}
                SET
                    f_flag = %s,
                    ts = CURRENT_TIMESTAMP
                WHERE crud_service = %s
                  AND f_flag = %s;
            """

            self.cur.execute(
                query,
                (
                    new_flag,
                    CRUD_SERVICE,
                    expected_current_flag,
                ),
            )

            if self.cur.rowcount != 1:
                self.conn.rollback()

                raise RuntimeError(
                    f"Unable to change flag from "
                    f"{expected_current_flag} to {new_flag}. "
                    f"The current flag may have changed."
                )

            self.conn.commit()

            print(
                f"[FLAG "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
                f"Flag changed from "
                f"{expected_current_flag} to {new_flag}."
            )

        except Exception:
            if self.conn:
                self.conn.rollback()

            raise

    # ---------------------------------------------------------------
    # Existing ETL fetch method
    # ---------------------------------------------------------------

    def fetch_table_data(self, table, last_ts=None):
        try:
            source_tables = {
                "tagtable": "tagtable",
                "run_tagtable": "run_tagtable",
            }

            if last_ts:
                last_ts_1 = last_ts - timedelta(hours=1)

                if table == "batchqty_table1":
                    query = f"""
                        SELECT *
                        FROM {table}
                        WHERE batchstarttime > %s
                    """

                    print(
                        f"Query running to fetch Data: "
                        f"{query} --> {last_ts_1}"
                    )

                    self.cur.execute(query, (last_ts_1,),)

                else:
                    query = f"""
                        SELECT *
                        FROM {table}
                        WHERE ts > %s
                    """

                    print(
                        f"Query running to fetch Data: "
                        f"{query} --> {last_ts_1}"
                    )

                    self.cur.execute(query, (last_ts_1,),)

            elif table in ("tagtable", "run_tagtable"):
                self.cur.execute(
                    f"SELECT * FROM {source_tables[table]}"
                )

            else:
                print(
                    f"[INFO] No last timestamp found for table "
                    f"{table}. Fetching all data since 2026-01-01."
                )

                if table == "batchqty_table1":
                    query = f"""
                        SELECT *
                        FROM {table}
                        WHERE batchstarttime > %s
                    """
                else:
                    query = f"""
                        SELECT *
                        FROM {table}
                        WHERE ts > %s
                    """

                self.cur.execute(query, (datetime(2026, 1, 1),),)
            return self.cur.fetchall()

        except psycopg2.Error as e:
            self.conn.rollback()

            print(
                f"[DB ERROR "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] "
                f"Fetch Table Data Method({table}): {e}"
            )
            raise

        except Exception as e:
            print(
                f"[UNEXPECTED ERROR "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] "
                f"Fetch Table Data Method({table}): {e}"
            )
            raise


# -------------------------------------------------------------------
# ETL Orchestration
# -------------------------------------------------------------------

def main():
    print(
        "\n"
        "-------------------------------------------- "
        "N416 MUZZAFFARPUR ETL Main Pipeline Started "
        "--------------------------------------------"
    )

    cent = CentralDB()
    opc = OpcDB()

    tables = TABLE_LIST

    print("\n[INFO] Available source tables:", tables)

    BATCH_SIZE = 5000
    error_count = 0
    ERROR_THRESHOLD = 2
    
    # exit(0)

    while True:
        cycle_succeeded = False

        print(
            f"\n[INFO "
            f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
            f"Starting target ETL cycle..."
        )
        
        # exit(0)

        try:
            opc.connect()
            opc.ensure_flag_record()
            
            # exit(0)

            opc.wait_for_flag(TARGET_ALLOWED_FLAG)
            cent.connect()

            error_count = 0
            
            # exit(0)

            for tbl in tables:
                print(f"\n[INFO] Processing table: {tbl}")

                last_ts = cent.get_last_timestamp(tbl)

                print(
                    f"  [INFO] Last timestamp for table "
                    f"{tbl} is {last_ts}"
                )

                # rows = opc.fetch_table_data(tbl, last_ts,)

                # print(
                #     f"  [INFO] Got {len(rows)} rows "
                #     f"from OPC server for {tbl}"
                # )

                # if not rows:
                #     print(
                #         f"  [INFO] No new rows for {tbl}"
                #     )
                #     continue

                # # Existing delete logic retained.
                # if tbl == "packing_table":
                #     last_ts_1 = last_ts - timedelta(hours=1)
                #     cent.delete_table_data(tbl, last_ts_1,)

                # for chunk in chunked(rows, BATCH_SIZE):
                #     print(
                #         f"    [INFO] Inserting chunk of "
                #         f"{len(chunk)} rows..."
                #     )

                #     cent.insert_rows_jsonb(tbl, chunk,)

            cycle_succeeded = True

            # Target finished successfully.
            # Return permission to the source ETL.
            
            opc.change_service_flag(
                expected_current_flag=TARGET_ALLOWED_FLAG,
                new_flag=SOURCE_ALLOWED_FLAG,
            )

            print(
                f"\n[SUCCESS "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
                f"Target ETL completed successfully. "
                f"Flag changed to {SOURCE_ALLOWED_FLAG}."
            )

        except Exception as e:
            print(f"\n[FATAL ERROR]: {e}")

            error_count += 1

            print(f"[ERROR COUNT]: {error_count}")

            # Do not reset the flag to 0 if target processing fails.
            # Keeping flag 1 lets the target retry the same cycle.
            print(
                f"[FLAG]: Target cycle failed. "
                f"Flag will remain {TARGET_ALLOWED_FLAG}."
            )

            if error_count >= ERROR_THRESHOLD:
                # email.send_email(
                #     filename=current_file_path,
                #     message="[ERROR] In Main:- \n" + str(e),
                # )

                error_count = 0

        finally:
            cent.close()
            opc.close()

            cycle_status = (
                "successfully"
                if cycle_succeeded
                else "with errors"
            )

            print(
                f"\n[INFO "
                f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}]: "
                f"Target cycle completed {cycle_status}."
            )

            print(
                f"[INFO] Restarting target check in "
                f"{ETL_RESTART_SECONDS} seconds...\n"
            )

            time.sleep(ETL_RESTART_SECONDS)


if __name__ == "__main__":
    main()