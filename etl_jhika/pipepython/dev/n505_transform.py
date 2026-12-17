import pandas as pd
import time
import numpy as np
import psycopg2
from datetime import timedelta
from sqlalchemy import create_engine
from urllib.parse import quote_plus
from static import get_dest_tbl, get_batch_line, TRANSFORM_TABLE

last_running_date = '2026-01-01 00:00:00'

SILONO_TO_BIN = {
            'B01': 1, 'B02': 2, 'B03': 3, 'B04': 4, 'B05': 5, 'B06': 6, 'B07': 7,
            'B08': 8, 'B09': 9, 'B10': 10, 'B11': 11, 'B12': 12, 'B13': 13, 'B14': 14,
            'B15': 15, 'B16': 16, 'B17': 17, 'A101-1': 18, 'A101-4': 19
        }


class Transform:
    def __init__(self, host, port, database, user, sqpassword, pgpassword):
        self.host = host
        self.port = port
        self.database = database
        self.user = user
        self.sqpassword = sqpassword
        self.pgpassword = pgpassword
        self.engine = None

        
        # self.SILONO_TO_BIN_IDX = {
        #     'B01': 1, 'B02': 2, 'B03': 3, 'B04': 4, 'B05': 5, 'B06': 6,
        #     'B10': 7, 'B11': 8, 'B14': 7, 'B15': 8, 'B07': 9, 'B08': 10,
        #     'B09': 11, 'B12': 12, 'B13': 13, 'B16': 14, 'B17': 15,
        #     'A101-1': 16, 'A101-4': 17
        # }



        self.OIL_NAMES = ['BLENDED OIL IN HOUSE', 'BLENDED OIL', 'OIL1', 'OIL2', 'OIL3']

        # Columns to drop from the source data as per your instruction
        self.DROP_COLS = [
            'srcpk', 'silobatchno', 'batchstarttime', 'fgbin',
            'targetval', 'bypass', 'matcode', 'updated_on'
        ]

        self.src_table = TRANSFORM_TABLE


    def connect(self):
        self.conn = psycopg2.connect(
            host=self.host, database=self.database,
            user=self.user, password=self.pgpassword, port=self.port)
        print("[INFO] Database connection established.")

        self.cur = self.conn.cursor()
        
        self.engine = create_engine(
            f"postgresql+psycopg2://{self.user}:{self.sqpassword}@{self.host}:{self.port}/{self.database}"
        )
        print("[INFO] SQLAlchemy engine created.")

    def close(self):
        if hasattr(self, 'conn') and self.conn:
            self.conn.close()
            print("[INFO] Database connection closed.")
        if self.engine:
            self.engine.dispose()
            print("[INFO] SQLAlchemy engine disposed.")


    # def get_time_range(self):
    #     with self.conn.cursor() as cur:
    #         cur.execute(f"SELECT MIN(ts), MAX(ts) FROM {self.src_table}")
    #         return cur.fetchone()

    def get_last_timestamp(self, table):
        try:         
            query = f"SELECT ts FROM {table} WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1;"
            self.cur.execute(query)
            result = self.cur.fetchone()
            return result[0] if result and result[0] else None
        
        except psycopg2.Error as e:
            print(f"[DB ERROR] get_last_timestamp({table}): {e}")
            # self.conn.rollback() # Ankit: Is rollback really needed here??
            return None

        except Exception as e:
            print(f"[UNEXPECTED ERROR] get_last_timestamp({table}): {e}")
            return None


    def assign_column(self, row):
        silono = str(row['silono']).strip().upper()
        if silono in self.SILONO_TO_BIN_IDX:
            idx = self.SILONO_TO_BIN_IDX[silono]
            return f'bin{idx}'
        elif any(oil in str(row['matdesc']).upper() for oil in self.OIL_NAMES):
            return f'oil1'  # Adjust for multiple oil bins as needed
        return None

    def process_chunk(self, df, dest_cols):
        # Drop unwanted columns
        df = df.drop(columns=self.DROP_COLS, errors='ignore')
        # Pivot bins/oils
        df['bin_col'] = df.apply(self.assign_column, axis=1)
        pivot_vals = df.pivot_table(
            index=['ts', 'recipe', 'batchno'],
            columns='bin_col',
            values='val',
            aggfunc='first'
        )
        pivot_names = df.pivot_table(
            index=['ts', 'recipe', 'batchno'],
            columns='bin_col',
            values='matdesc',
            aggfunc='first'
        )
        pivot_vals.columns = [f"{col}_lockwt" for col in pivot_vals.columns]
        pivot_names.columns = [f"{col}_name" for col in pivot_names.columns]
        merged = pd.concat([pivot_vals, pivot_names], axis=1).reset_index()
        merged['recipeno'] = np.nan  # Add recipeno as null
        # Make sure output DataFrame has the correct columns (in order)
        for col in dest_cols:
            if col not in merged.columns:
                merged[col] = np.nan
        result = merged[dest_cols]
        return result

    def load_to_db(self, df, dest_table):
        df.to_sql(dest_table, self.engine, if_exists='append', index=False)


    def transform_batches(self, df, bin_mapping, dest_columns):
        """Transform the row-wise DataFrame to destination (columnar) format."""
        df['recipe_name'] = df['recipe']
        df['batch_no'] = df['batchno']
        df['bin_idx'] = df['silono'].map(bin_mapping)
        df = df[~df['bin_idx'].isna()]
        pivot_lockwt = df.pivot_table(
            index=['ts', 'recipe_name', 'batch_no'],
            columns='bin_idx',
            values='val',
            aggfunc='first'
        )
        pivot_name = df.pivot_table(
            index=['ts', 'recipe_name', 'batch_no'],
            columns='bin_idx',
            values='matdesc',
            aggfunc='first'
        )
        pivot_lockwt.columns = [f'bin{int(col)}_lockwt' for col in pivot_lockwt.columns]
        pivot_name.columns = [f'bin{int(col)}_name' for col in pivot_name.columns]
        result = pd.concat([pivot_lockwt, pivot_name], axis=1).reset_index()
        for col in dest_columns:
            if col not in result.columns:
                result[col] = np.nan
        result = result[dest_columns]
        return result




def run():
    tf = Transform(
        host='localhost',
        port=5432,
        database='ibg_jhika',
        user='postgres',
        sqpassword=quote_plus('Nmnv@12021976'),
        pgpassword='Nmnv@12021976'
    )
    tf.connect()
    try:
        while True:
            for tbl in tf.src_table:
                # Get destination table column order (using a dummy select)
                dest_tbl = get_dest_tbl(tbl)
                print(f"[INFO] Processing table: {tbl} -> {dest_tbl}")
                # line_name = get_batch_line(tbl)
                # print(f"[INFO] Corresponding line name: {line_name}")
                dest_cols = pd.read_sql(f"SELECT * FROM {dest_tbl} LIMIT 1", tf.conn).columns.tolist()
                print(dest_cols)
                
                last_ts = tf.get_last_timestamp(dest_tbl) #to get the line specific min time from recipe table
                print(f"[INFO] Last timestamp in destination table: {last_ts}")
                if not last_ts:
                    print("[INFO] No timestamp found in destination table, using default start time: ", last_running_date)
                    query = f"""
                    SELECT * FROM {tbl}
                    WHERE ts >= %s
                    """
                    chunk_df = pd.read_sql(query, tf.engine, params=(last_running_date,))
                    print(f"[INFO] Retrieved {len(chunk_df)} records from source table {tbl} starting from {last_running_date}.")
                    # print(f"[DEBUG] {chunk_df.head(10)}")
                else:
                    print(f"[INFO] Last timestamp in destination table: {last_ts}")
                    query = f"""
                        SELECT * FROM {tbl}
                        WHERE ts >= %s
                    """
                    chunk_df = pd.read_sql(query, tf.conn, params=(last_ts))
                    
                if chunk_df.empty:
                    print(f"[INFO] No records after {last_ts} in table {tbl}. Skipping.")
                
                else:
                    # transformed = tf.process_chunk(chunk_df, SILONO_TO_BIN, dest_cols)
                    transformed = tf.transform_batches(chunk_df, SILONO_TO_BIN, dest_cols)
                    print(f"[INFO] Writing {len(transformed)} records to {dest_tbl}")
                    # pd.set_option('display.max_columns', None)  # Show all columns
                    # pd.set_option('display.width', 1000)        # Widen the display
                    # print(chunk_df.head())
                    # print(f"[DEBUG] {transformed.head(1)}")
                    tf.load_to_db(transformed, dest_tbl)
            print("[INFO] Transformation Cycle complete. Sleeping for 30 minutes...")
            time.sleep(1800)
            print("[INFO] ETL process complete.")
    finally:
        tf.close()



if __name__ == "__main__":
    run()
