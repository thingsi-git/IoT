import pandas as pd
import time
import numpy as np
import psycopg2
from datetime import timedelta
from sqlalchemy import create_engine
from urllib.parse import quote_plus
from mail import ErrorNotificationService
import os
from N421_rev_post_to_sap import main    # Change File In Prod / Dev
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import Table, MetaData


email = ErrorNotificationService()
curr_file_path = os.path.abspath(__file__)


last_running_date = '2026-01-01 00:00:00'

# SILONO_TO_BIN = {
#     'B01_1': 1, 'B01_2': 2, 'B01_3': 3, 'B01_4': 4, 'B01_5': 5, 'B01_6': 6, 'B01_7': 7,'B01_8': 8, 'B01_9': 9, 'M03': 10, 
#     'M04': 11, 'M05': 12, 'M06': 13, 'OT_5': 14, 'OT_6': 15, 'SS01': 16, 'SS02': 17, 'SS03': 18, 'SS04': 19,
#     'SS05': 20, 'SS06': 21, 'WT_1': 22
# }


SILONO_TO_BIN = {
    'SS01': 1, 'SS02': 2, 'SS04': 3, 'SS03': 4, 'SS05': 5, 'SS06': 6, 'B01_1': 7,'B01_2': 8, 'B01_3': 9, 'B01_4': 10, 
    'B01_5': 11, 'B01_6': 12, 'B01_7': 13, 'B01_8': 14, 'B01_9': 15, 'WT_1': 16, 'OT_5': 17, 'OT_6': 18, 'M03': 19,
    'M04': 20, 'M05': 21, 'M06': 22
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
            print("\n[INFO] Database connection closed.")
        if self.engine:
            self.engine.dispose()
            print("[INFO] SQLAlchemy engine disposed.")


    def get_last_timestamp(self, table):
        try:         
            query = f"SELECT ts FROM {table} WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1;"
            self.cur.execute(query)
            result = self.cur.fetchone()
            return result[0] if result and result[0] else None
        
        except psycopg2.Error as e:
            print(f"[DB ERROR] get_last_timestamp({table}): {e}")
            # email.send_email(filename=curr_file_path, message='[ERROR] In Get Last TimeStamp Method:- \n' + str(e), table_name=table)
            return None

        except Exception as e:
            print(f"[UNEXPECTED ERROR] get_last_timestamp({table}): {e}")
            email.send_email(filename=curr_file_path, message='[ERROR] In Get Last TimeStamp Method:- \n' + str(e), table_name=table)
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
        try :
            df = df.astype(object).where(pd.notnull(df), None)

            metadata = MetaData()
            table = Table(dest_table, metadata, autoload_with=self.engine)

            data = df.to_dict(orient="records")

            stmt = insert(table).values(data)

            update_cols = {
                c.name: stmt.excluded[c.name]
                for c in table.columns
                if c.name != "batch_no"
            }

            stmt = stmt.on_conflict_do_update(
                index_elements=['batch_no'],
                set_=update_cols
            )

            with self.engine.begin() as conn:
                conn.execute(stmt)
        except Exception as e:
            print(f"[ERROR] Error Get While Load Data to DB is:- {e}")
            email.send_email(filename=curr_file_path, message='[ERROR] In Load To DB Method:- \n' + str(e))
        finally:
            print("Data Loaded Successfully.")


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
        database='ibg_sira',
        user='postgres',
        sqpassword=quote_plus('Nmnv@12021976'),
        pgpassword='Nmnv@12021976'
    )
    tf.connect()
    try:
        tbl = "batchqtytable1"
        dest_tbl = "sira_bz_batchqtytable1"
        print(f"\n[INFO] Processing table: {tbl} -> {dest_tbl}")

        dest_cols = pd.read_sql(f"SELECT * FROM {dest_tbl} LIMIT 1", tf.engine).columns.tolist()
        dest_cols.remove('updatedon')
        print(dest_cols)
        
        last_ts = tf.get_last_timestamp(dest_tbl) # To get the line specific min time from recipe table
        print(f"\n[INFO] Last timestamp in destination table: {last_ts}")
        
        if not last_ts:
            print("\n[INFO] No timestamp found in destination table, using default start time: ", last_running_date)
            query = f"""
            SELECT * FROM {tbl}
            WHERE ts >= %s
            """
            chunk_df = pd.read_sql(query, tf.engine, params=(last_running_date,))
            print(f"[INFO] Retrieved {len(chunk_df)} records from source table {tbl} starting from {last_running_date}.")
            # print(f"[DEBUG] {chunk_df.head(10)}")
        else:
            query = f"""
                SELECT * FROM {tbl}
                WHERE ts > %s
            """
            chunk_df = pd.read_sql(query, tf.engine, params=(last_ts,))
            print(f"[INFO] Retrieved {len(chunk_df)} records from source table {tbl} starting from {last_ts}.")
            # print(f"[DEBUG] {chunk_df.head(5)}")
            
        if chunk_df.empty:
            print(f"\n[INFO] No records after {last_ts} in table {tbl}. Skipping.")
        
        else:
            transformed = tf.transform_batches(chunk_df, SILONO_TO_BIN, dest_cols)
            print(f"\n[INFO] Writing {len(transformed)} records to {dest_tbl}")
            # print(f"[DEBUG] {transformed.head(5)}")
            tf.load_to_db(transformed, dest_tbl)   
        
        print("\n[INFO] Transformation Cycle complete.")
        
    
    except psycopg2.Error as e:
        print(f"[DB ERROR]: {e}")
        # email.send_email(filename=curr_file_path, message='[ERROR] In Run Method:- \n' + str(e))
    except Exception as e:
        print("[ERROR] Error is:", e)
        email.send_email(filename=curr_file_path, message='[ERROR] In Run Method:- \n' + str(e))
    finally:
        tf.close()
        print("\n[END] ETL process complete.")
        print(f"\n[Waiting] Waiting to execute the Reverse Posting.... ")
        time.sleep(15)
        main()



if __name__ == "__main__":
    run()
