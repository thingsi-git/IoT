import pandas as pd
import numpy as np
import psycopg2
from urllib.parse import quote_plus
from sqlalchemy import create_engine, Table, MetaData
from sqlalchemy.dialects.postgresql import insert
from datetime import datetime, timedelta
from mail import ErrorNotificationService
import os

email = ErrorNotificationService()
curr_file_path = os.path.abspath(__file__)

SILONO_TO_BIN = {
    'SS01': 1, 'SS02': 2, 'SS04': 4, 'SS03': 3, 'SS05': 5, 'SS06': 6, 'B01_1': 7,'B01_2': 8, 'B01_3': 9, 'B01_4': 10, 
    'B01_5': 11, 'B01_6': 12, 'B01_7': 13, 'B01_8': 14, 'B01_9': 15, 'WT_1': 16, 'OT_5': 17, 'OT_6': 18, 'M03': 19,
    'M04': 20, 'M05': 21, 'M06': 22, 'Y01': 23, 'Y02': 24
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
        self.cur = self.conn.cursor()
        self.engine = create_engine(
            f"postgresql+psycopg2://{self.user}:{self.sqpassword}@{self.host}:{self.port}/{self.database}"
        )
        print("[INFO] Database connection established and engine created.")

    def close(self):
        if hasattr(self, 'conn') and self.conn:
            self.conn.close()
        if self.engine:
            self.engine.dispose()
        print("[INFO] Database connection closed and engine disposed.")

    def get_transformable_batches(self):
        """
        Select batches to be transformed:
        - flag = 0
        - all materials available
        - batch quantity >= recipe batch quantity - 10%
        - or batch has been pending for > 4 hours
        """
        query = """
            WITH eligible_batches AS (
                -- Step 1: Select candidate batches based on flag, material count, and batch quantity
                SELECT 
                    b.batchno,
                    b.recipe,
                    b.batchstarttime,
                    b.binstoptime,
                    b.silono,
                    b.matdesc,
                    b.val,
                    b.ts,
                    COUNT(*) OVER (PARTITION BY b.batchno) AS batch_material_count,
                    r.item_count AS recipe_material_count,
                    r.batch_qty AS recipe_batch_qty,
                    SUM(b.val) OVER (PARTITION BY b.batchno) AS batchqty
                FROM batchqtytable1 b
                LEFT JOIN recipe_batch_info r
                    ON r.recipe_name = b.recipe
                WHERE b.flag = 0
            )
                SELECT *
                FROM eligible_batches
                WHERE 
                    batch_material_count = recipe_material_count
                    AND (batchqty >= recipe_batch_qty * 0.9
                        OR batchstarttime <= NOW() - INTERVAL '4 hours')
        """
        df = pd.read_sql(query, self.engine)
        return df

    def transform_batches(self, df, bin_mapping, dest_columns):
        """
        Transform row-wise batch data into columnar format.
        Includes batchstarttime and binstoptime for all rows.
        """
        if df.empty:
            return pd.DataFrame(columns=dest_columns)

        df = df.copy()
        df['recipe_name'] = df['recipe']
        df['batch_no'] = df['batchno']
        df['bin_idx'] = df['silono'].map(bin_mapping)
        df = df[~df['bin_idx'].isna()]

        # Pivot bin weights
        pivot_lockwt = df.pivot_table(
            index=['batch_no', 'recipe_name', 'batchstarttime', 'binstoptime'],
            columns='bin_idx',
            values='val',
            aggfunc='first'
        )
        pivot_name = df.pivot_table(
            index=['batch_no', 'recipe_name', 'batchstarttime', 'binstoptime'],
            columns='bin_idx',
            values='matdesc',
            aggfunc='first'
        )

        pivot_lockwt.columns = [f'bin{int(col)}_lockwt' for col in pivot_lockwt.columns]
        pivot_name.columns = [f'bin{int(col)}_name' for col in pivot_name.columns]

        result = pd.concat([pivot_lockwt, pivot_name], axis=1).reset_index()
        result['binstoptime'] = df.groupby('batch_no')['binstoptime'].transform('max')
        for col in dest_columns:
            if col not in result.columns:
                result[col] = np.nan
        result = result[dest_columns]

        return result
    
    def load_to_db(self, df, dest_table):
        """
        Upsert transformed batches into the destination table.
        After successful load, set flag=1 for all source rows of each batch.
        """
        if df.empty:
            print("[INFO] No transformed data to load.")
            return False

        try:
            df = df.astype(object).where(pd.notnull(df), None)
            metadata = MetaData()
            destination = Table(dest_table, metadata, autoload_with=self.engine)
            source = Table("batchqtytable1", metadata, autoload_with=self.engine)

            data = df.to_dict(orient="records")
            stmt = insert(destination).values(data)

            update_cols = {
                c.name: stmt.excluded[c.name]
                for c in destination.columns
                if c.name not in ['batch_no', 'updatedon']
            }

            stmt = stmt.on_conflict_do_update(
                index_elements=['batch_no'],
                set_=update_cols
            )

            with self.engine.begin() as conn:
                # Upsert into destination
                conn.execute(stmt)

                # Set flag=1 for all source rows of transformed batches
                batch_nos = df['batch_no'].dropna().unique().tolist()
                conn.execute(
                    source.update()
                    .where(source.c.batchno.in_(batch_nos))
                    .values(flag=1)
                )

            print(f"[INFO] Loaded {len(df)} transformed batch records and updated flag=1 in source.")
            return True

        except Exception as e:
            print(f"[ERROR] Failed to load transformed data or update flag: {e}")
            email.send_email(filename=curr_file_path, message=f"[ERROR] In Load To DB:- {e}")
            return False


# import time
# from datetime import datetime
# from transform import Transform, SILONO_TO_BIN

def main():
    tf = Transform(
        host='localhost',
        port=5432,
        database='ibg_rajpura',
        user='postgres',
        sqpassword=quote_plus('Nmnv@12021976'),
        pgpassword='Nmnv@12021976'
    )
    tf.connect()

    dest_table = 'rjp_bz_batchqtytable1'
    # run_interval = 15 * 60  # 15 minutes in seconds

    try:
    # while True:
        print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] ETL cycle started.")

        # Step 1: Fetch batches eligible for transformation
        batch_df = tf.get_transformable_batches()
        print(f"[INFO] {len(batch_df)} rows eligible for transformation.")

        if not batch_df.empty:
            # Step 2: Transform batches into columnar format
            dest_cols = pd.read_sql(f"SELECT * FROM {dest_table} LIMIT 1", tf.engine).columns.tolist()
            if 'updatedon' in dest_cols:
                dest_cols.remove('updatedon')

            transformed_df = tf.transform_batches(batch_df, SILONO_TO_BIN, dest_cols)
            print(f"[INFO] Transformed {len(transformed_df)} record(s) from {batch_df['batch_no'].nunique()} batch(es).")

            # Step 3: Load transformed data into destination and update source flag
            tf.load_to_db(transformed_df, dest_table)

        else:
            print("[INFO] No batches to transform in this cycle.")

        print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] ETL cycle completed. Waiting 15 minutes...")
        # time.sleep(run_interval)

    except KeyboardInterrupt:
        print("\n[INFO] ETL process stopped by user.")

    except Exception as e:
        print(f"[ERROR] ETL failed: {e}")
        # You can add email notifications here

    finally:
        tf.close()
        print("[INFO] Database connection closed. ETL terminated.")


if __name__ == "__main__":
    main()