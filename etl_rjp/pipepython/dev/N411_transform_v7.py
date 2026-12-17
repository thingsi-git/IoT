import pandas as pd
import psycopg2
from sqlalchemy import create_engine
import time
from datetime import timedelta
import numpy as np
from urllib.parse import quote_plus
from mail import ErrorNotificationService
import os
from N411_rev_post_to_sap import main    # Replace file name Prod / Dev
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import Table, MetaData


email = ErrorNotificationService()
curr_file_path = os.path.abspath(__file__)


last_running_date = '2026-01-01 00:00:00'

SILONO_TO_BIN = {
    'D01': 1, 'D02': 2, 'D03': 3, 'D04': 4, 'D05': 5, 'D06': 6, 'D07': 7,'D08': 8, 'D09': 9, 'D10': 10, 
    'D11': 11, 'D12': 12, 'D13': 13, 'D14': 14, 'D15': 15, 'D16': 16, 'D17': 17
}

# SILONO_TO_BIN = {
#     'D01': 1, 'D02': 2, 'D03': 3, 'D04': 4, 'D05': 5, 'D06': 6, 'D07': 7,'D08': 8, 'D09': 9, 'D10': 10, 
#     'D11': 11, 'D12': 12, 'D13': 13, 'M01': 14, 'M02': 15, 'M03': 16, 'M04': 17
# }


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


    # def get_last_timestamp(self, table):
    #     try:         
    #         query = f"SELECT ts FROM {table} WHERE ts IS NOT NULL ORDER BY ts DESC LIMIT 1;"
    #         self.cur.execute(query)
    #         result = self.cur.fetchone()
    #         return result[0] if result and result[0] else None
        
    #     except psycopg2.Error as e:
    #         print(f"[DB ERROR] get_last_timestamp({table}): {e}")
    #         # email.send_email(filename=curr_file_path, message='[ERROR] In Get Last TimeStamp Method:- \n' + str(e), table_name=table)
    #         return None

    #     except Exception as e:
    #         print(f"[UNEXPECTED ERROR] get_last_timestamp({table}): {e}")
    #         email.send_email(filename=curr_file_path, message='[ERROR] In Get Last TimeStamp Method:- \n' + str(e), table_name=table)
    #         return None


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
        """
        Upsert transformed batches into the destination table and mark every
        source row of those batches as processed (t_flag = 1).

        Both operations run in one database transaction. If either operation
        fails, the destination upsert and source t_flag update are rolled back.
        """
        if df.empty:
            print("[INFO] No transformed records available to load.")
            return False

        try:
            df = df.astype(object).where(pd.notnull(df), None)
            batch_nos = df['batch_no'].dropna().unique().tolist()

            if not batch_nos:
                print("[INFO] No valid batch numbers found in transformed data.")
                return False

            metadata = MetaData()
            destination = Table(dest_table, metadata, autoload_with=self.engine)
            source = Table("batchqtytable1", metadata, autoload_with=self.engine)

            data = df.to_dict(orient="records")
            stmt = insert(destination).values(data)

            update_cols = {
                column.name: stmt.excluded[column.name]
                for column in destination.columns
                if column.name not in ["batch_no", "updatedon"]
            }

            stmt = stmt.on_conflict_do_update(
                index_elements=['batch_no'],
                set_=update_cols
            )

            with self.engine.begin() as conn:
                conn.execute(stmt)
                conn.execute(
                    source.update()
                    .where(source.c.batchno.in_(batch_nos))
                    .values(flag=1)
                )

            print(
                f"[INFO] Data loaded successfully "
                # f"for {len(batch_no)} transformed batch(es)."
            )
            return True

        except Exception as e:
            print(f"[ERROR] Error while loading data: {e}")
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Load To DB Method:- \n' + str(e)
            )
            return False


    def transform_batches(self, df, bin_mapping, dest_columns):
        """Transform row-wise source data into one destination row per batch."""

        df = df.copy()

        required_columns = {
            'batchno',
            'recipe',
            'silono',
            'val',
            'matdesc',
            'ts',
            'batchstarttime'
        }

        missing_columns = required_columns - set(df.columns)

        if missing_columns:
            raise ValueError(
                f"Missing required source columns: {sorted(missing_columns)}"
            )

        # Preserve one batchstarttime value per batch
        batch_start_time_map = (
            df.groupby('batchno')['batchstarttime']
            .min()
            .to_dict()
        )

        # Select one common timestamp for each batch.
        batch_ts_series = (
            df.groupby('batchno')['ts']
            .min()
        )

        # Fallback to earliest batchstarttime when ts is NULL
        fallback = (
            df.groupby('batchno')['batchstarttime']
            .max()
        )

        # Fill missing ts with batchstarttime
        batch_ts_series = batch_ts_series.fillna(fallback)

        # Convert to dictionary
        batch_ts_map = batch_ts_series.to_dict()

        # Map back to every row
        df['batch_ts'] = df['batchno'].map(batch_ts_map)

        df['recipe_name'] = df['recipe']
        df['batch_no'] = df['batchno']
        df['bin_idx'] = df['silono'].map(bin_mapping)

        unmapped_silos = (
            df.loc[df['bin_idx'].isna(), 'silono']
            .dropna()
            .astype(str)
            .unique()
        )

        if len(unmapped_silos) > 0:
            print(
                f"[WARNING] Unmapped silos skipped: "
                f"{sorted(unmapped_silos.tolist())}"
            )

        df = df[~df['bin_idx'].isna()].copy()

        # print(df[['batchno','ts','batchstarttime','batch_ts']])
        
        pivot_lockwt = df.pivot_table(
            index=['batch_ts', 'recipe_name', 'batch_no'],
            columns='bin_idx',
            values='val',
            aggfunc='first'
        )

        pivot_name = df.pivot_table(
            index=['batch_ts', 'recipe_name', 'batch_no'],
            columns='bin_idx',
            values='matdesc',
            aggfunc='first'
        )

        pivot_lockwt.columns = [
            f'bin{int(col)}_lockwt'
            for col in pivot_lockwt.columns
        ]

        pivot_name.columns = [
            f'bin{int(col)}_name'
            for col in pivot_name.columns
        ]

        result = pd.concat(
            [pivot_lockwt, pivot_name],
            axis=1
        ).reset_index()

        # Rename selected common timestamp to destination column name
        result = result.rename(columns={'batch_ts': 'ts'})

        # Add batchstarttime to transformed records
        result['batchstarttime'] = result['batch_no'].map(
            batch_start_time_map
        )

        for col in dest_columns:
            if col not in result.columns:
                result[col] = np.nan

        result = result[dest_columns]

        # Safety validation: destination must have one record per batch
        duplicate_batches = result[
            result.duplicated(subset=['batch_no'], keep=False)
        ]

        if not duplicate_batches.empty:
            duplicate_values = (
                duplicate_batches['batch_no']
                .drop_duplicates()
                .tolist()
            )

            raise ValueError(
                f"Transformation produced duplicate destination rows "
                f"for batch numbers: {duplicate_values}"
            )

        return result


    # def transform_batches(self, df, bin_mapping, dest_columns):
    #     """Transform row-wise source data into one destination row per batch."""

    #     df = df.copy()

    #     required_columns = {
    #         'batchno',
    #         'recipe',
    #         'silono',
    #         'val',
    #         'matdesc',
    #         'ts',
    #         'batchstarttime'
    #     }

    #     missing_columns = required_columns - set(df.columns)

    #     if missing_columns:
    #         raise ValueError(
    #             f"Missing required source columns: {sorted(missing_columns)}"
    #         )

    #     # Preserve one batchstarttime value per batch
    #     batch_start_time_map = (
    #         df.groupby('batchno')['batchstarttime']
    #         .min()
    #         .to_dict()
    #     )

    #     # Select one common timestamp for each batch.
    #     # Prefer the earliest valid ts.
    #     batch_ts_map = (
    #         df.groupby('batchno')['ts']
    #         .min()
    #         .to_dict()
    #     )

    #     df['batch_ts'] = df['batchno'].map(batch_ts_map)

    #     # If the complete batch has no valid ts, use batchstarttime
    #     df['batch_ts'] = df['batch_ts'].fillna(df['batchstarttime'])

    #     df['recipe_name'] = df['recipe']
    #     df['batch_no'] = df['batchno']
    #     df['bin_idx'] = df['silono'].map(bin_mapping)

    #     unmapped_silos = (
    #         df.loc[df['bin_idx'].isna(), 'silono']
    #         .dropna()
    #         .astype(str)
    #         .unique()
    #     )

    #     if len(unmapped_silos) > 0:
    #         print(
    #             f"[WARNING] Unmapped silos skipped: "
    #             f"{sorted(unmapped_silos.tolist())}"
    #         )

    #     df = df[~df['bin_idx'].isna()].copy()

    #     print(df[['batchno','ts','batch_ts']])
        
    #     pivot_lockwt = df.pivot_table(
    #         index=['batch_ts', 'recipe_name', 'batch_no'],
    #         columns='bin_idx',
    #         values='val',
    #         aggfunc='first'
    #     )

    #     pivot_name = df.pivot_table(
    #         index=['batch_ts', 'recipe_name', 'batch_no'],
    #         columns='bin_idx',
    #         values='matdesc',
    #         aggfunc='first'
    #     )

    #     pivot_lockwt.columns = [
    #         f'bin{int(col)}_lockwt'
    #         for col in pivot_lockwt.columns
    #     ]

    #     pivot_name.columns = [
    #         f'bin{int(col)}_name'
    #         for col in pivot_name.columns
    #     ]

    #     result = pd.concat(
    #         [pivot_lockwt, pivot_name],
    #         axis=1
    #     ).reset_index()

    #     # Rename selected common timestamp to destination column name
    #     result = result.rename(columns={'batch_ts': 'ts'})

    #     # Add batchstarttime to transformed records
    #     result['batchstarttime'] = result['batch_no'].map(
    #         batch_start_time_map
    #     )

    #     for col in dest_columns:
    #         if col not in result.columns:
    #             result[col] = np.nan

    #     result = result[dest_columns]

    #     # Safety validation: destination must have one record per batch
    #     duplicate_batches = result[
    #         result.duplicated(subset=['batch_no'], keep=False)
    #     ]

    #     if not duplicate_batches.empty:
    #         duplicate_values = (
    #             duplicate_batches['batch_no']
    #             .drop_duplicates()
    #             .tolist()
    #         )

    #         raise ValueError(
    #             f"Transformation produced duplicate destination rows "
    #             f"for batch numbers: {duplicate_values}"
    #         )

    #     return result


def run():
    tf = Transform(
        host='localhost',
        port=5432,
        database='ibg_rajpura',
        user='postgres',
        sqpassword=quote_plus('Nmnv@12021976'),
        pgpassword='Nmnv@12021976'
    )
    tf.connect()
    try:
        src_tbl = "batchqtytable1"
        dest_tbl = "rjp_bz_batchqtytable1"
        print(f"\n[INFO] Processing table: {src_tbl} -> {dest_tbl}")

        dest_cols = pd.read_sql(f"SELECT * FROM {dest_tbl} LIMIT 1", tf.engine).columns.tolist()
        dest_cols.remove('updatedon')
        # print(dest_cols)
        
        # query = f"""
        #         WITH posted AS (
        #             -- Last successfully posted batch
        #             SELECT
        #                 COALESCE(MAX(batch_number), 0) AS batch_posted
        #             FROM rjp_reverse_posting_sap
        #             WHERE processing_required = 0
        #         ),
                
        #         batch_summary AS (
        #             -- Batch-level status after last posted batch
        #             SELECT
        #                 b.batchno,
        #                 MAX(b.updated_on) AS last_updated_on,
        #                 COUNT(*) AS total_rows,
        #                 COUNT(b.binstoptime) AS rows_with_binstoptime
        #             FROM batchqtytable1 b
        #             CROSS JOIN posted p
        #             WHERE b.batchno > p.batch_posted
        #             GROUP BY b.batchno
        #         ),
                
        #         ranked_batches AS (
        #             -- Rank batches newest to oldest
        #             SELECT
        #                 batchno,
        #                 last_updated_on,
        #                 total_rows,
        #                 rows_with_binstoptime,
        #                 DENSE_RANK() OVER (
        #                     ORDER BY batchno DESC
        #                 ) AS batch_rank
        #             FROM batch_summary
        #         ),
                
        #         eligible_batches AS (
        #             -- Remove latest 10 active batches unless they are stable
        #             SELECT *
        #             FROM ranked_batches
        #             WHERE
        #                 batch_rank > 10
        #                 OR last_updated_on <= CURRENT_TIMESTAMP - INTERVAL '4 hours'
        #         ),
                
        #         sequential_batches AS (
        #             -- Find first incomplete batch
        #             SELECT
        #                 batchno,
        #                 MIN(
        #                     CASE
        #                         WHEN total_rows = rows_with_binstoptime
        #                         THEN 1
        #                         ELSE 0
        #                     END
        #                 ) OVER (
        #                     ORDER BY batchno
        #                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        #                 ) AS can_process
        #             FROM eligible_batches
        #         )
                
        #         SELECT b.*
        #         FROM batchqtytable1 b
        #         JOIN sequential_batches sb
        #             ON sb.batchno = b.batchno
        #         WHERE sb.can_process = 1
        #         ORDER BY
        #             b.batchno,
        #             b.silono;
        # """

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
                        OR batchstarttime <= NOW() - INTERVAL '4 hours')"""

        chunk_df = pd.read_sql(query, tf.engine)
        print(
            f"\n[INFO] Retrieved {len(chunk_df)} source rows belonging to "
            f"eligible batches after the last posted batch, excluding "
            f"the latest 10 batches."
        )
        # exit(0)
        if chunk_df.empty:
            print("\n[INFO] No complete pending batches found. Skipping transformation.")
        else:
            eligible_batches = chunk_df['batchno'].nunique()
            transformed = tf.transform_batches(chunk_df, SILONO_TO_BIN, dest_cols)
            print(
                f"\n[INFO] Transformed {len(transformed)} record(s) from "
                f"{eligible_batches} complete batch(es)."
            )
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
        time.sleep(10)
        main()


if __name__ == "__main__":
    run()
