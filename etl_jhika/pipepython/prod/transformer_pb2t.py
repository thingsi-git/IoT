# import pandas as pd
# import numpy as np
# from mail import ErrorNotificationService
# import os
# from sqlalchemy.dialects.postgresql import insert
# from sqlalchemy import Table, MetaData


# email = ErrorNotificationService()
# curr_file_path = os.path.abspath(__file__)


# class Transformer:

#     def __init__(self, engine):
#         self.engine = engine

#     def assign_column(self, row):
#         silono = str(row['silono']).strip().upper()
#         if silono in self.SILONO_TO_BIN_IDX:
#             idx = self.SILONO_TO_BIN_IDX[silono]
#             return f'bin{idx}'
#         elif any(oil in str(row['matdesc']).upper() for oil in self.OIL_NAMES):
#             return f'oil1'  # Adjust for multiple oil bins as needed
#         return None

#     def process_chunk(self, df, dest_cols):
#         # Drop unwanted columns
#         df = df.drop(columns=self.DROP_COLS, errors='ignore')
#         # Pivot bins/oils
#         df['bin_col'] = df.apply(self.assign_column, axis=1)
#         pivot_vals = df.pivot_table(
#             index=['ts', 'recipe', 'batchno'],
#             columns='bin_col',
#             values='val',
#             aggfunc='first'
#         )
#         pivot_names = df.pivot_table(
#             index=['ts', 'recipe', 'batchno'],
#             columns='bin_col',
#             values='matdesc',
#             aggfunc='first'
#         )
#         pivot_vals.columns = [f"{col}_lockwt" for col in pivot_vals.columns]
#         pivot_names.columns = [f"{col}_name" for col in pivot_names.columns]
#         merged = pd.concat([pivot_vals, pivot_names], axis=1).reset_index()
#         merged['recipeno'] = np.nan  # Add recipeno as null
#         # Make sure output DataFrame has the correct columns (in order)
#         for col in dest_cols:
#             if col not in merged.columns:
#                 merged[col] = np.nan
#         result = merged[dest_cols]
#         return result

#     def load_to_db(self, df, dest_table):
#         """
#         Upsert transformed batches into the destination table and mark every
#         source row of those batches as processed (t_flag = 1).

#         Both operations run in one database transaction. If either operation
#         fails, the destination upsert and source t_flag update are rolled back.
#         """
#         if df.empty:
#             print("  [INFO] No transformed records available to load!! Exiting the transformer...")
#             return False

#         try:
#             df = df.astype(object).where(pd.notnull(df), None)
#             batch_nos = df['batch_no'].dropna().unique().tolist()

#             if not batch_nos:
#                 print("  [INFO] No valid batch numbers found in transformed data!! Exiting the transformer...")
#                 return False

#             metadata = MetaData()
#             destination = Table(dest_table, metadata, autoload_with=self.engine)
#             source = Table("batchqty_pb2t", metadata, autoload_with=self.engine)

#             data = df.to_dict(orient="records")
#             stmt = insert(destination).values(data)

#             update_cols = {
#                 column.name: stmt.excluded[column.name]
#                 for column in destination.columns
#                 if column.name not in ["batch_no", "updatedon"]
#             }

#             stmt = stmt.on_conflict_do_update(
#                 index_elements=['batch_no', 'recipe_name'],
#                 set_=update_cols
#             )

#             with self.engine.begin() as conn:
#                 conn.execute(stmt)
#                 conn.execute(
#                     source.update()
#                     .where(source.c.batchno.in_(batch_nos))
#                     .values(t_flag=2)
#                 )

#             print(
#                 f"  [INFO] Data loaded successfully!! Exiting the transformer... "
#                 # f"for {len(batch_no)} transformed batch(es)."
#             )
#             return True

#         except Exception as e:
#             print(f"[ERROR] Error while loading data: {e}")
#             email.send_email(
#                 filename=curr_file_path,
#                 message='[ERROR] In Load To DB Method:- \n' + str(e)
#             )
#             return False

#     def transform_batches(self, df, bin_mapping, dest_columns):
#         """Transform row-wise source data into one destination row per batch."""

#         df = df.copy()

#         required_columns = {
#             'batchno',
#             'recipe',
#             'silono',
#             'val',
#             'matdesc',
#             'ts',
#             'batchstarttime'
#         }

#         missing_columns = required_columns - set(df.columns)

#         if missing_columns:
#             raise ValueError(
#                 f"Missing required source columns: {sorted(missing_columns)}"
#             )

#         # Preserve one batchstarttime value per batch
#         batch_start_time_map = (
#             df.groupby('batchno')['batchstarttime']
#             .min()
#             .to_dict()
#         )

#         # Select one common timestamp for each batch.
#         batch_ts_series = (
#             df.groupby('batchno')['ts']
#             .min()
#         )

#         # Fallback to earliest batchstarttime when ts is NULL
#         fallback = (
#             df.groupby('batchno')['batchstarttime']
#             .max()
#         )

#         # Fill missing ts with batchstarttime
#         batch_ts_series = batch_ts_series.fillna(fallback)

#         # Convert to dictionary
#         batch_ts_map = batch_ts_series.to_dict()

#         # Map back to every row
#         df['batch_ts'] = df['batchno'].map(batch_ts_map)

#         df['recipe_name'] = df['recipe']
#         df['batch_no'] = df['batchno']
#         df['bin_idx'] = df['silono'].map(bin_mapping)

#         unmapped_silos = (
#             df.loc[df['bin_idx'].isna(), 'silono']
#             .dropna()
#             .astype(str)
#             .unique()
#         )

#         if len(unmapped_silos) > 0:
#             print(
#                 f"[WARNING] Unmapped silos skipped: "
#                 f"{sorted(unmapped_silos.tolist())}"
#             )

#         df = df[~df['bin_idx'].isna()].copy()

#         # print(df[['batchno','ts','batchstarttime','batch_ts']])

#         pivot_lockwt = df.pivot_table(
#             index=['batch_ts', 'recipe_name', 'batch_no'],
#             columns='bin_idx',
#             values='val',
#             aggfunc='first'
#         )

#         pivot_name = df.pivot_table(
#             index=['batch_ts', 'recipe_name', 'batch_no'],
#             columns='bin_idx',
#             values='matdesc',
#             aggfunc='first'
#         )

#         pivot_lockwt.columns = [
#             f'bin{int(col)}_lockwt'
#             for col in pivot_lockwt.columns
#         ]

#         pivot_name.columns = [
#             f'bin{int(col)}_name'
#             for col in pivot_name.columns
#         ]

#         result = pd.concat(
#             [pivot_lockwt, pivot_name],
#             axis=1
#         ).reset_index()

#         # Rename selected common timestamp to destination column name
#         result = result.rename(columns={'batch_ts': 'ts'})

#         # Add batchstarttime to transformed records
#         result['batchstarttime'] = result['batch_no'].map(
#             batch_start_time_map
#         )

#         for col in dest_columns:
#             if col not in result.columns:
#                 result[col] = np.nan

#         result = result[dest_columns]

#         # Safety validation: destination must have one record per batch
#         duplicate_batches = result[
#             result.duplicated(subset=['batch_no'], keep=False)
#         ]

#         if not duplicate_batches.empty:
#             duplicate_values = (
#                 duplicate_batches['batch_no']
#                 .drop_duplicates()
#                 .tolist()
#             )

#             raise ValueError(
#                 f"Transformation produced duplicate destination rows "
#                 f"for batch numbers: {duplicate_values}"
#             )

#         return result


import pandas as pd
import numpy as np
from mail import ErrorNotificationService
import os
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import Table, MetaData, func

email = ErrorNotificationService()
curr_file_path = os.path.abspath(__file__)

# Silo-to-bin mapping for transformation
SILONO_TO_BIN = {
    "B01": 1,
    "B02": 2,
    "B03": 3,
    "B04": 4,
    "B05": 5,
    "B06": 6,
    "B10": 7,
    "B11": 8,
    "B14": 9,
    "B15": 10,
    "B07": 11,
    "B08": 12,
    "B09": 13,
    "B12": 14,
    "B13": 15,
    "B16": 16,
    "B17": 17,
    "A101-1": 18,
    "A101-4": 19,
}


class Transformer:

    def __init__(self, engine):
        self.engine = engine

    def assign_column(self, row):
        silono = str(row["silono"]).strip().upper()
        if silono in self.SILONO_TO_BIN_IDX:
            idx = self.SILONO_TO_BIN_IDX[silono]
            return f"bin{idx}"
        elif any(oil in str(row["matdesc"]).upper() for oil in self.OIL_NAMES):
            return f"oil1"  # Adjust for multiple oil bins as needed
        return None

    def process_chunk(self, df, dest_cols):
        # Drop unwanted columns
        df = df.drop(columns=self.DROP_COLS, errors="ignore")
        # Pivot bins/oils
        df["bin_col"] = df.apply(self.assign_column, axis=1)
        pivot_vals = df.pivot_table(
            index=["ts", "recipename", "batchno"],
            columns="bin_col",
            values="val",
            aggfunc="first",
        )
        pivot_names = df.pivot_table(
            index=["ts", "recipename", "batchno"],
            columns="bin_col",
            values="matdesc",
            aggfunc="first",
        )
        pivot_vals.columns = [f"{col}_lockwt" for col in pivot_vals.columns]
        pivot_names.columns = [f"{col}_name" for col in pivot_names.columns]
        merged = pd.concat([pivot_vals, pivot_names], axis=1).reset_index()
        merged["recipeno"] = np.nan  # Add recipeno as null
        # Make sure output DataFrame has the correct columns (in order)
        for col in dest_cols:
            if col not in merged.columns:
                merged[col] = np.nan
        result = merged[dest_cols]
        return result

    def load_to_db(self, df, dest_table):
        """
        Atomically:

        1. Upsert PB transformed batch into PB Bronze.
        2. Mark PB Iron rows t_flag = 2.
        3. Mark PB side of logical pair as DONE.
        4. If SB side is also DONE, mark pair READY_TO_POST.

        If any operation fails, everything rolls back.
        """

        if df.empty:
            print("  [INFO] No transformed PB records available to load.")
            return False

        try:

            df = df.astype(object).where(pd.notnull(df), None)

            batch_nos = df["batch_no"].dropna().unique().tolist()

            if not batch_nos:
                print("  [INFO] No valid PB batch numbers found.")
                return False

            metadata = MetaData()

            destination = Table(dest_table, metadata, autoload_with=self.engine)

            source = Table("batchqty_pb2t", metadata, autoload_with=self.engine)

            pair_table = Table("jh_batch_pair_2t", metadata, autoload_with=self.engine)

            # ========================================================
            # BRONZE UPSERT
            # ========================================================

            data = df.to_dict(orient="records")

            stmt = insert(destination).values(data)

            update_cols = {
                column.name: stmt.excluded[column.name]
                for column in destination.columns
                if column.name not in ["batch_no", "updatedon"]
            }

            stmt = stmt.on_conflict_do_update(
                index_elements=["batch_no", "recipe_name"], set_=update_cols
            )

            # ========================================================
            # ONE TRANSACTION
            # ========================================================

            with self.engine.begin() as conn:

                # ----------------------------------------------------
                # 1. Upsert PB Bronze
                # ----------------------------------------------------

                conn.execute(stmt)

                # ----------------------------------------------------
                # 2. PB Iron → t_flag = 2
                # ----------------------------------------------------

                conn.execute(
                    source.update()
                    .where(source.c.batchno.in_(batch_nos))
                    .where(source.c.t_flag == 1)
                    .values(t_flag=2)
                )

                # ----------------------------------------------------
                # 3. PB side of pair → DONE
                # ----------------------------------------------------

                conn.execute(
                    pair_table.update()
                    .where(pair_table.c.pb_batch_no.in_(batch_nos))
                    .where(pair_table.c.pb_transform_status == "PENDING")
                    .values(pb_transform_status="DONE", pair_status="TRANSFORMING")
                )

                # ----------------------------------------------------
                # 4. If PB + SB both DONE → READY TO POST
                # ----------------------------------------------------

                conn.execute(
                    pair_table.update()
                    .where(pair_table.c.pb_batch_no.in_(batch_nos))
                    .where(pair_table.c.pb_transform_status == "DONE")
                    .where(pair_table.c.sb_transform_status == "DONE")
                    .values(
                        pair_status="READY_TO_POST",
                        sap_status="READY",
                        transformed_at=func.now(),
                    )
                )

            print(
                f"  [INFO] PB transformation successfully loaded "
                f"for {len(batch_nos)} batch(es)."
            )

            return True

        except Exception as e:

            print(f"[ERROR] PB load failed: {e}")

            email.send_email(
                filename=curr_file_path,
                message=("[ERROR] PB Load To DB Method:\n" + str(e)),
            )

            return False

    def transform_batches(self, df, bin_mapping, dest_columns):
        """Transform row-wise source data into one destination row per batch."""

        df = df.copy()

        required_columns = {
            "batchno",
            "recipename",
            "silono",
            "val",
            "matdesc",
            "ts",
            "batchstarttime",
        }

        missing_columns = required_columns - set(df.columns)

        if missing_columns:
            raise ValueError(
                f"Missing required source columns: {sorted(missing_columns)}"
            )

        # Preserve one batchstarttime value per batch
        batch_start_time_map = df.groupby("batchno")["batchstarttime"].min().to_dict()

        # Select one common timestamp for each batch.
        batch_ts_series = df.groupby("batchno")["ts"].min()

        # Fallback to earliest batchstarttime when ts is NULL
        fallback = df.groupby("batchno")["batchstarttime"].max()

        # Fill missing ts with batchstarttime
        batch_ts_series = batch_ts_series.fillna(fallback)

        # Convert to dictionary
        batch_ts_map = batch_ts_series.to_dict()

        # Map back to every row
        df["batch_ts"] = df["batchno"].map(batch_ts_map)

        df["recipe_name"] = df["recipename"]
        df["batch_no"] = df["batchno"]
        df["bin_idx"] = df["silono"].map(bin_mapping)

        unmapped_silos = (
            df.loc[df["bin_idx"].isna(), "silono"].dropna().astype(str).unique()
        )

        if len(unmapped_silos) > 0:
            print(
                f"[WARNING] Unmapped silos skipped: "
                f"{sorted(unmapped_silos.tolist())}"
            )

        df = df[~df["bin_idx"].isna()].copy()

        # print(df[['batchno','ts','batchstarttime','batch_ts']])

        pivot_lockwt = df.pivot_table(
            index=["batch_ts", "recipe_name", "batch_no"],
            columns="bin_idx",
            values="val",
            aggfunc="first",
        )

        pivot_name = df.pivot_table(
            index=["batch_ts", "recipe_name", "batch_no"],
            columns="bin_idx",
            values="matdesc",
            aggfunc="first",
        )

        pivot_lockwt.columns = [f"bin{int(col)}_lockwt" for col in pivot_lockwt.columns]

        pivot_name.columns = [f"bin{int(col)}_name" for col in pivot_name.columns]

        result = pd.concat([pivot_lockwt, pivot_name], axis=1).reset_index()

        # Rename selected common timestamp to destination column name
        result = result.rename(columns={"batch_ts": "ts"})

        # Add batchstarttime to transformed records
        result["batchstarttime"] = result["batch_no"].map(batch_start_time_map)

        for col in dest_columns:
            if col not in result.columns:
                result[col] = np.nan

        result = result[dest_columns]

        # Safety validation: destination must have one record per batch
        duplicate_batches = result[result.duplicated(subset=["batch_no"], keep=False)]

        if not duplicate_batches.empty:
            duplicate_values = duplicate_batches["batch_no"].drop_duplicates().tolist()

            raise ValueError(
                f"Transformation produced duplicate destination rows "
                f"for batch numbers: {duplicate_values}"
            )

        return result
