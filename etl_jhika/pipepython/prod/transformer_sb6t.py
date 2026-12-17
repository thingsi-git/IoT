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
#             source = Table("batchqty_sb6t", metadata, autoload_with=self.engine)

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
#             .max()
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


#         # Ensure val is numeric before aggregation
#         df['val'] = pd.to_numeric(
#             df['val'],
#             errors='coerce'
#         ).fillna(0)

#         pivot_lockwt = df.pivot_table(
#             index=['batch_ts', 'recipe_name', 'batch_no'],
#             columns='bin_idx',
#             values='val',
#             aggfunc='sum'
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

from sqlalchemy import text

# ============================================================
# SB6T SILO -> DESTINATION BIN
# ============================================================

SILONO_TO_BIN = {
    "SM201-1": 1,
    "SM201-2": 2,
    "SM201-3": 3,
    "SM201-4": 4,
    "SM301-1": 5,
    "SM301-2": 6,
    "SM301-3": 7,
    "SM301-4": 8,
    "M202-1": 9,
    "M202-2": 10,
    "M202-3": 11,
    "M202-4": 12,
    "MAIN HOPP": 13,
    "A101-2": 14,
    "A101-3": 15,
}


class Transformer:
    """
    SB6T transformer.

    Repeated physical silos are aggregated.

    Example:

        SM301-4 = 2079.3
        SM301-4 = 1546.9

    becomes:

        bin8_lockwt = 3626.2

    Bronze load and source flag update are performed
    in the same database transaction.
    """

    def __init__(self, engine):

        self.engine = engine

        self.batch_source_rows = {}

    # ============================================================
    # NORMALIZE SILO
    # ============================================================

    @staticmethod
    def normalize_silo(value):

        if value is None:
            return None

        return str(value).strip().upper()

    # ============================================================
    # FIRST NON EMPTY
    # ============================================================

    @staticmethod
    def first_non_empty(series):

        for value in series:

            if value is None:
                continue

            if pd.isna(value):
                continue

            value = str(value).strip()

            if value:
                return value

        return None

    # ============================================================
    # TRANSFORM
    # ============================================================

    def transform_batches(
        self,
        batch_df,
        silo_to_bin,
        dest_cols,
    ):

        if batch_df is None or batch_df.empty:

            return pd.DataFrame(columns=dest_cols)

        work = batch_df.copy()

        work["normalized_silo"] = work["silono"].apply(self.normalize_silo)

        work["numeric_val"] = pd.to_numeric(
            work["val"],
            errors="coerce",
        ).fillna(0.0)

        if "srcpk" not in work.columns:

            raise RuntimeError("SB6T transformation requires srcpk.")

        grouped = work.groupby(
            [
                "batchno",
                "recipename",
            ],
            sort=False,
            dropna=False,
        )

        transformed_rows = []

        self.batch_source_rows = {}

        for (
            batch_no,
            recipe_name,
        ), batch_rows in grouped:

            batch_rows = batch_rows.copy()

            # ----------------------------------------------------
            # Save exact source rows.
            # ----------------------------------------------------

            source_srcpks = [int(x) for x in batch_rows["srcpk"] if pd.notna(x)]

            self.batch_source_rows[
                (
                    int(batch_no),
                    str(recipe_name),
                )
            ] = source_srcpks

            # ----------------------------------------------------
            # Batch timestamp
            # ----------------------------------------------------

            ts = None

            if "ts" in batch_rows.columns:

                valid_ts = batch_rows["ts"].dropna()

                if not valid_ts.empty:
                    ts = valid_ts.min()

            if ts is None:

                valid_start = batch_rows["batchstarttime"].dropna()

                if not valid_start.empty:
                    ts = valid_start.min()

            # ----------------------------------------------------
            # Source silo batch count
            # ----------------------------------------------------

            batch_count = 1

            if "silobatchno" in batch_rows.columns:

                batch_count = batch_rows["silobatchno"].dropna().nunique()

                if batch_count <= 0:
                    batch_count = 1

            row = {col: None for col in dest_cols}

            # ----------------------------------------------------
            # Header
            # ----------------------------------------------------

            if "ts" in row:
                row["ts"] = ts

            if "batch_no" in row:
                row["batch_no"] = int(batch_no)

            if "batch_count" in row:
                row["batch_count"] = int(batch_count)

            if "recipe_name" in row:
                row["recipe_name"] = str(recipe_name)

            if "recipe_no" in row:

                recipe_text = str(recipe_name)

                parts = recipe_text.split("~")

                row["recipe_no"] = parts[-1] if parts else recipe_text

            # ----------------------------------------------------
            # Initialize 15 bins
            # ----------------------------------------------------

            for bin_no in range(1, 16):

                lock_col = f"bin{bin_no}_lockwt"

                name_col = f"bin{bin_no}_name"

                if lock_col in row:
                    row[lock_col] = 0.0

                if name_col in row:
                    row[name_col] = None

            # ----------------------------------------------------
            # AGGREGATE SAME PHYSICAL SILO
            #
            # This is the key SB6T behavior.
            # ----------------------------------------------------

            for silo, silo_rows in batch_rows.groupby(
                "normalized_silo",
                sort=False,
            ):

                if not silo:
                    continue

                bin_no = silo_to_bin.get(silo)

                if bin_no is None:
                    continue

                total_qty = float(silo_rows["numeric_val"].sum())

                lock_col = f"bin{bin_no}_lockwt"

                name_col = f"bin{bin_no}_name"

                if lock_col in row:

                    row[lock_col] = round(
                        total_qty,
                        6,
                    )

                if name_col in row:

                    material_name = (
                        self.first_non_empty(silo_rows["matdesc"])
                        if "matdesc" in silo_rows.columns
                        else None
                    )

                    row[name_col] = material_name

            transformed_rows.append(row)

        transformed_df = pd.DataFrame(
            transformed_rows,
            columns=dest_cols,
        )

        return transformed_df

    # ============================================================
    # LOAD TO BRONZE
    # ============================================================

    def load_to_db(
        self,
        transformed_df,
        dest_table,
    ):

        if transformed_df is None:
            return False

        if transformed_df.empty:

            print("[INFO] SB6T transformed data is empty.")

            return True

        try:

            with self.engine.begin() as conn:

                # ------------------------------------------------
                # STEP 1
                # BRONZE INSERT
                # ------------------------------------------------

                transformed_df.to_sql(
                    dest_table,
                    con=conn,
                    schema="public",
                    if_exists="append",
                    index=False,
                    method="multi",
                )

                print(
                    f"[INFO] SB6T bronze INSERT successful: "
                    f"{len(transformed_df)} row(s)"
                )

                # ------------------------------------------------
                # STEP 2
                # SOURCE FLAG
                #
                # ONLY AFTER INSERT SUCCESS.
                # ------------------------------------------------

                total_updated = 0

                for (
                    batch_key,
                    srcpks,
                ) in self.batch_source_rows.items():

                    if not srcpks:
                        continue

                    update_query = text("""
                        UPDATE public.batchqty_sb6t
                        SET
                            t_flag = 2
                        WHERE
                            srcpk = ANY(:srcpks)
                            AND t_flag = 1
                    """)

                    result = conn.execute(
                        update_query,
                        {"srcpks": srcpks},
                    )

                    total_updated += result.rowcount

                print(
                    f"[INFO] SB6T source rows updated " f"to t_flag=2: {total_updated}"
                )

                # ------------------------------------------------
                # STEP 3
                # PAIR TRANSFORM STATUS
                # ------------------------------------------------

                for (
                    batch_no,
                    recipe_name,
                ) in self.batch_source_rows.keys():

                    update_pair = text("""
                        UPDATE public.jh_batch_pair_6t
                        SET
                            sb_transform_status = 'DONE',
                            updated_at = NOW()
                        WHERE
                            plant_code = 'N505'
                            AND batch_type = '6T'
                            AND sb_batch_no = :batch_no
                            AND recipe_name = :recipe_name
                            AND sb_transform_status = 'PENDING'
                    """)

                    conn.execute(
                        update_pair,
                        {
                            "batch_no": batch_no,
                            "recipe_name": recipe_name,
                        },
                    )

                # ------------------------------------------------
                # STEP 4
                # READY WHEN BOTH SIDES ARE DONE
                # ------------------------------------------------

                conn.execute(text("""
                        UPDATE public.jh_batch_pair_6t
                        SET
                            pair_status = 'READY_TO_POST',
                            sap_status = 'READY',
                            transformed_at = NOW(),
                            updated_at = NOW()
                        WHERE
                            plant_code = 'N505'
                            AND batch_type = '6T'
                            AND pb_transform_status = 'DONE'
                            AND sb_transform_status = 'DONE'
                            AND pair_status IN
                            (
                                'PAIRED',
                                'TRANSFORMING'
                            )
                    """))

            print("[SUCCESS] SB6T bronze load transaction committed.")

            return True

        except Exception as e:

            print("[ERROR] SB6T bronze load failed.")

            print(f"[ERROR] {e}")

            print(
                "[INFO] SB6T t_flag remains unchanged "
                "because the transaction rolled back."
            )

            raise
