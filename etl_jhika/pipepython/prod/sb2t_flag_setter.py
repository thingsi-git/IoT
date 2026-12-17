# import pandas as pd
# from sqlalchemy import create_engine, Table, MetaData, select, update
# from datetime import datetime, timedelta
# from sqlalchemy import select, func
# import json
# from urllib.parse import quote_plus
# from sqlalchemy import create_engine, text

# class BatchFlagSetter:
#     def __init__(self, engine):
#         self.engine = engine
#         self.metadata = MetaData()
#         self.batch_table = Table("batchqty_sb2t", self.metadata, autoload_with=self.engine)

    
#     def check_already_ten_batches_done(self, conn, current_batch_no):
#         # print(f"Current Batch: {current_batch_no}")

#         # print(f"  [INFO] Checking Ten Batches Done or not")

#         query = select(func.max(self.batch_table.c.batchno))
#         latest_batch_no = conn.execute(query).scalar()

#         print(f"  [INFO] Current Batch Number: {current_batch_no} & Latest Batch Number: {latest_batch_no}")
#         n_update = latest_batch_no - current_batch_no
#         print(f"  [INFO] No.of batches gone = {n_update}")

#         return n_update
    
#     def check_batch_time_difference(self, conn, current_batch_no):
        
#         query = select(
#             (
#                 func.max(self.batch_table.c.updated_on)
#                 - func.max(self.batch_table.c.batchstarttime)
#             ) > timedelta(hours=2)
#         ).where(
#             self.batch_table.c.batchno == current_batch_no
#         )

#         is_greater_than_two_hours = conn.execute(query).scalar()

#         print(
#             f"  [INFO] Batch No: {current_batch_no} | "
#             f"Time difference > 2 hours: {is_greater_than_two_hours}"
#         )
#         return bool(is_greater_than_two_hours)

#     def get_recipe_itachi_total_items_total_qty(self, recipename):
#         try:
#             host = "localhost"
#             port = 5432
#             database = "ibg_itachi"
#             user = "postgres"
#             password = quote_plus("Nmnv@12021976")

#             engine = create_engine(
#                 f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"
#             )

#             table_name = "from_sap_string_recipe"
#             plant_names = ['N505']

#             for plant_name in plant_names:
            
#                 query = text(f"""
#                     SELECT recipe
#                     FROM {table_name}
#                     WHERE plant_name = :plant_name
#                     AND recipe_name = :recipe_name
#                     LIMIT 1
#                 """)

#                 # print(query)

#                 with engine.connect() as conn:
#                     result = conn.execute(
#                         query,
#                         {
#                             "plant_name": plant_name,
#                             "recipe_name": recipename,
#                         },
#                     ).fetchone()

#                 if result is None:
#                     print(f"  [INFO] Recipe '{recipename}' not found in {plant_name}")
#                     continue
#                     # return 0, 0.0

#                 recipe_json = result[0]

#                 # If recipe is stored as text
#                 if isinstance(recipe_json, str):
#                     recipe_json = json.loads(recipe_json)

#                 total_items = 0
#                 total_qty = 0.0

#                 for key, value in recipe_json.items():

#                     if key.endswith("_mat") and str(value).strip() != "":
#                         total_items += 1

#                         qty_key = key.replace("_mat", "_tot")

#                         qty = recipe_json.get(qty_key, 0)

#                         try:
#                             total_qty += float(qty)
#                         except (TypeError, ValueError):
#                             pass

#                 # print(f"Recipe       : {recipename}")
#                 # print(f"Total Items  : {total_items}")
#                 # print(f"Total Qty    : {total_qty}")

#                 return total_items, total_qty
#             else:
#                 return 0, 0.0
                
#         except Exception as e:
#             print(f"  [ERROR] Error: {e}")
#             return 0, 0.0

#         finally:
#             if 'engine' in locals():
#                 engine.dispose()
              
#     def update_flags(self):
        
#         with self.engine.begin() as conn:
            
#             # Step 1: Load all batches with flag 0
#             query = select(self.batch_table).where(self.batch_table.c.t_flag == 0).order_by(self.batch_table.c.batchno.asc())
#             df = pd.read_sql(query, conn)
#             if df.empty:
#                 print("  [INFO] No pending batches to process!! Exiting the flag setter...")
#                 return

#             # Group by batch
#             batch_groups = df.groupby('batchno')
#             to_update_flags = []

#             for batch_no, batch_rows in batch_groups:
#                 print(f"  \n[INFO] Batch No: {batch_no}, RNmae: {batch_rows["recipe"].iloc[0]}, Total Items: {len(batch_rows)}, Total Qty: {batch_rows["val"].sum()}, Calculated Qty: {batch_rows["val"].sum() * 0.995}")
                
#                 t_items, t_qty = self.get_recipe_itachi_total_items_total_qty(batch_rows["recipe"].iloc[0])
#                 print(f"  [INFO] Total Items in the Formula: {t_items} & Total Qty: {t_qty}")
                
#                 # Condition 1: Recipe not found
#                 if t_items == 0:
#                     print("  [INFO] Recipe not found. Checking whether 10 newer batches have completed...")

#                     if self.check_already_ten_batches_done(conn, batch_no) >= 10:
#                         print("  [INFO] Updating because 10 newer batches have already completed.")
#                         to_update_flags.append(batch_no)
#                         continue

#                     elif self.check_batch_time_difference(conn, batch_no):
#                         print("  [WARNING] Time difference of MAX(Batchstarttime) & MAX(Updated_on) for more than 2 hours & Updating the record.")
#                         to_update_flags.append(batch_no)
#                         continue
                    
#                     else:
#                         print(f"  [INFO] Holding batch '{batch_no}'. Waiting for 10 newer batches.")
#                         break

#                 # Condition 2: Material count mismatch
#                 if len(batch_rows) < t_items:
#                     print("  [INFO] Material count is less than expected.")

#                     if self.check_already_ten_batches_done(conn, batch_no) >= 10:
#                         print("  [INFO] Updating because 10 newer batches have already completed.")
#                         to_update_flags.append(batch_no)
#                         continue

#                     elif self.check_batch_time_difference(conn, batch_no):
#                         print("  [WARNING] Time difference of MAX(Batchstarttime) & MAX(Updated_on) for more than 2 hours & Updating the record.")
#                         to_update_flags.append(batch_no)
#                         continue
                    
#                     else:
#                         print(f"  [INFO] Holding batch '{batch_no}'. Waiting for remaining materials.")
#                         break

#                 # Condition 3: All materials have ts
#                 if batch_rows['ts'].notnull().all():
#                     print("  [INFO] Updating the record because all TS values are present.")
#                     to_update_flags.append(batch_no)
#                     continue
                
#                 # Condition 4: We have max materials and will compare batchqty 
#                 elif batch_rows["val"].sum() >= t_qty * 0.995:  # 0.5% tolerance
#                         print("  [INFO] Updating the Record at current batch items & batchqty is graterthan equal to recipe batchqty...")
#                         to_update_flags.append(batch_no)
#                         continue
                
#                 elif self.check_already_ten_batches_done(conn, batch_no) >= 10:
#                         print("  [INFO] Updating already ten batches has done after fail condition 1, 2, 3 & 4.")
#                         to_update_flags.append(batch_no)
#                         continue
                
#                 elif self.check_batch_time_difference(conn, batch_no):
#                         print("  [WARNING] Time difference of MAX(Batchstarttime) & MAX(Updated_on) for more than 2 hours & Updating the record.")
#                         to_update_flags.append(batch_no)
#                         continue

#                 else:
#                     print(f"  [INFO] This batch '{batch_no}' status has not convert yet, Next batches are holding...")
#                     break

#             # Step 5: Update the flag to 1 for eligible batches
#             if to_update_flags:
#                 stmt = update(self.batch_table).where(self.batch_table.c.batchno.in_(to_update_flags)).values(t_flag=1)
#                 conn.execute(stmt)
#                 print(f"  [DEBUG] Updated t_flag=1 for batches: {to_update_flags}")
#             else:
#                 print("  [INFO] No batches met the criteria for t_flag=1 update!! Exiting the flag setter...")











import pandas as pd
from sqlalchemy import create_engine, Table, MetaData, select, update
from datetime import datetime, timedelta
from sqlalchemy import select, func
import json
from urllib.parse import quote_plus
from sqlalchemy import create_engine, text
from recipe_stage_validator import (
    parse_recipe_requirements,
    evaluate_batch_against_recipe,
)


class BatchFlagSetter:

    def __init__(
        self,
        engine,
        batch_table_name,
        stage,
    ):
        self.engine = engine
        self.metadata = MetaData()

        self.batch_table_name = batch_table_name
        self.stage = stage.upper()

        self.batch_table = Table(
            batch_table_name, self.metadata, autoload_with=self.engine
        )

        # Avoid fetching the same SAP recipe repeatedly
        # during one ETL execution.
        self.recipe_cache = {}

    def check_newer_batches(
        self,
        conn,
        current_batch_no,
        current_batch_start,
    ):

        query = text(f"""
            SELECT COUNT(DISTINCT batchno)

            FROM public.{self.batch_table_name}

            WHERE batchno IS NOT NULL

            AND batchstarttime > :current_batch_start
        """)

        newer_count = (
            conn.execute(
                query,
                {"current_batch_start": current_batch_start},
            ).scalar()
            or 0
        )

        print(
            f"  [INFO] Batch {current_batch_no} | "
            f"Newer physical batches: {newer_count}"
        )

        return int(newer_count)

    def check_batch_time_difference(
        self,
        conn,
        current_batch_no,
    ):

        query = select(
            (func.now() - func.max(self.batch_table.c.batchstarttime))
            > timedelta(hours=2)
        ).where(self.batch_table.c.batchno == current_batch_no)

        result = conn.execute(query).scalar()

        print(
            f"  [INFO] Batch No: {current_batch_no} | " f"Batch age > 2 hours: {result}"
        )

        return bool(result)

    def get_recipe_json(self, recipename):

        if recipename in self.recipe_cache:
            return self.recipe_cache[recipename]

        try:

            host = "localhost"
            port = 5432
            database = "ibg_itachi"
            user = "postgres"

            # Keep your existing secure password/configuration here.
            password = "Nmnv@12021976"

            engine = create_engine(
                f"postgresql+psycopg2://" f"{user}:{password}@{host}:{port}/{database}"
            )

            query = text("""
                SELECT recipe
                FROM public.from_sap_string_recipe
                WHERE plant_name = :plant_name
                AND recipe_name = :recipe_name
                LIMIT 1
            """)

            with engine.connect() as conn:

                result = conn.execute(
                    query,
                    {
                        "plant_name": "N505",
                        "recipe_name": recipename,
                    },
                ).fetchone()

            if result is None:

                print(f"  [ERROR] Recipe '{recipename}' " f"not found for N505.")

                self.recipe_cache[recipename] = None

                return None

            recipe_json = result[0]

            if isinstance(recipe_json, str):
                recipe_json = json.loads(recipe_json)

            self.recipe_cache[recipename] = recipe_json

            return recipe_json

        except Exception as e:

            print(f"  [ERROR] Recipe retrieval failed: {e}")

            return None

        finally:

            if "engine" in locals():
                engine.dispose()


def update_flags(self):

    with self.engine.begin() as conn:

        # ========================================================
        # LOAD ALL CURRENT FLAG-0 ROWS
        # ========================================================

        query = (
            select(self.batch_table)
            .where(self.batch_table.c.t_flag == 0)
            .order_by(
                self.batch_table.c.batchstarttime.asc(),
                self.batch_table.c.batchno.asc(),
            )
        )

        df = pd.read_sql(query, conn)

        if df.empty:

            print(f"  [INFO] No pending {self.stage} " f"batches to process.")

            return

        # --------------------------------------------------------
        # IMPORTANT:
        # update source rows by srcpk, not only batchno.
        # --------------------------------------------------------

        to_update_srcpks = []

        # Keep chronological order from DataFrame.
        groups = df.groupby(
            ["batchno", "recipe"],
            sort=False,
            dropna=False,
        )

        for (
            batch_no,
            recipe_name,
        ), batch_rows in groups:

            batch_start = batch_rows["batchstarttime"].min()

            print(
                "\n" f"[INFO] {self.stage} Batch={batch_no} | " f"Recipe={recipe_name}"
            )

            # ====================================================
            # 1. LOAD SAP RECIPE
            # ====================================================

            recipe_json = self.get_recipe_json(recipe_name)

            # ----------------------------------------------------
            # Missing recipe is now a HARD HOLD.
            #
            # We cannot create a valid combined SAP posting
            # without the recipe definition.
            # ----------------------------------------------------

            if not recipe_json:

                print("  [HOLD] SAP recipe not found. " "Batch will remain t_flag=0.")

                break

            # ====================================================
            # 2. BUILD CORRECT STAGE REQUIREMENTS
            # ====================================================

            requirements = parse_recipe_requirements(
                recipe_json,
                self.stage,
            )

            if not requirements:

                print(
                    f"  [HOLD] No valid {self.stage} " f"requirements found in recipe."
                )

                break

            # ====================================================
            # 3. EVALUATE ONLY RELEVANT STAGE MATERIALS
            # ====================================================

            validation = evaluate_batch_against_recipe(
                batch_rows,
                requirements,
                tolerance=0.995,
            )

            print(
                "  [INFO] Required PLC logical items: "
                f"{validation['plc_requirement_count']}"
            )

            print(
                "  [INFO] Expected relevant PLC Qty: "
                f"{validation['expected_plc_qty']}"
            )

            print(
                "  [INFO] Actual relevant PLC Qty: " f"{validation['actual_plc_qty']}"
            )

            if validation["missing_requirements"]:

                print("  [INFO] Missing logical requirements:")

                for missing in validation["missing_requirements"]:

                    print(
                        "       "
                        f"{missing['logical_key']} | "
                        f"accepted silos="
                        f"{missing['accepted_silos']}"
                    )

            # ====================================================
            # 4. REQUIRED MATERIALS NOT COMPLETE
            # ====================================================

            if not validation["materials_complete"]:

                print("  [INFO] Required stage materials " "are incomplete.")

                if (
                    self.check_newer_batches(
                        conn,
                        batch_no,
                        batch_start,
                    )
                    >= 10
                ):

                    print(
                        "  [WARNING] Allowing batch because "
                        "10 newer physical batches exist."
                    )

                    to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                    continue

                elif self.check_batch_time_difference(
                    conn,
                    batch_no,
                ):

                    print(
                        "  [WARNING] Allowing batch because "
                        "it is older than 2 hours."
                    )

                    to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                    continue

                else:

                    print(f"  [WAIT] Batch {batch_no} " f"is still incomplete.")

                    break

            # ====================================================
            # 5. ALL TS VALUES PRESENT
            # ====================================================

            if batch_rows["ts"].notnull().all():

                print("  [INFO] All TS values present. " "Batch is individually ready.")

                to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                continue

            # ====================================================
            # 6. RELEVANT RECIPE QUANTITY COMPLETE
            #
            # Extra bins such as recycle do NOT help this check.
            # Manual recipe data is NOT included.
            # ====================================================

            if validation["quantity_complete"]:

                print("  [INFO] Relevant stage quantity " "meets 99.5% tolerance.")

                to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                continue

            # ====================================================
            # 7. TEN NEWER PHYSICAL BATCHES
            # ====================================================

            if (
                self.check_newer_batches(
                    conn,
                    batch_no,
                    batch_start,
                )
                >= 10
            ):

                print(
                    "  [WARNING] Allowing batch because "
                    "10 newer physical batches exist."
                )

                to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                continue

            # ====================================================
            # 8. TWO-HOUR FALLBACK
            # ====================================================

            if self.check_batch_time_difference(
                conn,
                batch_no,
            ):

                print("  [WARNING] Allowing batch because " "it is older than 2 hours.")

                to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                continue

            # ====================================================
            # 9. HOLD THIS BATCH AND EVERYTHING AFTER IT
            # ====================================================

            print(f"  [WAIT] Batch {batch_no} " "is not ready. Holding newer batches.")

            break

        # ========================================================
        # SET t_flag = 1
        # ========================================================

        if to_update_srcpks:

            stmt = (
                update(self.batch_table)
                .where(self.batch_table.c.srcpk.in_(to_update_srcpks))
                .where(self.batch_table.c.t_flag == 0)
                .values(t_flag=1)
            )

            conn.execute(stmt)

            print(
                f"  [INFO] Updated t_flag=1 for "
                f"{len(to_update_srcpks)} source row(s)."
            )

        else:

            print("  [INFO] No batches became " "individually ready.")
      