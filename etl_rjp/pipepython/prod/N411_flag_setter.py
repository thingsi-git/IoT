
import pandas as pd
from sqlalchemy import create_engine, Table, MetaData, select, update
from datetime import datetime, timedelta
from sqlalchemy import select, func
import json
from urllib.parse import quote_plus
from sqlalchemy import create_engine, text

class BatchFlagSetter:
    def __init__(self, engine):
        self.engine = engine
        self.metadata = MetaData()
        self.batch_table = Table("batchqtytable1", self.metadata, autoload_with=self.engine)
        self.recipe_table = Table("recipe_batch_info", self.metadata, autoload_with=self.engine)
   
    def check_already_ten_batches_done(self, conn, current_batch_no):
        # print(f"Current Batch: {current_batch_no}")

        # print(f"  [INFO] Checking Ten Batches Done or not")

        query = select(func.max(self.batch_table.c.batchno))
        latest_batch_no = conn.execute(query).scalar()

        print(f"  [INFO] Current Batch Number: {current_batch_no} & Latest Batch Number: {latest_batch_no}")
        n_update = latest_batch_no - current_batch_no
        print(f"  [INFO] No.of batches gone = {n_update}")

        return n_update

    def check_batch_time_difference(self, conn, current_batch_no):
        
        query = select(
            (
                func.max(self.batch_table.c.updated_on)
                - func.max(self.batch_table.c.batchstarttime)
            ) > timedelta(hours=2)
        ).where(
            self.batch_table.c.batchno == current_batch_no
        )

        is_greater_than_two_hours = conn.execute(query).scalar()

        print(
            f"  [INFO] Batch No: {current_batch_no} | "
            f"Time difference > 2 hours: {is_greater_than_two_hours}"
        )
        return bool(is_greater_than_two_hours)

    def get_recipe_itachi_total_items_total_qty(self, recipename):
        try:
            host = "localhost"
            port = 5432
            database = "ibg_itachi"
            user = "postgres"
            password = quote_plus("Nmnv@12021976")

            engine = create_engine(
                f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"
            )

            table_name = "from_sap_string_recipe"
            plant_name = "N411"

            query = text(f"""
                SELECT recipe
                FROM {table_name}
                WHERE plant_name = :plant_name
                AND recipe_name = :recipe_name
                LIMIT 1
            """)

            with engine.connect() as conn:
                result = conn.execute(
                    query,
                    {
                        "plant_name": plant_name,
                        "recipe_name": recipename,
                    },
                ).fetchone()

            if result is None:
                print(f"  [INFO] Recipe '{recipename}' not found.")
                return 0, 0.0

            recipe_json = result[0]

            # If recipe is stored as text
            if isinstance(recipe_json, str):
                recipe_json = json.loads(recipe_json)

            total_items = 0
            total_qty = 0.0

            for key, value in recipe_json.items():

                if key.endswith("_mat") and str(value).strip() != "":
                    total_items += 1

                    qty_key = key.replace("_mat", "_tot")

                    qty = recipe_json.get(qty_key, 0)

                    try:
                        total_qty += float(qty)
                    except (TypeError, ValueError):
                        pass

            # print(f"Recipe       : {recipename}")
            # print(f"Total Items  : {total_items}")
            # print(f"Total Qty    : {total_qty}")

            return total_items, total_qty

        except Exception as e:
            print(f"Error: {e}")
            return 0, 0.0

        finally:
            if 'engine' in locals():
                engine.dispose()

    def get_latest_timestamp_from_opc(self):
        try:
            host = "192.168.25.49"
            port = 5432
            database = "ibg_rajpura"
            user = "postgres"
            password = quote_plus("Nmnv@12021977")

            engine = create_engine(
                f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"
            )
 
            query = text(f"""
                SELECT MAX(batchstarttime) FROM batchqtytable1 WHERE batchstarttime IS NOT NULL;
            """)

            # print(query)

            with engine.connect() as conn:
                result = conn.execute(
                    query
                ).scalar()
            
            if result is None:
                print(f"  [INFO] Latest TimeStamp Not Found in OPC.")
                return None
            
            return result
            
        except Exception as e:
            print(f"  [ERROR] Error: {e}")
            return None

        finally:
            if 'engine' in locals():
                engine.dispose()

    def update_flags(self):
        with self.engine.begin() as conn:
            
            # Step 1: Load all batches with flag 0
            query = select(self.batch_table).where(self.batch_table.c.flag == 0).order_by(self.batch_table.c.batchno.asc())
            df = pd.read_sql(query, conn)
            if df.empty:
                print("  [INFO] No pending batches to process!! Exiting the flag setter...")
                return

            # Group by batch
            batch_groups = df.groupby('batchno')
            to_update_flags = []

            for batch_no, batch_rows in batch_groups:
                print(f"  \n[INFO] Batch No: {batch_no}, RNmae: {batch_rows["recipe"].iloc[0]}, Total Items: {len(batch_rows)}, Total Qty: {batch_rows["val"].sum()}, Calculated Qty: {batch_rows["val"].sum() * 0.995}")
                
                t_items, t_qty = self.get_recipe_itachi_total_items_total_qty(batch_rows["recipe"].iloc[0])
                print(f"  [INFO] Total Items in the Formula: {t_items} & Total Qty: {t_qty}")
                
                # Condition 1: Recipe not found
                if t_items == 0:
                    print("  [INFO] Recipe not found. Checking whether 10 newer batches have completed...")

                    if self.check_already_ten_batches_done(conn, batch_no) >= 10:
                        print("  [INFO] Updating because 10 newer batches have already completed.")
                        to_update_flags.append(batch_no)
                        continue

                    elif self.check_batch_time_difference(conn, batch_no):
                        print("  [WARNING] Time difference of MAX(Batchstarttime) & MAX(Updated_on) for more than 2 hours & Updating the record.")
                        to_update_flags.append(batch_no)
                        continue
                    
                    else:
                        print(f"  [INFO] Holding batch '{batch_no}'. Waiting for 10 newer batches.")
                        break

                # Condition 2: Material count mismatch
                if len(batch_rows) < t_items:
                    print("  [INFO] Material count is less than expected.")

                    if self.check_already_ten_batches_done(conn, batch_no) >= 10:
                        print("  [INFO] Updating because 10 newer batches have already completed.")
                        to_update_flags.append(batch_no)
                        continue

                    elif self.check_batch_time_difference(conn, batch_no):
                        print("  [WARNING] Time difference of MAX(Batchstarttime) & MAX(Updated_on) for more than 2 hours & Updating the record.")
                        to_update_flags.append(batch_no)
                        continue
                    
                    else:
                        print(f"  [INFO] Holding batch '{batch_no}'. Waiting for remaining materials.")
                        break

                # Condition 3: All materials have ts
                if batch_rows['ts'].notnull().all():
                    print("  [INFO] Updating the record because all TS values are present.")
                    to_update_flags.append(batch_no)
                    continue
                
                # Condition 4: We have max materials and will compare batchqty 
                elif batch_rows["val"].sum() >= t_qty * 0.995:  # 0.5% tolerance
                        print("  [INFO] Updating the Record at current batch items & batchqty is graterthan equal to recipe batchqty...")
                        to_update_flags.append(batch_no)
                        continue
                
                elif self.check_already_ten_batches_done(conn, batch_no) >= 10:
                        print("  [INFO] Updating already ten batches has done after fail condition 1, 2, 3 & 4.")
                        to_update_flags.append(batch_no)
                        continue
                
                elif self.check_batch_time_difference(conn, batch_no):
                        print("  [WARNING] Time difference of MAX(Batchstarttime) & MAX(Updated_on) for more than 2 hours & Updating the record.")
                        to_update_flags.append(batch_no)
                        continue

                else:
                    print(f"  [INFO] This batch '{batch_no}' status has not convert yet, Next batches are holding...")
                    break

            # Step 5: Update the flag to 1 for eligible batches
            if to_update_flags:
                stmt = update(self.batch_table).where(self.batch_table.c.batchno.in_(to_update_flags)).values(flag=1)
                conn.execute(stmt)
                print(f"  [DEBUG] Updated flag=1 for batches: {to_update_flags}")
            else:
                print("  [INFO] No batches met the criteria for flag=1 update!! Exiting the flag setter...")
                 
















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
#         self.batch_table = Table("batchqtytable1", self.metadata, autoload_with=self.engine)
#         self.recipe_table = Table("recipe_batch_info", self.metadata, autoload_with=self.engine)
        
#     def is_next_batch_completed(self, conn, current_batch_no):
#         """
#         Returns True if the immediate next batch (current_batch_no + 1)
#         exists and all its rows have flag 1 or 2.
#         """
        
#         print(f"\nChecking Current batch : {current_batch_no}")

#         next_batch_no = current_batch_no + 1
        
#         print(f"\nChecking next batch : {next_batch_no}")

#         query = (
#             select(self.batch_table.c.flag)
#             .where(self.batch_table.c.batchno == next_batch_no)
#         )

#         result = pd.read_sql(query, conn)

#         # Next batch doesn't exist
#         if result.empty:
#             return False

#         # Every row of next batch should be either 1 or 2
#         return result["flag"].isin([1, 2]).all()
    
#     def is_previous_batch_completed(self, conn, current_batch_no):
        
#         print(f"\nChecking Current batch : {current_batch_no}")

#         next_batch_no = current_batch_no - 1
        
#         print(f"\nChecking previous batch : {next_batch_no}")

#         query = (
#             select(self.batch_table.c.flag)
#             .where(self.batch_table.c.batchno == next_batch_no)
#         )

#         result = pd.read_sql(query, conn)

#         # Previous batch doesn't exist
#         if result.empty:
#             return False

#         # Every row of previous batch should be either 1 or 2
#         return result["flag"].isin([1, 2]).all()
   
#     def get_next_batch_itemno_qty(self, conn, current_batch_no):        
#         # print(f"Current Batch: {current_batch_no}")

#         next_batch_no = current_batch_no + 1

#         # print(f"\nChecking Next Batch: {next_batch_no}")

#         query = (
#             select(self.batch_table)
#             .where(self.batch_table.c.batchno == next_batch_no and self.batch_table.c.flag != 0)
#         )

#         df = pd.read_sql(query, conn)

#         if df.empty:
#             return -1, None, 0, 0

#         recipe_name = df["recipe"].iloc[0]
#         total_items = len(df)
#         total_qty = df["val"].sum()

#         # print(f"Recipe Name : {recipe_name}")
#         # print(f"Total Items : {total_items}")
#         # print(f"Total Qty   : {total_qty}")

#         return 1, recipe_name, total_items, total_qty
    
#     def get_previous_batch_itemno_qty(self, conn, current_batch_no):
#         # print(f"Current Batch: {current_batch_no}")
        
#         next_batch_no = current_batch_no - 1

#         # print(f"\nChecking Previous Batch: {next_batch_no}")

#         query = (
#             select(self.batch_table)
#             .where(self.batch_table.c.batchno == next_batch_no and self.batch_table.c.flag != 0)
#         )

#         df = pd.read_sql(query, conn)

#         if df.empty:
#             return -1, None, 0, 0

#         recipe_name = df["recipe"].iloc[0]
#         total_items = len(df)
#         total_qty = df["val"].sum()

#         # print(f"Recipe Name : {recipe_name}")
#         # print(f"Total Items : {total_items}")
#         # print(f"Total Qty   : {total_qty}")

#         return 1, recipe_name, total_items, total_qty
    
#     def check_already_ten_batches_done(self, conn, current_batch_no):
#         # print(f"Current Batch: {current_batch_no}")

#         # print(f"  [INFO] Checking Ten Batches Done or not")

#         query = select(func.max(self.batch_table.c.batchno))
#         latest_batch_no = conn.execute(query).scalar()

#         print(f"  [INFO] Current Batch Number: {current_batch_no} & Latest Batch Number: {latest_batch_no}")
#         n_update = latest_batch_no - current_batch_no
#         print(f"  [INFO] No.of batches gone = {n_update}")

#         return n_update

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
#             plant_name = "N411"

#             query = text(f"""
#                 SELECT recipe
#                 FROM {table_name}
#                 WHERE plant_name = :plant_name
#                 AND recipe_name = :recipe_name
#                 LIMIT 1
#             """)

#             with engine.connect() as conn:
#                 result = conn.execute(
#                     query,
#                     {
#                         "plant_name": plant_name,
#                         "recipe_name": recipename,
#                     },
#                 ).fetchone()

#             if result is None:
#                 print(f"Recipe '{recipename}' not found.")
#                 return 0, 0.0

#             recipe_json = result[0]

#             # If recipe is stored as text
#             if isinstance(recipe_json, str):
#                 recipe_json = json.loads(recipe_json)

#             total_items = 0
#             total_qty = 0.0

#             for key, value in recipe_json.items():

#                 if key.endswith("_mat") and str(value).strip() != "":
#                     total_items += 1

#                     qty_key = key.replace("_mat", "_tot")

#                     qty = recipe_json.get(qty_key, 0)

#                     try:
#                         total_qty += float(qty)
#                     except (TypeError, ValueError):
#                         pass

#             # print(f"Recipe       : {recipename}")
#             # print(f"Total Items  : {total_items}")
#             # print(f"Total Qty    : {total_qty}")

#             return total_items, total_qty

#         except Exception as e:
#             print(f"Error: {e}")
#             return 0, 0.0

#         finally:
#             if 'engine' in locals():
#                 engine.dispose()
                  
#     def update_flags(self):
#         with self.engine.begin() as conn:
#             # Step 1: Load all batches with flag 0
#             query = select(self.batch_table).where(self.batch_table.c.flag == 0).order_by(self.batch_table.c.batchno.asc())
#             df = pd.read_sql(query, conn)
#             if df.empty:
#                 print("  [INFO] No pending batches to process!! Exiting the flag setter...")
#                 return

#             # Group by batch
#             batch_groups = df.groupby('batchno')
#             to_update_flags = []

#             for batch_no, batch_rows in batch_groups:
#                 print(f"  [INFO] Batch No: {batch_no}, RNmae: {batch_rows["recipe"].iloc[0]}, Total Items: {len(batch_rows)}, Total Qty: {batch_rows["val"].sum()}, Calculated Qty: {batch_rows["val"].sum() * 0.995}")
                
#                 t_items, t_qty = self.get_recipe_itachi_total_items_total_qty(batch_rows["recipe"].iloc[0])
#                 print(f"  [INFO] Total Items in the Formula: {t_items} & Total Qty: {t_qty}")
                
#                 # Condition 1: Checking Batch Materials Count With Recipe Materials
#                 if len(batch_rows) < t_items:
#                     print(f"  [INFO] Length is not matching. I'm checking next 10 batches are available or not?")
#                     if self.check_already_ten_batches_done(conn, batch_no) >= 10:
#                         print("  [INFO] Updating at already ten batches has done at condition 1.")
#                         to_update_flags.append(batch_no)
#                         continue
#                     else:
#                         print(f"  [INFO] Length is not matching. This batch '{batch_no}' status has not convert yet, Next batches are holding...At condition: 1")
#                         break
                
#                 # Condition 2: All materials have binstoptime
#                 if batch_rows['ts'].notnull().all():
#                     print("  [INFO] Updating the record if TS is not null...")
#                     to_update_flags.append(batch_no)
#                     continue
                
#                 # Condition 3: We have max materials and will compare batchqty 
#                 elif batch_rows["val"].sum() >= t_qty * 0.995:  # 0.5% tolerance
#                         print("  [INFO] Updating the Record at current batch items & batchqty is graterthan equal to recipe batchqty...")
#                         to_update_flags.append(batch_no)
#                         continue
#                     # else:
#                     #     print(f"  [INFO] This batch '{batch_no}' status has not convert yet, Next batches are holding... At Condition: 3")
#                     #     break
                
#                 elif self.check_already_ten_batches_done(conn, batch_no) >= 10:
#                         print("  [INFO] Updating already ten batches has done after fail condition 1, 2, & 3.")
#                         to_update_flags.append(batch_no)
#                         continue
#                 else:
#                     print(f"  [INFO] This batch '{batch_no}' status has not convert yet, Next batches are holding... At Condition: 2")
#                     break

#             # Step 5: Update the flag to 1 for eligible batches
#             if to_update_flags:
#                 stmt = update(self.batch_table).where(self.batch_table.c.batchno.in_(to_update_flags)).values(flag=1)
#                 conn.execute(stmt)
#                 print(f"  [DEBUG] Updated flag=1 for batches: {to_update_flags}")
#             else:
#                 print("  [INFO] No batches met the criteria for flag=1 update!! Exiting the flag setter...")