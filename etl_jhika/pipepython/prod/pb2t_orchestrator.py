# import time
# import pandas as pd
# from datetime import datetime
# from N505_connector import Connector 
# from pb2t_flag_setter import BatchFlagSetter
# from transformer_pb2t import Transformer
# from pb2t_rev_post_to_sap import main

# # Silo-to-bin mapping for transformation
# SILONO_TO_BIN = {
#     'B01': 1, 'B02': 2, 'B03': 3, 'B04': 4, 'B05': 5, 'B06': 6, 'B10': 7,'B11': 8, 'B14': 9, 'B15': 10, 
#     'B07': 11, 'B08': 12, 'B09': 13, 'B12': 14, 'B13': 15, 'B16': 16, 'B17': 17, 'A101-1': 18, 'A101-4': 19
# }

# def run_etl():
#     print(f"\n#################################### N505 - PB2T JHIKA Plant Transformation & Reverse Posting ##################################")
#     print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Initiating transformation & reverse posting")
#     conn = Connector()
#     conn.connect() 
#     # # DEBUG - 1
#     # exit(0)
    
#     try:
#         print("\n[INFO] Starting Batch Flag Setter...")
#         flag_updater = BatchFlagSetter(conn.engine)
#         flag_updater.update_flags()
#         print("[INFO] Flag update module completed...")
#         # # DEBUG - 2
#         # exit(0)
        
#         print("\n[INFO] Starting Batch Transformer...")
#         transformer = Transformer(conn.engine)
#         dest_table = "jh_bz_batchqty_pb2t"
#         src_table = "batchqty_pb2t"

#         # Get destination columns
#         print("  [INFO] Get column names...")
#         dest_cols = pd.read_sql(f"SELECT * FROM {dest_table} LIMIT 1", conn.engine).columns.tolist()
#         if 'updatedon' in dest_cols:
#             dest_cols.remove('updatedon')

#         # # DEBUG - 3
#         # exit(0)

#         print("  [INFO] Fetch records for transformation...")
#         # Fetch batches with t_flag = 1
#         query = f"""
#             SELECT batchstarttime, recipe, batchno, silono, matdesc, val, ts
#             FROM {src_table}
#             WHERE t_flag = 1
#             ORDER BY batchno, silono
#             """

#         batch_df = pd.read_sql(query, conn.engine)

#         if batch_df.empty:
#             print("  [INFO] No eligible batches found for transformation this cycle. Exiting the transformer...")
#         else:
#             eligible_batches = batch_df['batchno'].nunique()
#             print(f"  [INFO] Retrieved {len(batch_df)} source rows from {eligible_batches} eligible batch(es).")

#             # # DEBUG - 4
#             # exit(0)

#             # Transform batches
#             transformed_df = transformer.transform_batches(batch_df, SILONO_TO_BIN, dest_cols)
#             print(f"  [INFO] Transformed {len(batch_df)} records into {eligible_batches} batches.")
            
#             # # DEBUG - 5
#             # exit(0)
            
#             # Load transformed data and update source flag to 2
#             transformer.load_to_db(transformed_df, dest_table)
#             print(f"  [INFO] Loaded {len(transformed_df)} batches into the {dest_table}.")

#         print(f"[INFO] Transformation completed...")

#     except Exception as e:
#         print(f"[ERROR] ETL failed: {e}")

#     finally:
#         conn.close()
#         print("\n[END] ETL process complete.")
#         # print(f"\n[Waiting] Waiting to execute the Reverse Posting.... ")
#         time.sleep(2)
#         main()
        


# if __name__ == "__main__":
#     run_etl()








import time
import pandas as pd
from datetime import datetime
from N505_connector import Connector 
from pb2t_flag_setter import BatchFlagSetter
from transformer_pb2t import Transformer
from pb2t_rev_post_to_sap import main
from pair_coordinator_2t import PairCoordinator2T


# Silo-to-bin mapping for transformation
SILONO_TO_BIN = {
    'B01': 1, 'B02': 2, 'B03': 3, 'B04': 4, 'B05': 5, 'B06': 6, 'B10': 7,'B11': 8, 'B14': 9, 'B15': 10, 
    'B07': 11, 'B08': 12, 'B09': 13, 'B12': 14, 'B13': 15, 'B16': 16, 'B17': 17, 'A101-1': 18, 'A101-4': 19
}

def run_etl():
    print(f"\n#################################### N505 - PB2T JHIKA Plant Transformation & Reverse Posting ##################################")
    print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Initiating transformation & reverse posting")
    conn = Connector()
    conn.connect() 
    # DEBUG - 1
    exit(0)
    
    try:
        print("\n[INFO] Starting Batch Flag Setter...")
        flag_updater = BatchFlagSetter(
            conn.engine,
            batch_table_name="batchqty_pb2t",
            stage="PB",
        )

        flag_updater.update_flags()
        print("[INFO] Flag update module completed...")
        # # DEBUG - 2
        # exit(0)
        
        print("\n[INFO] Starting Batch Transformer...")
        transformer = Transformer(conn.engine)
        dest_table = "jh_bz_batchqty_pb2t"
        src_table = "batchqty_pb2t"

        # Get destination columns
        print("  [INFO] Get column names...")
        dest_cols = pd.read_sql(f"SELECT * FROM {dest_table} LIMIT 1", conn.engine).columns.tolist()
        if 'updatedon' in dest_cols:
            dest_cols.remove('updatedon')

        # # DEBUG - 3
        # exit(0)

        print("  [INFO] Fetch records for transformation...")
        # Fetch batches with t_flag = 1
        query = """
                SELECT
                    b.batchstarttime,
                    b.recipe,
                    b.batchno,
                    b.silono,
                    b.matdesc,
                    b.val,
                    b.ts

                FROM public.batchqty_pb2t b

                JOIN public.vw_jh_pb2t_batch_header h
                ON h.batch_no = b.batchno
                AND h.recipe_name = b.recipe

                JOIN public.jh_batch_pair_2t p
                ON p.plant_code = 'N505'
                AND p.batch_type = '2T'
                AND p.recipe_name = h.recipe_name
                AND p.pb_batch_no = h.batch_no
                AND p.pb_batch_start = h.batch_start

                WHERE b.t_flag = 1

                AND p.pb_transform_status = 'PENDING'

                AND p.pair_status IN
                (
                    'PAIRED',
                    'TRANSFORMING'
                )

                ORDER BY
                    p.logical_batch_no,
                    b.batchno,
                    b.silono;
            """

        batch_df = pd.read_sql(query, conn.engine)

        if batch_df.empty:
            print("  [INFO] No eligible batches found for transformation this cycle. Exiting the transformer...")
        else:
            eligible_batches = batch_df['batchno'].nunique()
            print(f"  [INFO] Retrieved {len(batch_df)} source rows from {eligible_batches} eligible batch(es).")

            # # DEBUG - 4
            # exit(0)

            # Transform batches
            transformed_df = transformer.transform_batches(batch_df, SILONO_TO_BIN, dest_cols)
            print(f"  [INFO] Transformed {len(batch_df)} records into {eligible_batches} batches.")
            
            # # DEBUG - 5
            # exit(0)
            
            # Load transformed data and update source flag to 2
            transformer.load_to_db(transformed_df, dest_table)
            print(f"  [INFO] Loaded {len(transformed_df)} batches into the {dest_table}.")

        print(f"[INFO] Transformation completed...")

    except Exception as e:
        print(f"[ERROR] ETL failed: {e}")

    finally:
        conn.close()
        print("\n[END] PB2T ETL process complete.")


if __name__ == "__main__":
    run_etl()