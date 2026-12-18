import time
import pandas as pd
from datetime import datetime
from N431_connector import Connector
from N431_flag_setter import BatchFlagSetter
from N431_transformer import Transformer
from N431_rev_post_to_sap import main

# Silo-to-bin mapping for transformation
SILONO_TO_BIN = {
    'SS01': 1, 'SS02': 2, 'B01_1': 3, 'B01_2': 4, 'B01_3': 5, 'B01_4': 6, 'B01_5': 7,'B01_6': 8, 'B01_7': 9, 'B01_8': 10,
    'B01_9': 11, 'WT_1': 12, 'OT_3': 13, 'OT_4': 14, 'M03': 15, 'M04': 16, 'M05': 17, 'M06': 18, 'SS05': 19, 'SS06': 20
}

def run_etl():
    print(f"\n#################################### N431 JAGDISHPUR Plant Transformation & Reverse Posting ##################################")
    print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Initiating transformation & reverse posting")
    conn = Connector()
    conn.connect()
    # # DEBUG - 1
    # exit(0)

    try:
        dest_table = "jgp_bz_batchqtytable1"
        src_table = "batchqtytable1"

        print("\n[INFO] Starting Batch Flag Setter...")
        flag_updater = BatchFlagSetter(conn.engine, src_table)
        flag_updater.update_flags()
        print("[INFO] Flag update module completed...")

        # # DEBUG - 2
        # exit(0)

        print("\n[INFO] Starting Batch Transformer...")
        transformer = Transformer(conn.engine)

        # Get destination columns
        print("  [INFO] Get column names...")
        dest_cols = pd.read_sql(f"SELECT * FROM {dest_table} LIMIT 1", conn.engine).columns.tolist()
        if 'updatedon' in dest_cols:
            dest_cols.remove('updatedon')
        if 'r_flag' in dest_cols:
            dest_cols.remove('r_flag')

        # # DEBUG - 3
        # exit(0)

        print("  [INFO] Fetch records for transformation...")
        # Fetch batches with flag = 1
        query = f"""
            SELECT batchstarttime, recipe, batchno, silono, matdesc, val, ts
            FROM {src_table}
            WHERE t_flag = 1
            ORDER BY batchno, silono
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

            # Load transformed data and update source flag to 2
            transformer.load_to_db(transformed_df, src_table, dest_table)
            print(f"  [INFO] Loaded {len(transformed_df)} batches into the {dest_table}.")

        # print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] ETL cycle completed.")
        print(f"[INFO] Transformation completed...")
            # time.sleep(RUN_INTERVAL)

    except Exception as e:
        print(f"[ERROR] ETL failed: {e}")

    finally:
        conn.close()
        # print("\n[END] ETL process complete.")
        print(f"\n[Waiting] Waiting to execute the Reverse Posting.... ")
        time.sleep(2)
        main()



if __name__ == "__main__":
    run_etl()