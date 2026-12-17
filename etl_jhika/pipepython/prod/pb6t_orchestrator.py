import time
import pandas as pd
from datetime import datetime
from N505_connector import Connector 
from pb6t_flag_setter import BatchFlagSetter
from transformer_pb6t import Transformer
from pb6t_rev_post_to_sap import main


# Silo-to-bin mapping for transformation
SILONO_TO_BIN = {
    'B10': 1, 'B11': 2, 'B14': 3, 'B15': 4, 'B18': 5, 'B19': 6, 'B23': 7, 'B12': 8, 'B13': 9, 'B16': 10,
    'B17': 11, 'B20': 12, 'B21': 13, 'B22': 14, 'B26': 15, 'B27': 16, 'B24': 17, 'B25': 18,  'B28': 19, 'B29': 20,
    'B30': 21, 'B31': 22, 'A101-1': 23, 'A101-4': 24
}

def run_etl():
    print(f"\n#################################### N505 - PB6T JHIKA Plant Transformation & Reverse Posting ##################################")
    print(f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Initiating transformation & reverse posting")
    conn = Connector()
    conn.connect()
    
    # DEBUG - 1
    # exit(0)
    
    try:
        print("\n[INFO] Starting Batch Flag Setter...")
        flag_updater = BatchFlagSetter(conn.engine)
        flag_updater.update_flags()
        print("[INFO] Flag update module completed...")
        # # DEBUG - 2
        # exit(0)
        
        print("\n[INFO] Starting Batch Transformer...")
        transformer = Transformer(conn.engine)
        dest_table = "jh_bz_batchqty_pb6t"
        src_table = "batchqty_pb6t"

        # Get destination columns
        print("  [INFO] Get column names...")
        dest_cols = pd.read_sql(f"SELECT * FROM {dest_table} LIMIT 1", conn.engine).columns.tolist()
        if 'updatedon' in dest_cols:
            dest_cols.remove('updatedon')

        # # DEBUG - 3
        # exit(0)

        print("  [INFO] Fetch records for transformation...")
        # Fetch batches with t_flag = 1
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
            
            # # # DEBUG - 5
            # exit(0)
            
            # Load transformed data and update source flag to 2
            transformer.load_to_db(transformed_df, dest_table)
            print(f"  [INFO] Loaded {len(transformed_df)} batches into the {dest_table}.")

        # print(f"[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] ETL cycle completed.")
        print(f"[INFO] Transformation completed...")
            # time.sleep(RUN_INTERVAL)

    except Exception as e:
        print(f"[ERROR] ETL failed: {e}")

    finally:
        conn.close()
        print("\n[END] ETL process complete.")
        # print(f"\n[Waiting] Waiting to execute the Reverse Posting.... ")
        # time.sleep(2)
        # main()


if __name__ == "__main__":
    run_etl()