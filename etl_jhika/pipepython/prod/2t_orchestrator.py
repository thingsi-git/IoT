import pandas as pd
from datetime import datetime

from N505_connector import Connector

from batch_flag_setter import BatchFlagSetter
from pair_coordinator_2t import PairCoordinator2T

from transformer_pb2t import (
    Transformer as PBTransformer,
    SILONO_TO_BIN as PB_SILONO_TO_BIN,
)

from transformer_sb2t import (
    Transformer as SBTransformer,
    SILONO_TO_BIN as SB_SILONO_TO_BIN,
)

from combined_2t_reverse_post import CombinedReversePosting2T

# ============================================================
# DESTINATION COLUMN HELPER
# ============================================================


def get_destination_columns(engine, table_name):

    cols = pd.read_sql(
        f"""
        SELECT *
        FROM public.{table_name}
        LIMIT 1
        """,
        engine,
    ).columns.tolist()

    if "updatedon" in cols:
        cols.remove("updatedon")

    return cols


# ============================================================
# PB TRANSFORMATION
# ============================================================


def run_pb_transformation(engine):

    print("\n============================================================")
    print("[INFO] Starting paired PB2T transformation...")
    print("============================================================")

    src_table = "batchqty_pb2t"
    dest_table = "jh_bz_batchqty_pb2t"

    transformer = PBTransformer(engine)

    dest_cols = get_destination_columns(
        engine,
        dest_table,
    )

    # --------------------------------------------------------
    # VERY IMPORTANT
    #
    # t_flag=1 alone is NOT enough anymore.
    #
    # PB batch must exist in the permanent pair table.
    # --------------------------------------------------------

    query = """
        SELECT
            b.batchstarttime,
            b.recipename,
            b.batchno,
            b.silono,
            b.matdesc,
            b.val,
            b.ts

        FROM public.batchqty_pb2t b

        JOIN public.vw_jh_pb2t_batch_header h
          ON h.batch_no = b.batchno
         AND h.recipe_name = b.recipename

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
            b.silono
    """

    batch_df = pd.read_sql(
        query,
        engine,
    )

    if batch_df.empty:

        print("[INFO] No paired PB2T batches " "available for transformation.")

        return 0

    batch_count = batch_df["batchno"].nunique()

    print(f"[INFO] PB source rows: {len(batch_df)}")

    print(f"[INFO] PB physical batches: {batch_count}")

    transformed_df = transformer.transform_batches(
        batch_df,
        PB_SILONO_TO_BIN,
        dest_cols,
    )

    print(f"[INFO] PB transformed rows: " f"{len(transformed_df)}")

    success = transformer.load_to_db(
        transformed_df,
        dest_table,
    )

    if not success:

        raise RuntimeError("PB2T transformation/load failed.")

    print(f"[INFO] PB2T transformation completed " f"for {batch_count} batch(es).")

    return batch_count


# ============================================================
# SB TRANSFORMATION
# ============================================================


def run_sb_transformation(engine):

    print("\n============================================================")
    print("[INFO] Starting paired SB2T transformation...")
    print("============================================================")

    src_table = "batchqty_sb2t"
    dest_table = "jh_bz_batchqty_sb2t"

    transformer = SBTransformer(engine)

    dest_cols = get_destination_columns(
        engine,
        dest_table,
    )

    query = """
        SELECT
            b.batchstarttime,
            b.recipename,
            b.batchno,
            b.silono,
            b.matdesc,
            b.val,
            b.ts

        FROM public.batchqty_sb2t b

        JOIN public.vw_jh_sb2t_batch_header h
          ON h.batch_no = b.batchno
         AND h.recipe_name = b.recipename

        JOIN public.jh_batch_pair_2t p
          ON p.plant_code = 'N505'
         AND p.batch_type = '2T'
         AND p.recipe_name = h.recipe_name
         AND p.sb_batch_no = h.batch_no
         AND p.sb_batch_start = h.batch_start

        WHERE b.t_flag = 1

          AND p.sb_transform_status = 'PENDING'

          AND p.pair_status IN
          (
              'PAIRED',
              'TRANSFORMING'
          )

        ORDER BY
            p.logical_batch_no,
            b.batchno,
            b.silono
    """

    batch_df = pd.read_sql(
        query,
        engine,
    )

    if batch_df.empty:

        print("[INFO] No paired SB2T batches " "available for transformation.")

        return 0

    batch_count = batch_df["batchno"].nunique()

    print(f"[INFO] SB source rows: {len(batch_df)}")

    print(f"[INFO] SB physical batches: {batch_count}")

    transformed_df = transformer.transform_batches(
        batch_df,
        SB_SILONO_TO_BIN,
        dest_cols,
    )

    print(f"[INFO] SB transformed rows: " f"{len(transformed_df)}")

    success = transformer.load_to_db(
        transformed_df,
        dest_table,
    )

    if not success:

        raise RuntimeError("SB2T transformation/load failed.")

    print(f"[INFO] SB2T transformation completed " f"for {batch_count} batch(es).")

    return batch_count


# ============================================================
# GET DYNAMIC PAIRING START TIMESTAMP
# ============================================================


def get_pairing_start_ts(engine):

    query = """
        SELECT
            MAX(pb_batch_start) AS last_pb_start,
            MAX(sb_batch_start) AS last_sb_start
        FROM public.jh_batch_pair_2t
        WHERE
            plant_code = 'N505'
            AND batch_type = '2T'
            AND pair_status IN (
                'PAIRED',
                'TRANSFORMING',
                'READY_TO_POST',
                'POSTING',
                'POSTED'
            )
    """

    result = pd.read_sql(query, engine)

    last_pb_ts = result.iloc[0]["last_pb_start"]
    last_sb_ts = result.iloc[0]["last_sb_start"]

    # --------------------------------------------------------
    # FIRST RUN
    # --------------------------------------------------------

    if pd.isna(last_pb_ts) or pd.isna(last_sb_ts):

        pairing_start_ts = pd.Timestamp("2026-08-27 16:24:19")

        print("[PAIRING WATERMARK] " "No existing paired batches found.")

        print("[PAIRING WATERMARK] " f"Initial pairing start: {pairing_start_ts}")

    # --------------------------------------------------------
    # NORMAL RUN
    # --------------------------------------------------------

    else:

        last_pb_ts = pd.Timestamp(last_pb_ts)
        last_sb_ts = pd.Timestamp(last_sb_ts)

        # PB and SB progress independently.
        # Use the EARLIER watermark so that batches
        # from the slower side are not missed.

        watermark = min(last_pb_ts, last_sb_ts)

        # Small overlap for late-arriving data.
        pairing_start_ts = watermark - pd.Timedelta(minutes=10)

        print("[PAIRING WATERMARK] " f"Last PB paired start: {last_pb_ts}")

        print("[PAIRING WATERMARK] " f"Last SB paired start: {last_sb_ts}")

        print("[PAIRING WATERMARK] " f"Selected watermark: {watermark}")

        print("[PAIRING WATERMARK] " f"Dynamic pairing start: {pairing_start_ts}")

    return pairing_start_ts.strftime("%Y-%m-%d %H:%M:%S")


# ============================================================
# MASTER 2T ORCHESTRATOR
# ============================================================


def run_2t_etl():

    print("\n############################################################")

    print("# N505 JHIKA - COMBINED PB2T + SB2T PRODUCTION PIPELINE    #")

    print("############################################################")

    print(
        f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] "
        "Starting combined 2T pipeline"
    )

    conn = Connector()
    conn.connect()

    try:

        # ========================================================
        # DYNAMIC PAIRING WATERMARK
        # ========================================================

        PAIRING_START_TS = get_pairing_start_ts(conn.engine)

        print("\n[INFO] PAIRING_START_TS =", PAIRING_START_TS)
        
        # exit(0)

        # ========================================================
        # STEP 1
        # PB INDIVIDUAL READINESS
        # ========================================================

        print("\n============================================================")

        print("[STEP 1] PB2T Batch Flag Setter")

        print("============================================================")

        pb_flag_setter = BatchFlagSetter(
            conn.engine,
            batch_table_name="batchqty_pb2t",
            stage="PB",
            processing_start_ts=PAIRING_START_TS,
        )

        pb_flag_setter.update_flags()

        # ========================================================
        # STEP 2
        # SB INDIVIDUAL READINESS
        # ========================================================

        print("\n============================================================")

        print("[STEP 2] SB2T Batch Flag Setter")

        print("============================================================")

        sb_flag_setter = BatchFlagSetter(
            conn.engine,
            batch_table_name="batchqty_sb2t",
            stage="SB",
            processing_start_ts=PAIRING_START_TS,
        )

        sb_flag_setter.update_flags()
        
        # exit(0)

        # ========================================================
        # STEP 3
        # PB / SB PAIRING
        # ========================================================

        print("\n============================================================")

        print("[STEP 3] PB2T / SB2T Pair Coordinator")

        print("============================================================")

        pair_coordinator = PairCoordinator2T(
            conn.engine,
            pairing_start_ts=PAIRING_START_TS,
            plant_code="N505",
            batch_type="2T",
        )

        created_pairs = pair_coordinator.create_pairs()

        print(f"[INFO] New logical pairs created: " f"{len(created_pairs)}")
        
        # exit(0)

        # ========================================================
        # STEP 4
        # PB PAIRED TRANSFORMATION
        # ========================================================

        print("\n============================================================")

        print("[STEP 4] PB2T Paired Transformation")

        print("============================================================")

        pb_transformed = run_pb_transformation(conn.engine)

        # ========================================================
        # STEP 5
        # SB PAIRED TRANSFORMATION
        # ========================================================

        print("\n============================================================")

        print("[STEP 5] SB2T Paired Transformation")

        print("============================================================")

        sb_transformed = run_sb_transformation(conn.engine)
        
        # exit(0)

        # ========================================================
        # STEP 6
        # COMBINED SAP POSTING
        #
        # DO NOT ENABLE YET.
        #
        # We implement this after the paired-transform flow
        # has been validated.
        # ========================================================

        print("\n============================================================")

        print("[STEP 6] Combined SAP Reverse Posting")

        print("============================================================")

        print("[INFO] Starting combined SAP reverse posting...")

        # Future:
        poster = CombinedReversePosting2T(plant_code="N505")

        poster.process_pairs()

        # ========================================================
        # SUMMARY
        # ========================================================

        print("\n============================================================")

        print("[SUMMARY]")

        print("============================================================")

        print(f"New pairs created : {len(created_pairs)}")

        print(f"PB transformed    : {pb_transformed}")

        print(f"SB transformed    : {sb_transformed}")

    except Exception as e:

        print(f"\n[ERROR] Combined 2T ETL failed: {e}")

        raise

    finally:

        conn.close()

        print("\n[END] Combined PB2T + SB2T pipeline completed.")


if __name__ == "__main__":
    run_2t_etl()
