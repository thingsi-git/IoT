import pandas as pd
from datetime import datetime

from N505_connector import Connector

from batch_flag_setter_6t import BatchFlagSetter

from pair_coordinator_6t import PairCoordinator6T

from transformer_pb6t import (
    Transformer as PBTransformer,
    SILONO_TO_BIN as PB_SILONO_TO_BIN,
)

from transformer_sb6t import (
    Transformer as SBTransformer,
    SILONO_TO_BIN as SB_SILONO_TO_BIN,
)

from combined_6t_reverse_post import CombinedReversePosting6T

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

    # --------------------------------------------------------
    # updatedon is managed by destination DB / trigger.
    # Do not insert it from transformation.
    # --------------------------------------------------------

    if "updatedon" in cols:
        cols.remove("updatedon")

    return cols


# ============================================================
# PB6T TRANSFORMATION
# ============================================================


def run_pb_transformation(engine):

    print("\n============================================================")
    print("[INFO] Starting paired PB6T transformation...")
    print("============================================================")

    src_table = "batchqty_pb6t"
    dest_table = "jh_bz_batchqty_pb6t"

    transformer = PBTransformer(engine)

    dest_cols = get_destination_columns(
        engine,
        dest_table,
    )

    # --------------------------------------------------------
    # IMPORTANT
    #
    # t_flag=1 alone is NOT sufficient.
    #
    # PB6T batch must exist in permanent pair table.
    # --------------------------------------------------------

    query = """
        SELECT
            b.srcpk,
            b.batchstarttime,
            b.recipename,
            b.batchno,
            b.silobatchno,
            b.silono,
            b.matdesc,
            b.val,
            b.binstoptime,
            b.ts,
            b.fgbin,
            b.targetval,
            b.bypass,
            b.matcode

        FROM public.batchqty_pb6t b

        JOIN public.vw_jh_pb6t_batch_header h
          ON h.batch_no = b.batchno
         AND h.recipe_name = b.recipename

        JOIN public.jh_batch_pair_6t p
          ON p.plant_code = 'N505'
         AND p.batch_type = '6T'
         AND p.recipe_name = h.recipe_name
         AND p.pb_batch_no = h.batch_no
         AND p.pb_batch_start = h.batch_start

        WHERE
            b.t_flag = 1

            AND p.pb_transform_status = 'PENDING'

            AND p.pair_status IN
            (
                'PAIRED',
                'TRANSFORMING'
            )

        ORDER BY
            p.logical_batch_no,
            b.batchno,
            b.silono,
            b.srcpk
    """

    batch_df = pd.read_sql(
        query,
        engine,
    )

    if batch_df.empty:

        print("[INFO] No paired PB6T batches " "available for transformation.")

        return 0

    batch_count = batch_df["batchno"].nunique()

    print(f"[INFO] PB6T source rows: " f"{len(batch_df)}")

    print(f"[INFO] PB6T physical batches: " f"{batch_count}")

    transformed_df = transformer.transform_batches(
        batch_df,
        PB_SILONO_TO_BIN,
        dest_cols,
    )

    print(f"[INFO] PB6T transformed rows: " f"{len(transformed_df)}")

    success = transformer.load_to_db(
        transformed_df,
        dest_table,
    )

    if not success:

        raise RuntimeError("PB6T transformation/load failed.")

    print(f"[INFO] PB6T transformation completed " f"for {batch_count} batch(es).")

    return batch_count


# ============================================================
# SB6T TRANSFORMATION
# ============================================================


def run_sb_transformation(engine):

    print("\n============================================================")
    print("[INFO] Starting paired SB6T transformation...")
    print("============================================================")

    src_table = "batchqty_sb6t"
    dest_table = "jh_bz_batchqty_sb6t"

    transformer = SBTransformer(engine)

    dest_cols = get_destination_columns(
        engine,
        dest_table,
    )

    # --------------------------------------------------------
    # IMPORTANT
    #
    # SB6T is processed only when:
    #
    # t_flag = 1
    # pair exists
    # SB transformation is still PENDING
    # --------------------------------------------------------

    query = """
        SELECT
            b.srcpk,
            b.batchstarttime,
            b.recipename,
            b.batchno,
            b.silobatchno,
            b.silono,
            b.matdesc,
            b.val,
            b.binstoptime,
            b.ts,
            b.fgbin,
            b.targetval,
            b.bypass,
            b.matcode

        FROM public.batchqty_sb6t b

        JOIN public.vw_jh_sb6t_batch_header h
          ON h.batch_no = b.batchno
         AND h.recipe_name = b.recipename

        JOIN public.jh_batch_pair_6t p
          ON p.plant_code = 'N505'
        AND p.batch_type = '6T'
        AND p.sb_batch_no = h.batch_no
        AND p.recipe_name = h.recipe_name
        AND p.sb_batch_start = h.batch_start

        WHERE
            b.t_flag = 1

            AND p.sb_transform_status = 'PENDING'

            AND p.pair_status IN
            (
                'PAIRED',
                'TRANSFORMING'
            )

        ORDER BY
            p.logical_batch_no,
            b.batchno,
            b.silono,
            b.srcpk
    """

    batch_df = pd.read_sql(
        query,
        engine,
    )

    if batch_df.empty:

        print("[INFO] No paired SB6T batches " "available for transformation.")

        return 0

    batch_count = batch_df["batchno"].nunique()

    print(f"[INFO] SB6T source rows: " f"{len(batch_df)}")

    print(f"[INFO] SB6T physical batches: " f"{batch_count}")

    transformed_df = transformer.transform_batches(
        batch_df,
        SB_SILONO_TO_BIN,
        dest_cols,
    )

    print(f"[INFO] SB6T transformed rows: " f"{len(transformed_df)}")

    success = transformer.load_to_db(
        transformed_df,
        dest_table,
    )

    if not success:

        raise RuntimeError("SB6T transformation/load failed.")

    print(f"[INFO] SB6T transformation completed " f"for {batch_count} batch(es).")

    return batch_count


# ============================================================
# GET DYNAMIC PAIRING START TIMESTAMP
# ============================================================


def get_pairing_start_ts(engine):

    query = """
        SELECT
            MAX(pb_batch_start) AS last_pb_start,
            MAX(sb_batch_start) AS last_sb_start

        FROM public.jh_batch_pair_6t

        WHERE
            plant_code = 'N505'

            AND batch_type = '6T'

            AND pair_status IN
            (
                'PAIRED',
                'TRANSFORMING',
                'READY_TO_POST',
                'POSTING',
                'POSTED'
            )
    """

    result = pd.read_sql(
        query,
        engine,
    )

    last_pb_ts = result.iloc[0]["last_pb_start"]

    last_sb_ts = result.iloc[0]["last_sb_start"]

    # ========================================================
    # FIRST RUN
    # ========================================================

    if pd.isna(last_pb_ts) or pd.isna(last_sb_ts):

        # ----------------------------------------------------
        # IMPORTANT:
        #
        # Use the same 6T cutover timestamp that was agreed
        # for the 6T migration.
        #
        # Change this ONLY if your actual 6T cutover differs.
        # ----------------------------------------------------

        pairing_start_ts = pd.Timestamp("2026-08-20 16:53:41")

        print("[PAIRING WATERMARK] " "No existing 6T paired batches found.")

        print("[PAIRING WATERMARK] " f"Initial pairing start: " f"{pairing_start_ts}")

    # ========================================================
    # NORMAL RUN
    # ========================================================

    else:

        last_pb_ts = pd.Timestamp(last_pb_ts)

        last_sb_ts = pd.Timestamp(last_sb_ts)

        # ----------------------------------------------------
        # PB and SB progress independently.
        #
        # Use EARLIER watermark so batches from the slower
        # side are not missed.
        # ----------------------------------------------------

        watermark = min(
            last_pb_ts,
            last_sb_ts,
        )

        # ----------------------------------------------------
        # Small overlap for late-arriving data.
        # ----------------------------------------------------

        pairing_start_ts = watermark - pd.Timedelta(minutes=10)

        print("[PAIRING WATERMARK] " f"Last PB6T paired start: " f"{last_pb_ts}")

        print("[PAIRING WATERMARK] " f"Last SB6T paired start: " f"{last_sb_ts}")

        print("[PAIRING WATERMARK] " f"Selected watermark: " f"{watermark}")

        print("[PAIRING WATERMARK] " f"Dynamic pairing start: " f"{pairing_start_ts}")

    return pairing_start_ts.strftime("%Y-%m-%d %H:%M:%S")


# ============================================================
# MASTER 6T ORCHESTRATOR
# ============================================================


def run_6t_etl():

    print("\n############################################################")

    print("# N505 JHIKA - COMBINED PB6T + SB6T PRODUCTION PIPELINE    #")

    print("############################################################")

    print(
        f"\n[INFO {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] "
        "Starting combined 6T pipeline"
    )

    conn = Connector()
    conn.connect()
    
    # # Debug: 1
    # exit(0)

    try:

        # ====================================================
        # DYNAMIC PAIRING WATERMARK
        # ====================================================

        PAIRING_START_TS = get_pairing_start_ts(conn.engine)

        print(
            "\n[INFO] PAIRING_START_TS =",
            PAIRING_START_TS,
        )
        
        # Debug: 2
        # exit(0)

        # ====================================================
        # STEP 1
        # PB6T INDIVIDUAL READINESS
        # ====================================================

        print("\n============================================================")

        print("[STEP 1] PB6T Batch Flag Setter")

        print("============================================================")

        pb_flag_setter = BatchFlagSetter(
            conn.engine,
            batch_table_name="batchqty_pb6t",
            stage="PB6",
            processing_start_ts=PAIRING_START_TS,
        )

        pb_flag_setter.update_flags()

        # ====================================================
        # STEP 2
        # SB6T INDIVIDUAL READINESS
        # ====================================================

        print("\n============================================================")

        print("[STEP 2] SB6T Batch Flag Setter")

        print("============================================================")

        sb_flag_setter = BatchFlagSetter(
            conn.engine,
            batch_table_name="batchqty_sb6t",
            stage="SB6",
            processing_start_ts=PAIRING_START_TS,
        )

        sb_flag_setter.update_flags()
        
        # # Debug: 3
        # exit(0)

        # ====================================================
        # STEP 3
        # PB6T / SB6T PAIRING
        # ====================================================

        print("\n============================================================")

        print("[STEP 3] PB6T / SB6T Pair Coordinator")

        print("============================================================")

        pair_coordinator = PairCoordinator6T(
            conn.engine,
            pairing_start_ts=PAIRING_START_TS,
            plant_code="N505",
            batch_type="6T",
        )

        created_pairs = pair_coordinator.create_pairs()

        print(f"[INFO] New 6T logical pairs created: " f"{len(created_pairs)}")
        
        # # Debug: 4
        # exit(0)

        # ====================================================
        # STEP 4
        # PB6T PAIRED TRANSFORMATION
        # ====================================================

        print("\n============================================================")

        print("[STEP 4] PB6T Paired Transformation")

        print("============================================================")

        pb_transformed = run_pb_transformation(conn.engine)

        # ====================================================
        # STEP 5
        # SB6T PAIRED TRANSFORMATION
        # ====================================================

        print("\n============================================================")

        print("[STEP 5] SB6T Paired Transformation")

        print("============================================================")

        sb_transformed = run_sb_transformation(conn.engine)
        
        # # Debug: 4
        # exit(0)

        # ====================================================
        # STEP 6
        # COMBINED 6T SAP REVERSE POSTING
        # ====================================================

        print("\n============================================================")

        print("[STEP 6] Combined 6T SAP Reverse Posting")

        print("============================================================")

        print("[INFO] Starting combined 6T SAP reverse posting...")

        poster = CombinedReversePosting6T(plant_code="N505")

        poster.process_pairs()

        # ====================================================
        # SUMMARY
        # ====================================================

        print("\n============================================================")

        print("[6T SUMMARY]")

        print("============================================================")

        print(f"New pairs created : " f"{len(created_pairs)}")

        print(f"PB6T transformed  : " f"{pb_transformed}")

        print(f"SB6T transformed  : " f"{sb_transformed}")

    except Exception as e:

        print(f"\n[ERROR] Combined 6T ETL failed: {e}")

        raise

    finally:

        conn.close()

        print("\n[END] Combined PB6T + SB6T pipeline completed.")


# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":

    run_6t_etl()
