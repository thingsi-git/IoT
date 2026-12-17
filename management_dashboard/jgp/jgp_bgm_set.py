import os
import psycopg2
import pandas as pd
import json
import time
import gc
import argparse

from datetime import datetime, timedelta
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ======================================
# DATABASE CONFIGURATION
# ======================================


IRON_DB = {
    "host": "127.0.0.1",
    "database": "ibg_jgp",
    "user": "postgres",
    "password": "Nmnv@12021976",
    "port": 5432,
}


TARGET_DB = {
    "host": "127.0.0.1",
    "database": "ibg_kakashi",
    "user": "postgres",
    "password": "Nmnv@12021976",
    "port": 5432,
}


BATCH_DAYS = 6
SLEEP_SECONDS = 2

HISTORY_START = "2026-01-01 00:00:00"


# ======================================
# JGP BAGGING MACHINE MAPPING
# ======================================

TAG_MAP = {
    9: "Bagging 1",
    10: "Bagging 2",
    11: "Bagging 3",
    12: "Bagging 4",
}


# ======================================
# DATABASE CONNECTIONS
# ======================================


def get_engine(db):

    url = URL.create(
        drivername="postgresql+psycopg2",
        username=db["user"],
        password=db["password"],
        host=db["host"],
        port=db["port"],
        database=db["database"],
    )

    return create_engine(url, pool_pre_ping=True)


def get_psycopg_conn(db):

    return psycopg2.connect(**db)


# ======================================
# BGM PRODUCTION - DAY WISE
# ======================================


def get_bgm_production(engine, start, end):

    query = text("""
        SELECT
            ts,
            machinename AS machine_name,
            targetweight::numeric AS target_weight,
            actualweight::numeric AS actual_weight

        FROM public.packingtable

        WHERE ts >= :start
          AND ts < :end
          AND machinename IN (
              'Bagging 1',
              'Bagging 2',
              'Bagging 3',
              'Bagging 4'
          )
    """)

    df = pd.read_sql(query, engine, params={"start": start, "end": end})

    if df.empty:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "machine_name": pd.Series(dtype="object"),
                "target_weight": pd.Series(dtype="float64"),
                "actual_weight": pd.Series(dtype="float64"),
            }
        )

    # ----------------------------------
    # DATA TYPE CONVERSION
    # ----------------------------------

    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")

    df["machine_name"] = df["machine_name"].astype("string").str.strip()

    df["target_weight"] = pd.to_numeric(df["target_weight"], errors="coerce").fillna(0)

    df["actual_weight"] = pd.to_numeric(df["actual_weight"], errors="coerce").fillna(0)

    # ----------------------------------
    # REMOVE INVALID RECORDS
    # ----------------------------------

    df = df[
        df["ts"].notna() & df["machine_name"].notna() & (df["machine_name"] != "")
    ].copy()

    # ----------------------------------
    # DAY WISE AGGREGATION
    # ----------------------------------

    df["ts"] = df["ts"].dt.floor("D")

    result = df.groupby(["ts", "machine_name"], as_index=False).agg(
        target_weight=("target_weight", "sum"), actual_weight=("actual_weight", "sum")
    )

    # ----------------------------------
    # KG TO MT
    # ----------------------------------

    result["target_weight"] = result["target_weight"] / 1000.0

    result["actual_weight"] = result["actual_weight"] / 1000.0

    result["ts"] = pd.to_datetime(result["ts"])

    del df
    gc.collect()

    return result


# ======================================
# RUN HOURS - DAY WISE
# ======================================


def get_run_hours(engine, start, end):

    # Extra 2 minutes to calculate
    # the final interval in the window.

    query = text("""
        SELECT
            tagindex,
            ts,
            val::numeric AS val

        FROM public.runfloattable

        WHERE tagindex IN (9, 10, 11, 12)
          AND ts >= :start
          AND ts < (
              CAST(:end AS timestamp)
              + INTERVAL '2 minutes'
          )

        ORDER BY
            tagindex,
            ts,
            pid
    """)

    df = pd.read_sql(query, engine, params={"start": start, "end": end})

    if df.empty:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "machine_name": pd.Series(dtype="object"),
                "run_hour": pd.Series(dtype="float64"),
            }
        )

    # ----------------------------------
    # MACHINE MAPPING
    # ----------------------------------

    df["machine_name"] = df["tagindex"].map(TAG_MAP)

    # ----------------------------------
    # DATA CONVERSION
    # ----------------------------------

    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")

    df["val"] = pd.to_numeric(df["val"], errors="coerce")

    df = df[df["ts"].notna() & df["machine_name"].notna()].copy()

    # ----------------------------------
    # SORT RECORDS
    # ----------------------------------

    df.sort_values(["tagindex", "ts"], inplace=True, kind="mergesort")

    # ----------------------------------
    # LEAD TIMESTAMP
    # ----------------------------------

    df["next_ts"] = df.groupby("tagindex")["ts"].shift(-1)

    # ----------------------------------
    # TIME DIFFERENCE
    # ----------------------------------

    df["gap_seconds"] = (df["next_ts"] - df["ts"]).dt.total_seconds()

    # ----------------------------------
    # REMOVE LOOKAHEAD ROWS
    # ----------------------------------

    end_dt = pd.Timestamp(end)

    df = df[df["ts"] < end_dt].copy()

    # ----------------------------------
    # CALCULATE RUNNING SECONDS
    # ----------------------------------

    df["run_seconds"] = 0.0

    running = (
        (df["val"] > 0)
        & df["next_ts"].notna()
        & (df["gap_seconds"] > 0)
        & (df["gap_seconds"] <= 120)
    )

    # Clip the final interval at end_dt.
    # This preserves the requested date window.

    remaining_seconds = (end_dt - df["ts"]).dt.total_seconds().clip(lower=0)

    df.loc[running, "run_seconds"] = df.loc[running, "gap_seconds"].clip(
        upper=remaining_seconds.loc[running]
    )

    # ----------------------------------
    # DAY WISE AGGREGATION
    # ----------------------------------

    df["ts"] = df["ts"].dt.floor("D")

    result = df.groupby(["ts", "machine_name"], as_index=False)["run_seconds"].sum()

    # ----------------------------------
    # SECONDS TO HOURS
    # ----------------------------------

    result["run_hour"] = (result["run_seconds"] / 3600.0).round(2)

    result.drop(columns=["run_seconds"], inplace=True)

    result["ts"] = pd.to_datetime(result["ts"])

    del df
    gc.collect()

    return result


# ======================================
# PREPARE FINAL DATA
# ======================================


def prepare_data(start, end):

    total_start = time.perf_counter()

    engine = get_engine(IRON_DB)

    try:

        # ----------------------------------
        # BGM PRODUCTION
        # ----------------------------------

        t = time.perf_counter()

        bgm = get_bgm_production(engine, start, end)

        print("BGM:", round(time.perf_counter() - t, 2), "sec rows:", len(bgm))

        # ----------------------------------
        # RUN HOURS
        # ----------------------------------

        t = time.perf_counter()

        run_hour = get_run_hours(engine, start, end)

        print(
            "Run Hour:", round(time.perf_counter() - t, 2), "sec rows:", len(run_hour)
        )

    finally:

        engine.dispose()

    # ----------------------------------
    # MERGE DATA
    # ----------------------------------

    t = time.perf_counter()

    df = bgm.merge(
        run_hour, on=["ts", "machine_name"], how="outer", validate="one_to_one"
    )

    # ----------------------------------
    # HANDLE MISSING VALUES
    # ----------------------------------

    df["target_weight"] = df["target_weight"].fillna(0)

    df["actual_weight"] = df["actual_weight"].fillna(0)

    df["run_hour"] = df["run_hour"].fillna(0)

    # ----------------------------------
    # SORT FINAL DATA
    # ----------------------------------

    df.sort_values(["ts", "machine_name"], inplace=True)

    df.reset_index(drop=True, inplace=True)

    print("Merge:", round(time.perf_counter() - t, 2), "sec")

    print("Prepare total:", round(time.perf_counter() - total_start, 2), "sec")

    print("Final prepared rows:", len(df))

    del bgm
    del run_hour

    gc.collect()

    return df


# ======================================
# DELETE AND INSERT TARGET
# ======================================


def load_target(df, start_date, end_date):

    start = time.perf_counter()

    rows = df.to_dict(orient="records")

    payload = json.dumps(rows, default=str)

    conn = get_psycopg_conn(TARGET_DB)

    cur = conn.cursor()

    try:

        # ----------------------------------
        # DELETE EXISTING DATE RANGE
        # ----------------------------------

        cur.execute(
            """
            CALL public.delete_jgp_bgm_data(
                %s,
                %s
            )
            """,
            (start_date, end_date),
        )

        print("Existing date-range data deleted")

        # ----------------------------------
        # INSERT NEW DATA
        # ----------------------------------

        if not df.empty:

            cur.execute(
                """
                CALL public.insert_jgp_bgm_data_jsonb(
                    %s::jsonb
                )
                """,
                (payload,),
            )

        # Commit delete and insert together.
        # Failure rolls back both operations.

        conn.commit()

    except Exception:

        conn.rollback()
        raise

    finally:

        cur.close()
        conn.close()

    print("Inserted:", len(df), "rows")

    print("Target load:", round(time.perf_counter() - start, 2), "sec")

    del rows
    del payload

    gc.collect()


# ======================================
# FULL HISTORICAL LOAD
# ======================================


def main_full():

    job_start = time.perf_counter()

    print("===== JGP BGM FULL LOAD START =====")

    start_date = datetime.strptime(HISTORY_START, "%Y-%m-%d %H:%M:%S")

    # Only completed days.
    end_date = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)

    current = start_date
    batch_no = 1

    while current < end_date:

        chunk_end = current + timedelta(days=BATCH_DAYS)

        if chunk_end > end_date:
            chunk_end = end_date

        start_str = current.strftime("%Y-%m-%d %H:%M:%S")

        end_str = chunk_end.strftime("%Y-%m-%d %H:%M:%S")

        print()
        print("======================================")
        print("Batch:", batch_no)

        print("Processing:", start_str, "to", end_str)

        print("======================================")

        try:

            df = prepare_data(start_str, end_str)

            print("Rows prepared:", len(df))

            load_target(df, start_str, end_str)

            del df
            gc.collect()

            print("Batch DataFrame deleted")

            print("Sleeping", SLEEP_SECONDS, "seconds...")

            time.sleep(SLEEP_SECONDS)

        except Exception:

            print("FAILED CHUNK:", start_str, "to", end_str)

            raise

        current = chunk_end
        batch_no += 1

    print("===== JGP BGM FULL LOAD COMPLETED =====")

    print("Total time:", round(time.perf_counter() - job_start, 2), "sec")


# ======================================
# DAILY REFRESH
# PREVIOUS COMPLETED DAY
# ======================================


def main_daily():

    job_start = time.perf_counter()

    print("===== JGP BGM DAILY REFRESH START =====")

    now = datetime.now()

    end_dt = now.replace(hour=0, minute=0, second=0, microsecond=0)

    start_dt = end_dt - timedelta(days=1)

    start_date = start_dt.strftime("%Y-%m-%d %H:%M:%S")

    end_date = end_dt.strftime("%Y-%m-%d %H:%M:%S")

    print("Window:", start_date, "to", end_date)

    # ----------------------------------
    # PREPARE DATA
    # ----------------------------------

    df = prepare_data(start_date, end_date)

    print("Rows prepared:", len(df))

    # ----------------------------------
    # DELETE AND INSERT
    # ----------------------------------

    load_target(df, start_date, end_date)

    del df
    gc.collect()

    print("Daily DataFrame deleted")

    print("===== JGP BGM DAILY REFRESH COMPLETED =====")

    print("Total time:", round(time.perf_counter() - job_start, 2), "sec")


# ======================================
# MAIN
# ======================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(description="JGP BGM Production Pipeline")

    parser.add_argument("--mode", choices=["daily", "full"], default="daily")

    args = parser.parse_args()

    if args.mode == "full":
        main_full()

    else:
        main_daily()
