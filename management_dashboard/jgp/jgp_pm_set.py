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


# ======================================
# CONFIGURATION
# ======================================

PRODUCTION_MAP = {
    13: "Pellet mill - 1",
    14: "Pellet mill - 2",
}

RUNTIME_MAP = {
    8: "Pellet mill - 1",
    40: "Pellet mill - 2",
}

MAX_DELTA = (22.5 / 60.0) * 2.0

BATCH_DAYS = 5
SLEEP_SECONDS = 1
CHUNK_SIZE = 5000

HISTORY_START = "2026-01-01 00:00:00"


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
# MINUTE-WISE PRODUCTION DELTAS
# ======================================


def get_minute_deltas(engine, start, end):

    query = text("""
        SELECT
            tagindex,
            ts,
            val::numeric AS value

        FROM public.floattable

        WHERE tagindex IN (13, 14)

          AND ts >= (
              CAST(:start AS timestamp)
              - INTERVAL '2 minutes'
          )

          AND ts < CAST(:end AS timestamp)

          AND val IS NOT NULL

        ORDER BY
            tagindex,
            ts,
            pid
    """)

    df = pd.read_sql(query, engine, params={"start": start, "end": end})

    if df.empty:
        return pd.DataFrame(columns=["ts", "tagindex", "machine_name", "delta"])

    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")

    df["value"] = pd.to_numeric(df["value"], errors="coerce")

    df.dropna(subset=["ts", "value"], inplace=True)

    # Same as DATE_TRUNC('minute', ts)
    df["minute"] = df["ts"].dt.floor("min")

    # Same as MAX(val) per minute
    df = df.groupby(["minute", "tagindex"], as_index=False)["value"].max()

    df.sort_values(["tagindex", "minute"], inplace=True)

    # Same as LAG()
    df["delta"] = df.groupby("tagindex")["value"].diff()

    # Remove the two-minute lookback
    # after calculating the first delta
    df = df[
        (df["minute"] >= pd.Timestamp(start)) & (df["minute"] < pd.Timestamp(end))
    ].copy()

    df["machine_name"] = df["tagindex"].map(PRODUCTION_MAP)

    df.rename(columns={"minute": "ts"}, inplace=True)

    return df[["ts", "tagindex", "machine_name", "delta"]]


# ======================================
# PELLET PRODUCTION
# ======================================


def get_pellet_production(engine, start, end):

    df = get_minute_deltas(engine, start, end)

    if df.empty:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "machine_name": pd.Series(dtype="object"),
                "val": pd.Series(dtype="float64"),
            }
        )

    # ----------------------------------
    # RJP PRODUCTION VALIDATION
    # UNCHANGED
    # ----------------------------------

    df["valid_delta"] = 0.0

    max_delta = (22.5 / 60) * 2

    mask = (df["delta"] > 0) & (df["delta"] <= max_delta)

    df.loc[mask, "valid_delta"] = df.loc[mask, "delta"]

    # ----------------------------------
    # DAY-WISE PRODUCTION
    # ----------------------------------

    result = (
        df.assign(ts=df["ts"].dt.floor("D"))
        .groupby(["ts", "machine_name"], as_index=False)["valid_delta"]
        .sum()
    )

    result.rename(columns={"valid_delta": "val"}, inplace=True)

    result["ts"] = pd.to_datetime(result["ts"])

    del df
    gc.collect()

    return result[["ts", "machine_name", "val"]]


# ======================================
# PELLET RUN HOURS
# ======================================


def get_pellet_run_hours(engine, start, end):

    query = text("""
        SELECT
            tagindex,
            ts,
            val::numeric AS value,
            pid

        FROM public.runfloattable

        WHERE tagindex IN (8, 40)

          AND ts >= CAST(:start AS timestamp)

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

    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")

    df["value"] = pd.to_numeric(df["value"], errors="coerce")

    df.dropna(subset=["ts"], inplace=True)

    df.sort_values(["tagindex", "ts", "pid"], inplace=True)

    # ----------------------------------
    # LEAD TIMESTAMP
    # ----------------------------------

    df["next_ts"] = df.groupby("tagindex")["ts"].shift(-1)

    df["gap_seconds"] = (df["next_ts"] - df["ts"]).dt.total_seconds()

    end_time = pd.Timestamp(end)

    # Remove lookahead records
    df = df[df["ts"] < end_time].copy()

    # ----------------------------------
    # RUNNING SECONDS VALIDATION
    # ----------------------------------

    running = (
        (df["value"] > 0)
        & df["next_ts"].notna()
        & (df["gap_seconds"] > 0)
        & (df["gap_seconds"] <= 120)
    )

    remaining = (end_time - df["ts"]).dt.total_seconds().clip(lower=0)

    df["seconds"] = df["gap_seconds"].clip(upper=remaining).where(running, 0.0)

    df["machine_name"] = df["tagindex"].map(RUNTIME_MAP)

    # ----------------------------------
    # DAY-WISE RUN HOURS
    # ----------------------------------

    result = (
        df.assign(ts=df["ts"].dt.floor("D"))
        .groupby(["ts", "machine_name"], as_index=False)["seconds"]
        .sum()
    )

    result["run_hour"] = (result["seconds"] / 3600.0).round(2)

    result.drop(columns=["seconds"], inplace=True)

    del df
    gc.collect()

    return result[["ts", "machine_name", "run_hour"]]


# ======================================
# PREPARE DATA
# ======================================


def prepare_data(start, end):

    total_start = time.perf_counter()

    engine = get_engine(IRON_DB)

    try:

        t = time.perf_counter()

        production = get_pellet_production(engine, start, end)

        print(
            "Production:",
            round(time.perf_counter() - t, 2),
            "sec rows:",
            len(production),
        )

        t = time.perf_counter()

        run_hour = get_pellet_run_hours(engine, start, end)

        print(
            "Run Hour:", round(time.perf_counter() - t, 2), "sec rows:", len(run_hour)
        )

    finally:

        engine.dispose()

    # ----------------------------------
    # MERGE PRODUCTION + RUN HOURS
    # ----------------------------------

    df = production.merge(
        run_hour, on=["ts", "machine_name"], how="left", validate="one_to_one"
    )

    df["run_hour"] = df["run_hour"].fillna(0.0)

    df.sort_values(["ts", "machine_name"], inplace=True)

    df.reset_index(drop=True, inplace=True)

    print("Prepare total:", round(time.perf_counter() - total_start, 2), "sec")

    del production
    del run_hour

    gc.collect()

    return df[["ts", "machine_name", "val", "run_hour"]]


# ======================================
# IRON-LAYER VALIDATION
# READ-ONLY
# ======================================


def validate_iron(start, end):

    engine = get_engine(IRON_DB)

    try:

        df = get_minute_deltas(engine, start, end)

        if df.empty:

            print("No source production readings")

            return

        df["rjp"] = df["delta"].where(
            (df["delta"] > 0) & (df["delta"] <= MAX_DELTA), 0.0
        )

        df["positive"] = df["delta"].clip(lower=0).fillna(0)

        df["net"] = df["delta"].fillna(0)

        df["high"] = df["delta"].where(df["delta"] > MAX_DELTA, 0.0)

        df["negative_event"] = (df["delta"] < 0).astype(int)

        df["high_event"] = (df["delta"] > MAX_DELTA).astype(int)

        report = df.groupby(["tagindex", "machine_name"], as_index=False).agg(
            rjp_method_mt=("rjp", "sum"),
            positive_only_mt=("positive", "sum"),
            net_counter_change_mt=("net", "sum"),
            rejected_positive_mt=("high", "sum"),
            negative_events=("negative_event", "sum"),
            high_events=("high_event", "sum"),
        )

        print()
        print("===== JGP IRON VALIDATION =====")

        print(report.round(3).to_string(index=False))

        print("Net and positive-only totals " "are diagnostic only.")

    finally:

        engine.dispose()


# ======================================
# PRE-INSERT VALIDATION
# ======================================


def validate_pre_insert(df, start, end):

    expected = ["ts", "machine_name", "val", "run_hour"]

    if list(df.columns) != expected:

        raise ValueError("Unexpected Gold payload columns")

    if df.empty:

        print("Pre-insert: no production rows")

        return

    if df[expected].isna().any().any():

        raise ValueError("Null values in Gold payload")

    if df.duplicated(["ts", "machine_name"]).any():

        raise ValueError("Duplicate date/machine records")

    if not df["machine_name"].isin(PRODUCTION_MAP.values()).all():

        raise ValueError("Unknown machine in Gold payload")

    if (df["val"] < 0).any() or (df["run_hour"] < 0).any():

        raise ValueError("Negative production or runtime")

    if (df["run_hour"] > 24).any():

        raise ValueError("Daily runtime above 24 hours")

    dates = pd.to_datetime(df["ts"])

    start_date = pd.Timestamp(start).floor("D")
    end_date = pd.Timestamp(end).ceil("D")

    if not dates.between(start_date, end_date, inclusive="left").all():

        raise ValueError("Timestamp outside date range")

    print("Pre-insert validation passed:", len(df), "records")


# ======================================
# DELETE TARGET
# ======================================


def delete_target(start_date, end_date, conn):

    with conn.cursor() as cur:

        cur.execute(
            """
            CALL public.delete_jgp_pelletmill_data(
                %s,
                %s
            )
            """,
            (start_date, end_date),
        )

    print("Deleted:", start_date, "to", end_date)


# ======================================
# INSERT CHUNKS
# ======================================


def insert_chunks(df, conn):

    rows = df.to_dict(orient="records")

    total = len(rows)

    with conn.cursor() as cur:

        for i in range(0, total, CHUNK_SIZE):

            payload = json.dumps(rows[i : i + CHUNK_SIZE], default=str, allow_nan=False)

            cur.execute(
                """
                CALL public.insert_jgp_pelletmill_data_jsonb(
                    %s::jsonb
                )
                """,
                (payload,),
            )

            print("Inserted:", min(i + CHUNK_SIZE, total), "/", total)


# ======================================
# LOAD GOLD LAYER
# ======================================


def load_target(df, start_date, end_date):

    # Always validate BEFORE deleting Gold
    validate_pre_insert(df, start_date, end_date)

    conn = get_psycopg_conn(TARGET_DB)

    try:

        delete_target(start_date, end_date, conn)

        if not df.empty:

            insert_chunks(df, conn)

        # Delete and insert commit together
        conn.commit()

        print("Gold load committed successfully")

    except Exception:

        conn.rollback()

        print("Gold load failed. Transaction rolled back.")

        raise

    finally:

        conn.close()


# ======================================
# FULL HISTORICAL LOAD
# ======================================


def main_full():

    job_start = time.perf_counter()

    print("===== JGP FULL LOAD START =====")

    current = datetime.strptime(HISTORY_START, "%Y-%m-%d %H:%M:%S")

    end = datetime.now().replace(minute=0, second=0, microsecond=0)

    while current < end:

        chunk_end = min(current + timedelta(days=BATCH_DAYS), end)

        start_str = current.strftime("%Y-%m-%d %H:%M:%S")

        end_str = chunk_end.strftime("%Y-%m-%d %H:%M:%S")

        print()
        print("Processing:", start_str, "to", end_str)

        try:

            df = prepare_data(start_str, end_str)

            print("Rows prepared:", len(df))

            load_target(df, start_str, end_str)

            del df
            gc.collect()

            print("Chunk completed")

            time.sleep(SLEEP_SECONDS)

        except Exception:

            print("FAILED CHUNK:", start_str, end_str)

            raise

        current = chunk_end

    print("===== JGP FULL LOAD COMPLETED =====")

    print("Total time:", round(time.perf_counter() - job_start, 2), "sec")


# ======================================
# DAILY REFRESH
# ======================================


def main_daily():

    job_start = time.perf_counter()

    print("===== JGP DAILY REFRESH START =====")

    now = datetime.now()

    # RJP window: yesterday midnight to now
    start_dt = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(
        days=1
    )

    start_date = start_dt.strftime("%Y-%m-%d %H:%M:%S")

    end_date = now.strftime("%Y-%m-%d %H:%M:%S")

    print("Window:", start_date, "to", end_date)

    df = prepare_data(start_date, end_date)

    print("Rows prepared:", len(df))

    load_target(df, start_date, end_date)

    del df
    gc.collect()

    print("===== JGP DAILY REFRESH COMPLETED =====")

    print("Total time:", round(time.perf_counter() - job_start, 2), "sec")


# ======================================
# MAIN
# ======================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(description="JGP Pellet Mill Pipeline")

    parser.add_argument(
        "--mode", choices=["validate", "daily", "full"], default="daily"
    )

    parser.add_argument("--start", default="2026-10-25 00:00:00")

    parser.add_argument("--end", default="2026-10-26 00:00:00")

    args = parser.parse_args()

    if args.mode == "validate":

        validate_iron(args.start, args.end)

    elif args.mode == "full":

        main_full()

    else:

        main_daily()
