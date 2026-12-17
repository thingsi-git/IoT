import psycopg2
import pandas as pd
import json
import time
import gc
import argparse
import math

from datetime import datetime, timedelta
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ======================================
# DATABASE CONFIGURATION - SAME AS RJP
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
# JGP TAG CONFIGURATION
# ======================================

ENERGY_TAGS = [47, 53, 56, 59, 62, 68, 65, 71, 136, 93, 89, 145]

STEAM_TAGS = [1, 2]

CHUNK_HOURS = 5
INSERT_CHUNK_SIZE = 5000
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
# EMPTY DATAFRAMES
# ======================================


def empty_frame(column):

    return pd.DataFrame(
        {"ts": pd.Series(dtype="datetime64[ns]"), column: pd.Series(dtype="float64")}
    )


# ======================================
# PRODUCTION - SAME RJP FORMULA
# JGP MATERIAL EXCLUSION: RAW WATER
# ======================================


def get_production(engine, start, end):

    query = text("""
        SELECT

            DATE_TRUNC(
                'hour',
                batchstarttime
            ) AS ts,

            SUM(
                CASE
                    WHEN targetval > 0
                     AND val > targetval * 10

                    THEN targetval

                    ELSE val
                END
            ) / 1000.0 AS production

        FROM public.batchqtytable1

        WHERE batchstarttime >= CAST(:start AS timestamp)

          AND batchstarttime < CAST(:end AS timestamp)

          AND COALESCE(
                UPPER(TRIM(matdesc)),
                ''
              ) <> 'RAW WATER'

        GROUP BY 1

        ORDER BY 1
    """)

    df = pd.read_sql(query, engine, params={"start": start, "end": end})

    if df.empty:
        return empty_frame("production")

    df["ts"] = pd.to_datetime(df["ts"])

    df["production"] = pd.to_numeric(df["production"], errors="raise")

    return df[["ts", "production"]]


# ======================================
# STEAM DATA - SAME RJP LOGIC
# JGP TAGS: 1, 2
# ======================================


def get_steam_data(engine, start, end):

    query = text("""
        SELECT

            tagindex,
            ts,
            millitm,
            pid,
            val::numeric AS value

        FROM public.floattable

        WHERE tagindex IN (1, 2)

          AND val IS NOT NULL

          AND ts >= (
              CAST(:start AS timestamp)
              - INTERVAL '1 hour'
          )

          AND ts < CAST(:end AS timestamp)

        ORDER BY
            tagindex,
            ts,
            millitm,
            pid
    """)

    df = pd.read_sql(query, engine, params={"start": start, "end": end})

    if df.empty:
        return empty_frame("steam")

    df["ts"] = pd.to_datetime(df["ts"])

    df["value"] = pd.to_numeric(df["value"], errors="raise")

    df.sort_values(["tagindex", "ts", "millitm", "pid"], inplace=True)

    # Same as SQL LAG()
    df["prev_value"] = df.groupby("tagindex")["value"].shift(1)

    df["steam_diff"] = df["value"] - df["prev_value"]

    # First reading has no previous value
    df.loc[df["prev_value"].isna(), "steam_diff"] = 0

    # RJP meter-reset handling
    df.loc[df["value"] < df["prev_value"], "steam_diff"] = df["value"]

    # Hourly buckets
    df["ts"] = df["ts"].dt.floor("h")

    # Remove one-hour buffer after LAG
    df = df[df["ts"] >= pd.Timestamp(start)].copy()

    result = df.groupby("ts", as_index=False)["steam_diff"].sum()

    result["steam"] = result["steam_diff"] / 1000.0

    result.drop(columns=["steam_diff"], inplace=True)

    return result[["ts", "steam"]]


# ======================================
# ELECTRICITY DATA - SAME RJP LOGIC
# JGP TAGS: 12 ELECTRICITY METERS
# ======================================


def get_electricity_data(engine, start, end):

    query = text("""
        SELECT

            tagindex,
            ts,
            millitm,
            pid,
            val::numeric AS value

        FROM public.floattable

        WHERE tagindex IN (
            47, 53, 56, 59,
            62, 68, 65, 71,
            136, 93, 89, 145
        )

          AND ts >= CAST(:start AS timestamp)

          AND ts < CAST(:end AS timestamp)

          AND val IS NOT NULL

          AND val > 0

        ORDER BY
            tagindex,
            ts,
            millitm,
            pid
    """)

    df = pd.read_sql(query, engine, params={"start": start, "end": end})

    if df.empty:
        return empty_frame("energy")

    df["ts"] = pd.to_datetime(df["ts"])

    df["value"] = pd.to_numeric(df["value"], errors="raise")

    df.sort_values(["tagindex", "ts", "millitm", "pid"], inplace=True)

    # Hourly bucket
    df["hour_ts"] = df["ts"].dt.floor("h")

    # First and last reading per hour/tag
    hourly = (
        df.groupby(["hour_ts", "tagindex"])
        .agg(start_val=("value", "first"), end_val=("value", "last"))
        .reset_index()
    )

    # Same as RJP:
    # GREATEST(last - first, 0)
    hourly["consumption_kwh"] = hourly["end_val"] - hourly["start_val"]

    hourly.loc[hourly["consumption_kwh"] < 0, "consumption_kwh"] = 0

    # Sum all electricity tags per hour
    result = hourly.groupby("hour_ts", as_index=False)["consumption_kwh"].sum()

    result.rename(columns={"hour_ts": "ts", "consumption_kwh": "energy"}, inplace=True)

    return result[["ts", "energy"]]


# ======================================
# PREPARE DATA - SAME RJP OUTER JOINS
# ======================================


def prepare_data(start, end):

    total_start = time.perf_counter()

    engine = get_engine(IRON_DB)

    try:

        t = time.perf_counter()

        production = get_production(engine, start, end)

        print(
            "Production:",
            round(time.perf_counter() - t, 2),
            "sec rows:",
            len(production),
        )

        t = time.perf_counter()

        steam = get_steam_data(engine, start, end)

        print("Steam:", round(time.perf_counter() - t, 2), "sec rows:", len(steam))

        t = time.perf_counter()

        energy = get_electricity_data(engine, start, end)

        print("Energy:", round(time.perf_counter() - t, 2), "sec rows:", len(energy))

    finally:

        engine.dispose()

    t = time.perf_counter()

    for frame in [production, steam, energy]:
        frame["ts"] = pd.to_datetime(frame["ts"])

    # Same RJP OUTER JOIN logic
    df = production.merge(steam, on="ts", how="outer", validate="one_to_one")

    df = df.merge(energy, on="ts", how="outer", validate="one_to_one")

    df.fillna({"production": 0, "steam": 0, "energy": 0}, inplace=True)

    df.sort_values("ts", inplace=True)

    df.reset_index(drop=True, inplace=True)

    print("Merge:", round(time.perf_counter() - t, 2), "sec")

    print("Prepare total:", round(time.perf_counter() - total_start, 2), "sec")

    return df[["ts", "production", "steam", "energy"]]


# ======================================
# IRON-LAYER VALIDATION BEFORE GOLD
# ======================================


def validate_pre_insert(df, start, end):

    expected = ["ts", "production", "steam", "energy"]

    if list(df.columns) != expected:

        raise ValueError(f"Unexpected columns: {list(df.columns)}")

    if df.empty:
        print("VALIDATION: No rows in this chunk")
        return

    if df[expected].isna().any().any():

        raise ValueError("Validation failed: NULL values")

    if df["ts"].duplicated().any():

        raise ValueError("Validation failed: duplicate hours")

    start_ts = pd.Timestamp(start)
    end_ts = pd.Timestamp(end)

    if not ((df["ts"] >= start_ts) & (df["ts"] < end_ts)).all():

        raise ValueError("Validation failed: timestamps outside chunk")

    if not (df["ts"] == df["ts"].dt.floor("h")).all():

        raise ValueError("Validation failed: non-hourly timestamps")

    for column in ["production", "steam", "energy"]:

        values = pd.to_numeric(df[column], errors="raise")

        if not values.map(math.isfinite).all():

            raise ValueError(f"Non-finite values in {column}")

    # No negative-production rejection:
    # preserve the validated RJP business formula.

    print("VALIDATION PASSED:", len(df), "rows")

    print(df.to_string(index=False))


# ======================================
# GOLD TABLE PRE-FLIGHT CHECK
# ======================================


def check_gold_target():

    conn = get_psycopg_conn(TARGET_DB)

    try:

        with conn.cursor() as cur:

            # Verify required columns are present
            cur.execute("""
                SELECT
                    column_name,
                    is_nullable,
                    column_default,
                    is_identity
                FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND table_name = 'jgp_prd_energy'
            """)

            columns = {row[0]: row[1:] for row in cur.fetchall()}

            required = {"pid", "ts", "production", "steam", "energy", "updated_on"}

            missing = required - set(columns)

            if missing:
                raise RuntimeError(f"Missing Gold columns: {missing}")

            # Check generation/default for required
            # columns not supplied by the procedure.
            for column in ["pid", "updated_on"]:

                nullable, default, identity = columns[column]

                if nullable == "NO" and not default and identity != "YES":

                    # A BEFORE INSERT trigger may supply
                    # these values, but must be verified.
                    cur.execute("""
                        SELECT EXISTS (
                            SELECT 1
                            FROM pg_trigger t
                            JOIN pg_class c
                              ON c.oid = t.tgrelid
                            JOIN pg_namespace n
                              ON n.oid = c.relnamespace
                            WHERE n.nspname = 'public'
                              AND c.relname = 'jgp_prd_energy'
                              AND NOT t.tgisinternal
                              AND (t.tgtype & 2) <> 0
                              AND (t.tgtype & 4) <> 0
                              AND t.tgenabled IN ('O','A')
                        )
                    """)

                    has_trigger = cur.fetchone()[0]

                    if not has_trigger:
                        raise RuntimeError(
                            f"Gold column {column} is "
                            "NOT NULL without default or "
                            "enabled BEFORE INSERT trigger"
                        )

            # Confirm procedures exist
            cur.execute("""
                SELECT proname
                FROM pg_proc p
                JOIN pg_namespace n
                  ON n.oid = p.pronamespace
                WHERE n.nspname = 'public'
                  AND p.prokind = 'p'
                  AND p.proname IN (
                      'delete_jgp_prd_energy',
                      'insert_jgp_prd_energy_jsonb'
                  )
            """)

            found = {row[0] for row in cur.fetchall()}

            required_procedures = {
                "delete_jgp_prd_energy",
                "insert_jgp_prd_energy_jsonb",
            }

            if found != required_procedures:
                raise RuntimeError("Required JGP Gold procedures missing")

        print("Gold target pre-flight passed")

    finally:

        conn.close()


# ======================================
# TRUNCATE TARGET - RJP FUNCTION
# ======================================


def truncate_target(conn=None):

    own_conn = conn is None

    if own_conn:
        conn = get_psycopg_conn(TARGET_DB)

    try:

        with conn.cursor() as cur:

            cur.execute("""
                TRUNCATE TABLE public.jgp_prd_energy
            """)

        if own_conn:
            conn.commit()

        print("Target truncated")

    except Exception:

        if own_conn:
            conn.rollback()

        raise

    finally:

        if own_conn:
            conn.close()


# ======================================
# DELETE TARGET - RJP PROCEDURE
# ======================================


def delete_target(start_date, conn=None):

    own_conn = conn is None

    if own_conn:
        conn = get_psycopg_conn(TARGET_DB)

    try:

        with conn.cursor() as cur:

            cur.execute(
                """
                CALL public.delete_jgp_prd_energy(%s)
                """,
                (start_date,),
            )

        if own_conn:
            conn.commit()

        print("Deleted Gold from:", start_date)

    except Exception:

        if own_conn:
            conn.rollback()

        raise

    finally:

        if own_conn:
            conn.close()


# ======================================
# INSERT CHUNKS - RJP JSONB PROCEDURE
# ======================================


def insert_chunks(df, conn=None):

    own_conn = conn is None

    if own_conn:
        conn = get_psycopg_conn(TARGET_DB)

    rows = df.to_dict(orient="records")

    total = len(rows)

    try:

        with conn.cursor() as cur:

            for i in range(0, total, INSERT_CHUNK_SIZE):

                payload = json.dumps(
                    rows[i : i + INSERT_CHUNK_SIZE], default=str, allow_nan=False
                )

                cur.execute(
                    """
                    CALL public.insert_jgp_prd_energy_jsonb(
                        %s::jsonb
                    )
                    """,
                    (payload,),
                )

                print("Inserted:", min(i + INSERT_CHUNK_SIZE, total), "/", total)

        if own_conn:
            conn.commit()

    except Exception:

        if own_conn:
            conn.rollback()

        raise

    finally:

        if own_conn:
            conn.close()


# ======================================
# PREPARE FIVE-HOUR CHUNKS
# ======================================


def build_chunks(start_dt, end_dt):

    current = start_dt

    while current < end_dt:

        chunk_end = min(current + timedelta(hours=CHUNK_HOURS), end_dt)

        yield current, chunk_end

        current = chunk_end


def prepare_all_chunks(start_dt, end_dt):

    frames = []

    for current, chunk_end in build_chunks(start_dt, end_dt):

        start = current.strftime("%Y-%m-%d %H:%M:%S")

        end = chunk_end.strftime("%Y-%m-%d %H:%M:%S")

        print()
        print("Processing:", start, "to", end)

        df = prepare_data(start, end)

        # Always validate before Gold modification
        validate_pre_insert(df, start, end)

        if not df.empty:
            frames.append(df)

    if not frames:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "production": pd.Series(dtype="float64"),
                "steam": pd.Series(dtype="float64"),
                "energy": pd.Series(dtype="float64"),
            }
        )

    result = pd.concat(frames, ignore_index=True)

    result.sort_values("ts", inplace=True)

    # Check duplicates across five-hour chunks
    if result["ts"].duplicated().any():

        raise ValueError("Duplicate hours across chunks")

    return result


# ======================================
# FULL HISTORICAL LOAD
# ======================================


def main_full():

    job_start = time.perf_counter()

    print("===== JGP FULL LOAD START =====")

    start_dt = datetime.strptime(HISTORY_START, "%Y-%m-%d %H:%M:%S")

    end_dt = datetime.now().replace(minute=0, second=0, microsecond=0)

    check_gold_target()

    # Prepare first chunk before TRUNCATE.
    # Keep truncate + all inserts in one transaction.
    # Large historical loads can produce a long
    # transaction; run during a maintenance window.
    conn = get_psycopg_conn(TARGET_DB)

    try:

        first_chunk = True
        total_rows = 0

        for current, chunk_end in build_chunks(start_dt, end_dt):

            start = current.strftime("%Y-%m-%d %H:%M:%S")

            end = chunk_end.strftime("%Y-%m-%d %H:%M:%S")

            print()
            print("Processing:", start, "to", end)

            df = prepare_data(start, end)

            validate_pre_insert(df, start, end)

            if first_chunk:

                truncate_target(conn)
                first_chunk = False

            if not df.empty:

                insert_chunks(df, conn)
                total_rows += len(df)

            del df
            gc.collect()

            print("Chunk prepared and inserted")

            time.sleep(1)

        conn.commit()

        print("Full load committed")
        print("Total rows:", total_rows)

    except Exception:

        conn.rollback()

        print("FULL LOAD FAILED - Gold changes rolled back")

        raise

    finally:

        conn.close()

    print("===== JGP FULL LOAD COMPLETED =====")

    print("Total time:", round(time.perf_counter() - job_start, 2), "sec")


# ======================================
# DAILY REFRESH
# ======================================


def main_daily():

    job_start = time.perf_counter()

    print("===== JGP DAILY REFRESH START =====")

    now = datetime.now()

    # Same RJP daily starting point
    start_dt = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(
        days=1
    )

    # Same RJP completed-hour endpoint
    end_dt = now.replace(minute=0, second=0, microsecond=0)

    start_date = start_dt.strftime("%Y-%m-%d %H:%M:%S")

    print("Window:", start_dt, "to", end_dt)

    check_gold_target()

    # Read and validate all Iron data first
    df = prepare_all_chunks(start_dt, end_dt)

    print("Total rows prepared:", len(df))

    # One transaction:
    # DELETE ONCE + INSERT
    conn = get_psycopg_conn(TARGET_DB)

    try:

        delete_target(start_date, conn)

        if not df.empty:

            insert_chunks(df, conn)

        conn.commit()

        print("Daily refresh committed successfully")

    except Exception:

        conn.rollback()

        print("Daily refresh failed; Gold rolled back")

        raise

    finally:

        conn.close()

    del df
    gc.collect()

    print("===== JGP DAILY REFRESH COMPLETED =====")

    print("Total time:", round(time.perf_counter() - job_start, 2), "sec")


# ======================================
# READ-ONLY IRON VALIDATION
# ======================================


def main_validate(start, end):

    print("===== JGP IRON VALIDATION START =====")

    start_dt = datetime.strptime(start, "%Y-%m-%d %H:%M:%S")

    end_dt = datetime.strptime(end, "%Y-%m-%d %H:%M:%S")

    if start_dt >= end_dt:
        raise ValueError("Start must be before end")

    # Chunk starts must align to hour boundaries
    if (
        start_dt.minute != 0
        or start_dt.second != 0
        or end_dt.minute != 0
        or end_dt.second != 0
    ):
        raise ValueError("Validation window must use full hours")

    df = prepare_all_chunks(start_dt, end_dt)

    print()
    print("===== VALIDATION SUMMARY =====")

    if df.empty:

        print("No data")

    else:

        print(df.to_string(index=False))

        print()
        print("Total Production:", round(df["production"].sum(), 3))

        print("Total Steam:", round(df["steam"].sum(), 3))

        print("Total Energy:", round(df["energy"].sum(), 3))

        print("Total Hours:", len(df))

    print("NO GOLD DATA MODIFIED")

    print("===== VALIDATION COMPLETED =====")


# ======================================
# MAIN
# ======================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(description="JGP Production Energy ETL")

    parser.add_argument(
        "--mode", choices=["validate", "daily", "full"], default="daily"
    )

    parser.add_argument("--start", default="2026-10-25 00:00:00")

    parser.add_argument("--end", default="2026-10-26 00:00:00")

    args = parser.parse_args()

    if args.mode == "validate":

        main_validate(args.start, args.end)

    elif args.mode == "full":

        main_full()

    else:

        main_daily()
