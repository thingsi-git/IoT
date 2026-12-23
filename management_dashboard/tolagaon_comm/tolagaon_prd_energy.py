import os
import gc
import json
import time
import argparse

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import psycopg2

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ============================================================
# 1. DATABASE CONFIGURATION
# ============================================================


IRON_DB = {
    "host": "127.0.0.1",
    "database": "ibg_tolagaon",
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


# ============================================================
# 2. SOURCE TABLES
# ============================================================

PRODUCTION_TABLE = "public.comm_batchqtytable1"
FLOAT_TABLE = "public.comm_floattable"


# ============================================================
# 3. TOLAGAON TAG MAPPINGS
# ============================================================

STEAM_TAGS = [76, 78]

ENERGY_TAGS = [0, 3, 6, 9, 12, 20, 24, 31, 42, 45, 48, 51, 57, 62, 63, 66, 69, 72]


# ============================================================
# 4. PIPELINE SETTINGS
# ============================================================

HISTORICAL_START = datetime(2026, 10, 1, 0, 0, 0)

CHUNK_HOURS = 23

INSERT_BATCH_SIZE = 5000

SLEEP_SECONDS = 1


# ============================================================
# 5. DATABASE CONNECTIONS
# ============================================================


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


def now_ist_naive():
    """Current Asia/Kolkata time as a naive timestamp for timestamp-without-time-zone columns."""
    return datetime.now(ZoneInfo("Asia/Kolkata")).replace(tzinfo=None)


# ============================================================
# 6. EMPTY DATAFRAME HELPER
# ============================================================


def empty_kpi_dataframe(column):

    return pd.DataFrame(
        {"ts": pd.Series(dtype="datetime64[ns]"), column: pd.Series(dtype="float64")}
    )


# ============================================================
# 7. PRODUCTION
#
# SOURCE:
# public.comm_batchqtytable1
#
# LOGIC:
# - Negative val uses targetval
# - Val above 10x positive target uses targetval
# - Otherwise use val
# - Exclude WATER
# - Convert KG to MT
# - Round per hour to one decimal
#
# ORIGINAL BUSINESS LOGIC PRESERVED
# ============================================================


def get_production(engine, start, end):

    query = text("""
        SELECT
            date_trunc(
                'hour',
                b.batchstarttime
            ) AS ts,

            ROUND(
                COALESCE(
                    SUM(
                        CASE
                            WHEN b.val::numeric < 0
                              OR (
                                  b.targetval::numeric > 0
                                  AND b.val::numeric >
                                      b.targetval::numeric * 10
                              )
                            THEN b.targetval::numeric
                            ELSE b.val::numeric
                        END
                    ),
                    0
                ) / 1000,
                1
            ) AS production

        FROM public.comm_batchqtytable1 b

        WHERE
            b.batchstarttime >= :start_ts

            AND b.batchstarttime < :end_ts

            AND COALESCE(
                UPPER(TRIM(b.matdesc)),
                ''
            ) <> 'WATER'

        GROUP BY
            date_trunc(
                'hour',
                b.batchstarttime
            )

        ORDER BY ts
    """)

    with engine.connect() as conn:

        df = pd.read_sql(query, conn, params={"start_ts": start, "end_ts": end})

    if df.empty:

        return empty_kpi_dataframe("production")

    df["ts"] = pd.to_datetime(df["ts"])

    df["production"] = pd.to_numeric(df["production"], errors="coerce")

    return df


# ============================================================
# 8. STEAM CONSUMPTION
#
# SOURCE:
# public.comm_floattable
#
# TAGS:
# 76, 78
#
# UPDATED LOGIC:
#
# 1. Read valid cumulative values.
# 2. Calculate current - previous.
# 3. First reading without previous = 0.
# 4. Negative difference = 0.
# 5. Positive difference = actual consumption.
# 6. Group by hour.
# 7. Divide by 1000.
#
# IMPORTANT FIX:
#
# OLD:
# if current < previous:
#     steam_diff = current
#
# NEW:
# if current < previous:
#     steam_diff = 0
#
# This prevents minor meter decreases from being
# interpreted as massive consumption.
# ============================================================


def get_steam_data(engine, start, end):

    query = text("""
        SELECT
            tagindex,
            ts,
            millitm,
            val::numeric AS value

        FROM public.comm_floattable

        WHERE
            tagindex = ANY(:steam_tags)

            AND val IS NOT NULL

            AND COALESCE(status, '') <> 'U'

            AND COALESCE(status, '') <> 'E'

            AND ts >= (
                CAST(:start_ts AS timestamp)
                - INTERVAL '1 hour'
            )

            AND ts < :end_ts

        ORDER BY
            tagindex,
            ts,
            millitm,
            val
    """)

    with engine.connect() as conn:

        df = pd.read_sql(
            query,
            conn,
            params={"steam_tags": STEAM_TAGS, "start_ts": start, "end_ts": end},
        )

    if df.empty:

        return empty_kpi_dataframe("steam")

    # --------------------------------------------------------
    # TIMESTAMP AND VALUE CLEANING
    # --------------------------------------------------------

    df["ts"] = pd.to_datetime(df["ts"])

    df["value"] = pd.to_numeric(df["value"], errors="coerce")

    df.dropna(subset=["ts", "value"], inplace=True)

    if df.empty:

        return empty_kpi_dataframe("steam")

    # Preserve input order when sorting equal timestamps.
    df = df.sort_values(["tagindex", "ts", "millitm", "value"], kind="mergesort").copy()

    # --------------------------------------------------------
    # PREVIOUS CUMULATIVE METER VALUE
    # --------------------------------------------------------

    df["prev_value"] = df.groupby("tagindex")["value"].shift(1)

    # --------------------------------------------------------
    # CALCULATE RAW DIFFERENCE
    # --------------------------------------------------------

    df["raw_diff"] = df["value"] - df["prev_value"]

    # --------------------------------------------------------
    # DIAGNOSTIC: NEGATIVE METER DIFFERENCES
    # --------------------------------------------------------

    negative_mask = df["prev_value"].notna() & (df["raw_diff"] < 0)

    negative_count = int(negative_mask.sum())

    if negative_count > 0:

        print(
            "[STEAM WARNING] Negative meter " "differences detected:",
            negative_count,
            flush=True,
        )

        negative_rows = df.loc[
            negative_mask, ["tagindex", "ts", "prev_value", "value", "raw_diff"]
        ]

        print(negative_rows.head(10).to_string(index=False), flush=True)

    # --------------------------------------------------------
    # FIXED STEAM DIFFERENCE
    #
    # First reading = 0
    # Negative reading difference = 0
    # Positive difference = actual difference
    # --------------------------------------------------------

    df["steam_diff"] = df["raw_diff"].fillna(0).clip(lower=0)

    # --------------------------------------------------------
    # SANITY CHECK
    # --------------------------------------------------------

    if (df["steam_diff"] < 0).any():

        raise ValueError("Negative steam consumption detected " "after correction.")

    # --------------------------------------------------------
    # GROUP BY HOUR
    # --------------------------------------------------------

    df["ts"] = df["ts"].dt.floor("h")

    # Remove one-hour lookback data.
    df = df[df["ts"] >= pd.Timestamp(start)].copy()

    if df.empty:

        return empty_kpi_dataframe("steam")

    result = df.groupby("ts")["steam_diff"].sum().reset_index()

    # Convert kg to tonnes.
    result["steam"] = result["steam_diff"] / 1000.0

    result.drop(columns=["steam_diff"], inplace=True)

    print("[STEAM INFO] Hours prepared:", len(result), flush=True)

    print(
        "[STEAM INFO] Total steam tonnes:", round(result["steam"].sum(), 3), flush=True
    )

    return result


# ============================================================
# 9. ELECTRICITY CONSUMPTION - CONTINUOUS COUNTER DELTAS
#
# SOURCE: public.comm_floattable
# TAGS: same 18 finalized Tolagaon Energy tags
#
# FINALIZED GOLD/SP LOGIC:
# - Current readings: val > 0, reject status E/U
# - Historical seed: last valid reading before chunk start
# - Seed is NOT restricted to the current calendar day
# - Continuous LAG partitioned only by tagindex
# - Counter increase: current - previous
# - Counter decrease/reset: 0
# - Aggregate positive deltas hourly across all Energy tags
# - Timestamp ordering: ts, millitm
#
# This matches sp_refresh_gd_tolagaon_comm_electricity_hourly.
# ============================================================


def get_electricity_data(engine, start, end):

    query = text("""
        WITH tags AS (
            SELECT
                unnest(CAST(:energy_tags AS integer[])) AS tagindex
        ),

        seed AS (
            SELECT
                t.tagindex,
                q.ts,
                q.millitm,
                q.val,
                TRUE AS is_seed

            FROM tags t

            JOIN LATERAL (
                SELECT
                    f.ts,
                    f.millitm,
                    f.val::numeric AS val

                FROM public.comm_floattable f

                WHERE f.tagindex = t.tagindex

                  AND f.ts < CAST(:start_ts AS timestamp)

                  AND f.val IS NOT NULL
                  AND f.val > 0

                  AND f.status IS DISTINCT FROM 'E'
                  AND f.status IS DISTINCT FROM 'U'

                ORDER BY
                    f.ts DESC,
                    f.millitm DESC

                LIMIT 1
            ) q ON TRUE
        ),

        current_rows AS (
            SELECT
                f.tagindex::integer AS tagindex,
                f.ts,
                f.millitm,
                f.val::numeric AS val,
                FALSE AS is_seed

            FROM public.comm_floattable f

            WHERE f.tagindex = ANY(CAST(:energy_tags AS integer[]))

              AND f.ts >= CAST(:start_ts AS timestamp)
              AND f.ts < CAST(:end_ts AS timestamp)

              AND f.val IS NOT NULL
              AND f.val > 0

              AND f.status IS DISTINCT FROM 'E'
              AND f.status IS DISTINCT FROM 'U'
        ),

        stream AS (
            SELECT
                tagindex,
                ts,
                millitm,
                val,
                is_seed
            FROM seed

            UNION ALL

            SELECT
                tagindex,
                ts,
                millitm,
                val,
                is_seed
            FROM current_rows
        ),

        lagged AS (
            SELECT
                tagindex,
                ts,
                millitm,
                val,
                is_seed,

                LAG(val) OVER (
                    PARTITION BY tagindex
                    ORDER BY ts, millitm
                ) AS prev_val

            FROM stream
        ),

        deltas AS (
            SELECT
                DATE_TRUNC('hour', ts) AS hour_ts,

                CASE
                    WHEN prev_val IS NULL
                        THEN 0::numeric

                    WHEN val >= prev_val
                        THEN val - prev_val

                    ELSE 0::numeric
                END AS delta_kwh

            FROM lagged

            WHERE NOT is_seed
              AND ts >= CAST(:start_ts AS timestamp)
              AND ts < CAST(:end_ts AS timestamp)
        )

        SELECT
            hour_ts AS ts,
            SUM(delta_kwh) AS energy

        FROM deltas

        GROUP BY hour_ts

        ORDER BY hour_ts
    """)

    with engine.connect() as conn:

        df = pd.read_sql(
            query,
            conn,
            params={
                "energy_tags": ENERGY_TAGS,
                "start_ts": start,
                "end_ts": end,
            },
        )

    if df.empty:

        return empty_kpi_dataframe("energy")

    df["ts"] = pd.to_datetime(df["ts"])

    df["energy"] = pd.to_numeric(
        df["energy"],
        errors="coerce",
    )

    return df


# ============================================================
# 10. PREPARE AND MERGE
#
# PRODUCTION + STEAM + ELECTRICITY
# ============================================================


def prepare_data(start, end):

    total_start = time.perf_counter()

    engine = get_engine(IRON_DB)

    try:

        print(f"\n[INFO] Preparing data: " f"{start} to {end}", flush=True)

        # ----------------------------------------------------
        # PRODUCTION
        # ----------------------------------------------------

        t = time.perf_counter()

        production = get_production(engine, start, end)

        print(
            "[INFO] Production:",
            round(time.perf_counter() - t, 2),
            "sec | rows:",
            len(production),
            flush=True,
        )

        # ----------------------------------------------------
        # STEAM
        # ----------------------------------------------------

        t = time.perf_counter()

        steam = get_steam_data(engine, start, end)

        print(
            "[INFO] Steam:",
            round(time.perf_counter() - t, 2),
            "sec | rows:",
            len(steam),
            flush=True,
        )

        # ----------------------------------------------------
        # ELECTRICITY
        # ----------------------------------------------------

        t = time.perf_counter()

        energy = get_electricity_data(engine, start, end)

        print(
            "[INFO] Electricity:",
            round(time.perf_counter() - t, 2),
            "sec | rows:",
            len(energy),
            flush=True,
        )

    finally:

        engine.dispose()

    # --------------------------------------------------------
    # NORMALIZE TIMESTAMPS
    # --------------------------------------------------------

    production["ts"] = pd.to_datetime(production["ts"])

    steam["ts"] = pd.to_datetime(steam["ts"])

    energy["ts"] = pd.to_datetime(energy["ts"])

    # --------------------------------------------------------
    # OUTER MERGE
    # --------------------------------------------------------

    t = time.perf_counter()

    df = production.merge(steam, on="ts", how="outer")

    df = df.merge(energy, on="ts", how="outer")

    # Missing KPI values = zero.
    df.fillna(0, inplace=True)

    df.sort_values("ts", inplace=True)

    df.reset_index(drop=True, inplace=True)

    df = df[["ts", "production", "steam", "energy"]]

    print("[INFO] Merge:", round(time.perf_counter() - t, 2), "sec", flush=True)

    print(
        "[INFO] Total preparation:",
        round(time.perf_counter() - total_start, 2),
        "sec | rows:",
        len(df),
        flush=True,
    )

    return df


# ============================================================
# 11. ATOMIC TARGET REPLACEMENT
#
# IMPORTANT:
# - Prepare ALL 23-hour chunks before changing target data.
# - DELETE/TRUNCATE and all inserts use ONE transaction.
# - Existing insert JSONB procedure is retained.
# - NO intermediate commits; an error rolls back everything.
# - Source formulas and chunk boundaries are unchanged.
# ============================================================


def replace_target_atomically(chunks, start_date, end_date, full=False):
    started = time.perf_counter()
    conn = get_psycopg_conn(TARGET_DB)
    count = sum(len(df) for df in chunks)

    try:
        with conn.cursor() as cur:
            # Lock prevents overlapping executions of this updated ETL.
            # Does not coordinate with legacy ETL processes lacking this lock.
            cur.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s))",
                ("tolagaon_prd_energy_python_etl",),
            )

            if full:
                # Original full-load behavior, now transactional.
                cur.execute("TRUNCATE TABLE public.tolagaon_prd_energy")
                print("[INFO] Gold full replacement started (uncommitted)", flush=True)
            else:
                # Original daily behavior: delete from yesterday onward.
                # No separate commit before replacement.
                cur.execute(
                    "DELETE FROM public.tolagaon_prd_energy WHERE ts >= %s",
                    (start_date,),
                )
                print(
                    "[INFO] Gold daily replacement started (uncommitted); rows removed:",
                    cur.rowcount,
                    flush=True,
                )

            inserted = 0
            for df in chunks:
                if df.empty:
                    continue
                rows = df.to_dict(orient="records")
                for i in range(0, len(rows), INSERT_BATCH_SIZE):
                    payload = json.dumps(
                        rows[i : i + INSERT_BATCH_SIZE],
                        default=str,
                        allow_nan=False,
                    )
                    # Keep original insertion stored procedure, avoiding
                    # changes to its field conversions or upsert semantics.
                    cur.execute(
                        "CALL public.insert_tolagaon_prd_energy_jsonb(%s::jsonb)",
                        (payload,),
                    )
                    inserted += len(rows[i : i + INSERT_BATCH_SIZE])

            # Detect missing or extra target timestamps before commit.
            # Source chunks may legitimately have missing hours; compare
            # target to actual staged output rather than requiring 24 rows.
            if full:
                cur.execute(
                    "SELECT COUNT(*) FROM public.tolagaon_prd_energy "
                    "WHERE ts >= %s AND ts < %s",
                    (start_date, end_date),
                )
            else:
                cur.execute(
                    "SELECT COUNT(*) FROM public.tolagaon_prd_energy "
                    "WHERE ts >= %s AND ts < %s",
                    (start_date, end_date),
                )
            target_count = cur.fetchone()[0]
            expected_keys = {
                ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts
                for df in chunks
                for ts in df["ts"]
            }
            if target_count != len(expected_keys):
                raise RuntimeError(
                    f"Gold row validation failed: expected "
                    f"{len(expected_keys)} distinct timestamps, "
                    f"found {target_count}. Entire refresh rolled back."
                )

        conn.commit()
        print(
            f"[INFO] Gold transaction COMMITTED: prepared={count}, "
            f"unique_hours={len(expected_keys)}, "
            f"duration={time.perf_counter()-started:.2f}s",
            flush=True,
        )
    except Exception:
        conn.rollback()
        print("[ERROR] Gold transaction ROLLED BACK; prior data preserved", flush=True)
        raise
    finally:
        conn.close()


# ============================================================
# 12. PREPARE 23-HOUR CHUNKS
#
# Holding hourly output in memory is small (~hundreds of rows
# for a month) and guarantees all source reads succeed first.
# ============================================================


def prepare_chunks(start_date, end_date):
    chunks = []
    current = start_date
    total = 0

    while current < end_date:
        chunk_end = min(current + timedelta(hours=CHUNK_HOURS), end_date)
        print("[INFO] Preparing:", current, "to", chunk_end, flush=True)
        df = prepare_data(current, chunk_end)
        chunks.append(df)
        total += len(df)
        current = chunk_end
        if SLEEP_SECONDS:
            time.sleep(SLEEP_SECONDS)

    print("[INFO] All chunks prepared:", len(chunks), "rows:", total, flush=True)
    return chunks


# ============================================================
# 13. FULL HISTORICAL LOAD
# - 2026-10-01 through latest completed hour
# - The entire load replaces Gold atomically
# ============================================================


def main_full():
    job_start = time.perf_counter()
    print("\nTOLAGAON FULL HISTORICAL LOAD START", flush=True)
    start_date = HISTORICAL_START
    end_date = now_ist_naive().replace(minute=0, second=0, microsecond=0)
    print("[INFO] Range:", start_date, "to", end_date, flush=True)
    chunks = prepare_chunks(start_date, end_date)
    replace_target_atomically(chunks, start_date, end_date, full=True)
    print(
        "[INFO] Full load complete in",
        round(time.perf_counter() - job_start, 2),
        "sec",
        flush=True,
    )


# ============================================================
# 14. DAILY REFRESH
# - Yesterday midnight through latest completed hour
# - Same finalized 23-hour chunk KPI calculations
# - Whole daily period is replaced atomically
# ============================================================


def main_daily():
    job_start = time.perf_counter()
    print("\nTOLAGAON DAILY REFRESH START", flush=True)
    now = now_ist_naive()
    start_dt = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(
        days=1
    )
    end_dt = now.replace(minute=0, second=0, microsecond=0)
    print("[INFO] Range:", start_dt, "to", end_dt, flush=True)
    chunks = prepare_chunks(start_dt, end_dt)
    replace_target_atomically(chunks, start_dt, end_dt, full=False)
    print(
        "[INFO] Daily refresh complete in",
        round(time.perf_counter() - job_start, 2),
        "sec",
        flush=True,
    )


# ============================================================
# 15. MAIN EXECUTION
# ============================================================

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Tolagaon Production, Steam & Energy ETL (atomic refresh)"
    )
    parser.add_argument(
        "--mode",
        choices=["full", "daily"],
        default="daily",
        help="full = historical load, daily = refresh",
    )
    args = parser.parse_args()
    if args.mode == "full":
        main_full()
    else:
        main_daily()
