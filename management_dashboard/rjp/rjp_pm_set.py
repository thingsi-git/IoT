import argparse
import json
import time
from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import psycopg2

# +=========================================================
# DAILY GRAIN NOTE:
# val is exactly the dashboard calculation for each individual day,
# not a range-additive measure. To match arbitrary multi-day dashboard
# selections, persist forward totals plus the last boundary delta and
# subtract only the last non-null boundary per mill over the range.
# Existing target schema and write procedures are deliberately unchanged.
# PIPELINE CONFIGURATION
# ==========================================================

RUN_MODE = "daily"  # daily or full

FULL_START = datetime(2026, 1, 1)

OVERLAP_DAYS = 2

CHUNK_DAYS = 2  # Smaller transactions and sorts for a low-resource server

IST = ZoneInfo("Asia/Kolkata")


# ==========================================================
# DATABASE CONNECTIONS
# ==========================================================

IRON_DB = {
    "host": "127.0.0.1",
    "database": "ibg_rajpura",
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


# ==========================================================
# KAKASHI LAST TIMESTAMP
# ==========================================================

LAST_TIMESTAMP_SQL = """
SELECT MAX(ts)

FROM public.rjp_pelletmill_data

WHERE machine_name IN (
    'Pellet mill - 1',
    'Pellet mill - 2'
)
"""


# ==========================================================
# LATEST COMPLETED IRON HOUR
# ==========================================================

WATERMARK_SQL = """
WITH pm AS (

    SELECT
        CASE
            WHEN COUNT(latest_ts) = 2
            THEN MIN(latest_ts)
        END AS latest

    FROM (

        SELECT (

            SELECT f.ts

            FROM public.floattable f

            WHERE f.tagindex = t.tag
              AND f.ts <= %(now)s
              AND f.val > 0

            ORDER BY f.ts DESC, f.millitm DESC, f.pid DESC

            LIMIT 1

        ) AS latest_ts

        FROM (
            VALUES (17), (19)
        ) t(tag)

    ) q
),

runtime AS (

    SELECT
        ts AS latest

    FROM public.runfloattable

    WHERE tagindex BETWEEN 0 AND 20
      AND ts <= %(now)s

    ORDER BY ts DESC

    LIMIT 1
)

SELECT
    DATE_TRUNC(
        'hour',
        LEAST(
            pm.latest,
            runtime.latest,
            %(now)s
        )
    )

FROM pm

CROSS JOIN runtime

WHERE pm.latest IS NOT NULL
"""


# ==========================================================
# DIRECT IRON PRODUCTION AND RUNTIME CALCULATION
# ==========================================================

DATA_SQL = """
WITH machines(prod_tag, run_tag, machine_name) AS (
    VALUES (17, 9, 'Pellet mill - 1'),
           (19, 10, 'Pellet mill - 2')
),
-- SP-equivalent optimization at DAILY target grain:
-- Partition by local date; the last reading's LEAD is NULL.
-- Its delta is zero, exactly equivalent to subtracting the daily
-- closing boundary after hourly aggregation in the dashboard.
-- Thus no previous/next-day lookups or hourly arrays are needed.
readings AS (
    SELECT f.ts::date AS day, f.tagindex,
           f.val::numeric AS val,
           LEAD(f.val::numeric) OVER (
               PARTITION BY f.tagindex, f.ts::date
               ORDER BY f.ts, f.millitm, f.pid
           ) AS next_val
    FROM public.floattable f
    WHERE f.tagindex IN (17, 19)
      AND f.ts >= %(start)s
      AND f.ts < %(end)s
      AND f.val > 0
),
production AS (
    SELECT day, tagindex,
           SUM(CASE WHEN next_val >= val THEN next_val - val
                    ELSE 0::numeric END) AS qty
    FROM readings
    GROUP BY day, tagindex
),
runtime AS (
    SELECT r.ts::date AS day, r.tagindex, COUNT(*) * 60 AS seconds
    FROM public.runfloattable r
    WHERE r.tagindex IN (9, 10)
      AND r.ts >= %(start)s
      AND r.ts < %(end)s
      AND r.val::numeric > 0
    GROUP BY r.ts::date, r.tagindex
),
days AS (
    SELECT d::date AS day
    FROM generate_series(
        %(start)s::timestamp,
        %(end)s::timestamp - INTERVAL '1 microsecond',
        INTERVAL '1 day'
    ) d
)
SELECT d.day::timestamp AS ts, m.machine_name,
       COALESCE(p.qty, 0::numeric) AS val,
       COALESCE(r.seconds, 0)::numeric / 3600::numeric AS run_hour
FROM days d
CROSS JOIN machines m
LEFT JOIN production p ON p.day = d.day AND p.tagindex = m.prod_tag
LEFT JOIN runtime r ON r.day = d.day AND r.tagindex = m.run_tag
ORDER BY d.day, m.machine_name
"""

# Independent Iron check: previous reading INSIDE the same date only.
# Equivalent to summing forward deltas and removing the day's last delta.
IRON_CHECK_SQL = """
WITH machines(prod_tag, run_tag, machine_name) AS (
    VALUES (17, 9, 'Pellet mill - 1'),
           (19, 10, 'Pellet mill - 2')
),
readings AS (
    SELECT ts::date AS day, tagindex, val::numeric AS val,
           LAG(val::numeric) OVER (
               PARTITION BY ts::date, tagindex ORDER BY ts, millitm, pid
           ) AS prev
    FROM public.floattable
    WHERE tagindex IN (17, 19)
      AND ts >= %(start)s AND ts < %(end)s AND val > 0
),
production AS (
    SELECT day, tagindex,
           SUM(CASE WHEN val >= prev THEN val - prev
                    ELSE 0::numeric END) AS qty
    FROM readings GROUP BY day, tagindex
),
runtime AS (
    SELECT ts::date AS day, tagindex,
           COUNT(*) FILTER (WHERE val::numeric > 0) AS reading_count
    FROM public.runfloattable
    WHERE tagindex IN (9, 10)
      AND ts >= %(start)s AND ts < %(end)s
    GROUP BY ts::date, tagindex
),
days AS (
    SELECT d::date AS day FROM generate_series(
        %(start)s::timestamp,
        %(end)s::timestamp - INTERVAL '1 microsecond',
        INTERVAL '1 day'
    ) d
)
SELECT d.day::timestamp, m.machine_name, COALESCE(p.qty, 0::numeric),
       (COALESCE(r.reading_count, 0) * 60)::numeric / 3600::numeric
FROM days d CROSS JOIN machines m
LEFT JOIN production p ON p.day = d.day AND p.tagindex = m.prod_tag
LEFT JOIN runtime r ON r.day = d.day AND r.tagindex = m.run_tag
ORDER BY d.day, m.machine_name
"""

# Optional live comparison with the dashboard Gold tables, read-only.
# Gold is NEVER used to populate Kakashi. A missing/stale Gold hour is
# treated as a validation failure rather than silently filled with zero.
GOLD_CHECK_SQL = """
WITH machines(pelletmill, run_tag, machine_name) AS (
    VALUES ('pelletmill-1', 9, 'Pellet mill - 1'),
           ('pelletmill-2', 10, 'Pellet mill - 2')
),
days AS (
    SELECT d::date AS day FROM generate_series(
        %(start)s::timestamp,
        %(end)s::timestamp - INTERVAL '1 microsecond',
        INTERVAL '1 day'
    ) d
),
prod AS (
    SELECT ts::date AS day, pelletmill,
           SUM(actual_qty) -
           COALESCE((ARRAY_AGG(closing_boundary_delta ORDER BY ts DESC)
               FILTER (WHERE closing_boundary_delta IS NOT NULL))[1], 0) AS qty,
           COUNT(*) AS hour_count, COUNT(DISTINCT ts) AS distinct_hours
    FROM public.gd_rjp_pm_trend_hourly
    WHERE ts >= %(start)s AND ts < %(end)s
      AND pelletmill IN ('pelletmill-1', 'pelletmill-2')
    GROUP BY ts::date, pelletmill
),
runtime AS (
    SELECT ts::date AS day, tagindex, SUM(run_seconds) AS seconds,
           COUNT(*) AS hour_count, COUNT(DISTINCT ts) AS distinct_hours
    FROM public.gd_rjp_runhour_hourly
    WHERE ts >= %(start)s AND ts < %(end)s AND tagindex IN (9, 10)
    GROUP BY ts::date, tagindex
)
SELECT d.day::timestamp, m.machine_name, p.qty,
       r.seconds::numeric / 3600::numeric,
       p.hour_count, p.distinct_hours, r.hour_count, r.distinct_hours
FROM days d CROSS JOIN machines m
LEFT JOIN prod p ON p.day = d.day AND p.pelletmill = m.pelletmill
LEFT JOIN runtime r ON r.day = d.day AND r.tagindex = m.run_tag
ORDER BY d.day, m.machine_name
"""

# ==========================================================
# DATABASE CONNECTION
# ==========================================================


def connect_db(config):

    return psycopg2.connect(
        **config,
        connect_timeout=10,
        application_name="rjp_pm_set",
        options="-c timezone=Asia/Kolkata -c max_parallel_workers_per_gather=0",
    )


# ==========================================================
# JSON PAYLOAD WITHOUT NUMERIC PRECISION LOSS
# ==========================================================


def payload(rows):

    return (
        "["
        + ",".join(
            '{"ts":'
            + json.dumps(ts.isoformat(sep=" "))
            + ',"machine_name":'
            + json.dumps(name)
            + ',"val":'
            + format(qty, "f")
            + ',"run_hour":'
            + format(hours, "f")
            + "}"
            for ts, name, qty, hours in rows
        )
        + "]"
    )


# ==========================================================
# GET REFRESH START TIMESTAMP
# ==========================================================


def get_refresh_start(target):

    if RUN_MODE == "full":

        print(f"Full refresh start: {FULL_START}", flush=True)

        return FULL_START

    # ------------------------------------------------------
    # DAILY MODE: GET LAST KAKASHI TIMESTAMP
    # ------------------------------------------------------

    with target.cursor() as cur:

        cur.execute(LAST_TIMESTAMP_SQL)

        last_ts = cur.fetchone()[0]

    target.commit()

    # ------------------------------------------------------
    # EMPTY KAKASHI TABLE
    # ------------------------------------------------------

    if last_ts is None:

        print("Kakashi table is empty.", flush=True)

        print(f"Starting from: {FULL_START}", flush=True)

        return FULL_START

    # ------------------------------------------------------
    # NORMALIZE TO MIDNIGHT
    # ------------------------------------------------------

    last_day = last_ts.replace(hour=0, minute=0, second=0, microsecond=0)

    # ------------------------------------------------------
    # SUBTRACT TWO DAYS FROM LAST KAKASHI TIMESTAMP
    # ------------------------------------------------------

    start = max(FULL_START, last_day - timedelta(days=OVERLAP_DAYS))

    print(f"Last Kakashi timestamp : {last_ts}", flush=True)

    print(f"Historical overlap     : {OVERLAP_DAYS} days", flush=True)

    print(f"Daily refresh start    : {start}", flush=True)

    return start


# ==========================================================
# GET REFRESH END TIMESTAMP
# ==========================================================


def get_refresh_end(iron, now):

    with iron.cursor() as cur:

        cur.execute(WATERMARK_SQL, {"now": now})

        result = cur.fetchone()

    iron.commit()

    if not result or result[0] is None:

        raise RuntimeError("Iron watermark unavailable. " "Kakashi data unchanged.")

    return result[0]


# ==========================================================
# READ AND CALCULATE IRON DATA
# ==========================================================


def assert_equal_rows(expected, actual, label, tolerance=Decimal("0")):
    expected_map = {
        (ts, name): (Decimal(str(qty)), Decimal(str(hours)))
        for ts, name, qty, hours in expected
    }
    if len(actual) != len(expected) or len(expected_map) != len(expected):
        raise RuntimeError(f"{label}: record count/duplicate mismatch")
    seen = set()
    for ts, name, qty, hours in actual:
        key = (ts, name)
        if key not in expected_map or key in seen or qty is None or hours is None:
            raise RuntimeError(f"{label}: invalid record {key}")
        seen.add(key)
        expected_qty, expected_hours = expected_map[key]
        if (
            abs(Decimal(str(qty)) - expected_qty) > tolerance
            or abs(Decimal(str(hours)) - expected_hours) > tolerance
        ):
            raise RuntimeError(
                f"{label}: {key}: expected {expected_map[key]}, " f"got {(qty, hours)}"
            )


def get_iron_data(iron, start, end, now, check_gold=False, check_iron=False):
    params = {"start": start, "end": end, "now": now}
    with iron.cursor() as cur:
        cur.execute(DATA_SQL, params)
        rows = cur.fetchall()
        if check_iron:
            cur.execute(IRON_CHECK_SQL, params)
            independently_calculated = cur.fetchall()
            assert_equal_rows(rows, independently_calculated, "Iron reconciliation")
        if check_gold:
            cur.execute(GOLD_CHECK_SQL, params)
            gold_rows = cur.fetchall()
            normalized = []
            for (
                ts,
                name,
                qty,
                hours,
                p_count,
                p_distinct,
                r_count,
                r_distinct,
            ) in gold_rows:
                expected_hours = int(
                    (min(end, ts + timedelta(days=1)) - ts).total_seconds() // 3600
                )
                if any(
                    n != expected_hours
                    for n in (p_count, p_distinct, r_count, r_distinct)
                ):
                    raise RuntimeError(
                        f"Gold coverage incomplete: {ts}, {name}; "
                        f"expected {expected_hours} hours"
                    )
                normalized.append((ts, name, qty, hours))
            assert_equal_rows(
                rows,
                normalized,
                "Overall Dashboard Gold reconciliation",
                tolerance=Decimal("0.000000001"),
            )
    iron.commit()
    return rows


# ==========================================================
# VALIDATE DAILY RECORDS
# ==========================================================


def validate_rows(rows, start, end):

    total_days = ((end - timedelta(microseconds=1)).date() - start.date()).days + 1

    expected_rows = total_days * 2

    if len(rows) != expected_rows:

        raise RuntimeError(
            f"Invalid record count. "
            f"Expected={expected_rows}, "
            f"Received={len(rows)}"
        )

    expected_keys = {
        (start + timedelta(days=day), machine)
        for day in range(total_days)
        for machine in ("Pellet mill - 1", "Pellet mill - 2")
    }

    actual_keys = set()

    for ts, machine, qty, hours in rows:

        key = (ts, machine)

        if key in actual_keys:

            raise RuntimeError(f"Duplicate record: {key}")

        actual_keys.add(key)

        if qty is None or hours is None:

            raise RuntimeError(f"NULL calculation: {key}")

        if qty < 0 or hours < 0:

            raise RuntimeError(f"Negative calculation: {key}")

    if actual_keys != expected_keys:

        raise RuntimeError("Missing or unexpected daily machine records.")


# ==========================================================
# ATOMIC KAKASHI DELETE AND INSERT
# ==========================================================


def write_kakashi(target, start, end, rows):

    json_data = payload(rows)

    with target:

        with target.cursor() as cur:

            # ----------------------------------------------
            # DELETE EXISTING DATA
            # ----------------------------------------------

            cur.execute(
                """
                CALL public.delete_rjp_pelletmill_data(
                    %s,
                    %s
                )
                """,
                (start, end),
            )

            # ----------------------------------------------
            # INSERT RECALCULATED IRON DATA
            # ----------------------------------------------

            cur.execute(
                """
                CALL public.insert_rjp_pelletmill_data_jsonb(
                    %s::jsonb
                )
                """,
                (json_data,),
            )

            # ----------------------------------------------
            # VERIFY INSERTED COUNT AND VALUES IN ONE QUERY
            # ----------------------------------------------
            cur.execute(
                """
                SELECT ts, machine_name, val, run_hour
                FROM public.rjp_pelletmill_data
                WHERE ts >= %s AND ts < %s
                """,
                (start, end),
            )
            inserted_rows = cur.fetchall()
            inserted_count = len(inserted_rows)
            assert_equal_rows(
                rows,
                inserted_rows,
                "Kakashi write reconciliation",
                tolerance=Decimal("0.000000001"),
            )

    return inserted_count


# ==========================================================
# MAIN PIPELINE
# ==========================================================


def main():
    parser = argparse.ArgumentParser(description="RJP PM daily Iron pipeline")
    parser.add_argument(
        "--check-gold",
        action="store_true",
        help="also reconcile against refreshed dashboard Gold before writing",
    )
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="run calculations and checks without changing Kakashi data",
    )
    parser.add_argument(
        "--check-iron",
        action="store_true",
        help="run the independent Iron calculation (extra scans)",
    )
    args = parser.parse_args()
    check_iron = args.check_iron or args.validate_only

    if RUN_MODE not in ("daily", "full"):

        raise ValueError("RUN_MODE must be daily or full")

    started = time.perf_counter()

    now = datetime.now(IST).replace(tzinfo=None)

    print("=" * 70)

    print("RAJPURA PELLET MILL PIPELINE")

    print(f"Run Mode    : {RUN_MODE.upper()}")

    print(f"Current IST : {now}")

    print("=" * 70, flush=True)

    with closing(connect_db(IRON_DB)) as iron, closing(connect_db(TARGET_DB)) as target:

        # --------------------------------------------------
        # IRON CONNECTION IS READ ONLY
        # --------------------------------------------------

        iron.set_session(
            readonly=True, autocommit=False, isolation_level="REPEATABLE READ"
        )

        # --------------------------------------------------
        # PREVENT CONCURRENT EXECUTION
        # --------------------------------------------------

        with target.cursor() as cur:

            cur.execute("""
                SELECT pg_try_advisory_lock(
                    hashtext('rjp_pm_set')
                )
                """)

            locked = cur.fetchone()[0]

        target.commit()

        if not locked:

            print(
                "Another RJP PM pipeline is running. " "Execution skipped.", flush=True
            )

            return

        try:

            # ----------------------------------------------
            # DETERMINE REFRESH WINDOW
            # ----------------------------------------------

            start = get_refresh_start(target)

            end = get_refresh_end(iron, now)

            if end <= start:

                print(
                    "No completed Iron hours available. " "Kakashi data unchanged.",
                    flush=True,
                )

                return

            print("-" * 70)

            print(f"Refresh Start : {start}")

            print(f"Refresh End   : {end}")

            print(f"Chunk Size    : {CHUNK_DAYS} days")

            print("-" * 70, flush=True)

            total_rows = 0

            total_chunks = 0

            # ----------------------------------------------
            # PROCESS CONFIGURED DAY CHUNKS
            # ----------------------------------------------

            while start < end:

                chunk_end = min(start + timedelta(days=CHUNK_DAYS), end)

                chunk_started = time.perf_counter()

                # ------------------------------------------
                # READ DIRECTLY FROM IRON
                # ------------------------------------------

                read_started = time.perf_counter()

                rows = get_iron_data(
                    iron, start, chunk_end, now, args.check_gold, check_iron
                )

                read_elapsed = time.perf_counter() - read_started

                # ------------------------------------------
                # VALIDATE BEFORE DELETING KAKASHI DATA
                # ------------------------------------------

                validate_rows(rows, start, chunk_end)

                # ------------------------------------------
                # ATOMIC TARGET REFRESH
                # ------------------------------------------

                write_started = time.perf_counter()

                if args.validate_only:
                    inserted = len(rows)
                else:
                    inserted = write_kakashi(target, start, chunk_end, rows)

                write_elapsed = time.perf_counter() - write_started

                total_rows += inserted

                total_chunks += 1

                chunk_elapsed = time.perf_counter() - chunk_started

                print(
                    f"Chunk {total_chunks:03d} | "
                    f"{start} -> {chunk_end} | "
                    f"Rows={inserted} | "
                    f"Iron={read_elapsed:.3f}s | "
                    f"Kakashi={write_elapsed:.3f}s | "
                    f"Total={chunk_elapsed:.3f}s",
                    flush=True,
                )

                start = chunk_end

            # ----------------------------------------------
            # EXECUTION SUMMARY
            # ----------------------------------------------

            print("=" * 70)

            print(
                "VALIDATION COMPLETED (NO WRITES)"
                if args.validate_only
                else "PIPELINE COMPLETED SUCCESSFULLY"
            )

            print(f"Run Mode     : {RUN_MODE.upper()}")

            print(f"Total Chunks : {total_chunks}")

            print(f"Total Rows   : {total_rows}")
            print("Daily record validation: PASS")
            print(
                "Target verification: "
                + ("NOT WRITTEN" if args.validate_only else "PASS")
            )
            print("Iron reconciliation: " + ("PASS" if check_iron else "NOT REQUESTED"))
            print(
                "Gold reconciliation: "
                + ("PASS" if args.check_gold else "NOT REQUESTED")
            )

            print(f"Total Time   : " f"{time.perf_counter() - started:.3f}s")

            print("=" * 70, flush=True)

        except Exception as exc:

            iron.rollback()

            target.rollback()

            print("=" * 70)

            print(f"PIPELINE FAILED: {exc}")

            print(
                "Uncommitted changes rolled back. "
                "Previously committed chunks retained."
            )

            print("=" * 70, flush=True)

            raise

        finally:

            # ----------------------------------------------
            # RELEASE PIPELINE LOCK
            # ----------------------------------------------

            target.rollback()

            with target.cursor() as cur:

                cur.execute("""
                    SELECT pg_advisory_unlock(
                        hashtext('rjp_pm_set')
                    )
                    """)

            target.commit()


# ==========================================================
# EXECUTION
# ==========================================================

if __name__ == "__main__":

    main()
