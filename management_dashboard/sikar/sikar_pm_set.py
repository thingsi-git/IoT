import argparse
import os
import json
import time
from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal, getcontext
from zoneinfo import ZoneInfo

import psycopg2

# +=========================================================
# DAILY GRAIN: val is the signed last-minus-first production within each day.
# SIKAR SP accepts negative deltas (including resets); do not clamp or divide by 1000.
# PM standards: PM1=30 MT/h and PM2=30 MT/h; management dashboard applies standards.
# forward_production includes the final forward delta.
# closing_boundary_delta is NULL only when no valid reading exists.
# Period dashboards sum forward totals and subtract the last non-NULL
# boundary separately for each PM. Target migration must be applied first.
# PIPELINE CONFIGURATION
# ==========================================================

RUN_MODE = "daily"  # daily or full

FULL_START = datetime(2026, 1, 1)

OVERLAP_DAYS = 2

CHUNK_DAYS = 2  # Smaller transactions and sorts for a low-resource server

IST = ZoneInfo("Asia/Kolkata")
getcontext().prec = 1000


# ==========================================================
# DATABASE CONNECTIONS
# ==========================================================

IRON_DB = {
    "host": "127.0.0.1",
    "database": "ibg_sikar",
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

FROM public.sikar_pelletmill_data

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

            FROM public.totalizer_floattable f

            WHERE f.tagindex = t.tag
              AND f.ts <= %(now)s
              AND f.val > 0

            ORDER BY f.ts DESC

            LIMIT 1

        ) AS latest_ts

        FROM (
            VALUES (3), (4)
        ) t(tag)

    ) q
),

runtime AS (

    SELECT
        ts AS latest

    FROM public.runfloattable

    WHERE tagindex IN (6,8,7,28,4,5,9,10,29,30,31,32,33,34,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27)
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
    VALUES (3, 9, 'Pellet mill - 1'),
           (4, 10, 'Pellet mill - 2')
),
current_readings AS (
    SELECT f.tagindex, f.ts, f.val::numeric AS val
    FROM public.totalizer_floattable f
    WHERE f.tagindex IN (3, 4)
      AND f.ts >= %(start)s AND f.ts < %(end)s
      AND f.val > 0
),
next_readings AS (
    SELECT m.prod_tag AS tagindex, f.ts,
           f.val::numeric AS val
    FROM machines m
    CROSS JOIN LATERAL (
        SELECT r.ts, r.val
        FROM public.totalizer_floattable r
        WHERE r.tagindex = m.prod_tag AND r.ts >= %(end)s
          AND r.ts <= %(now)s AND r.val > 0
        ORDER BY r.ts
        FETCH FIRST 1 ROW WITH TIES
    ) f
),
raw AS (
    SELECT * FROM current_readings
    UNION ALL
    SELECT * FROM next_readings
),
sequenced AS MATERIALIZED (
    SELECT tagindex, ts,
           LEAD(ts) OVER w AS next_ts,
           val, LEAD(val) OVER w AS next_val
    FROM raw
    WINDOW w AS (PARTITION BY tagindex ORDER BY ts)
),
duplicate_check AS (
    SELECT COUNT(*) FILTER (WHERE next_ts = ts) AS tied_readings
    FROM sequenced
),
deltas AS (
    SELECT ts::date AS day, tagindex,
           COALESCE(next_val - val, 0::numeric) AS delta,
           (next_ts IS NULL OR next_ts >= %(end)s
               OR next_ts::date <> ts::date) AS is_boundary
    FROM sequenced
    WHERE ts >= %(start)s AND ts < %(end)s
),
production AS (
    SELECT day, tagindex, SUM(delta) AS forward_production,
           MAX(delta) FILTER (WHERE is_boundary) AS closing_boundary_delta
    FROM deltas
    GROUP BY day, tagindex
),
runtime AS (
    SELECT r.ts::date AS day, r.tagindex, COUNT(*) * 60 AS seconds
    FROM public.runfloattable r
    WHERE r.tagindex IN (9, 10)
      AND r.ts >= %(start)s AND r.ts < %(end)s
      AND r.val::numeric > 0
    GROUP BY r.ts::date, r.tagindex
),
days AS (
    SELECT d::date AS day
    FROM generate_series(%(start)s::timestamp,
        %(end)s::timestamp - INTERVAL '1 microsecond', INTERVAL '1 day') d
)
SELECT d.day::timestamp AS ts, m.machine_name,
       COALESCE(p.forward_production, 0::numeric)
           - COALESCE(p.closing_boundary_delta, 0::numeric) AS val,
       COALESCE(r.seconds, 0)::numeric / 3600::numeric AS run_hour,
       COALESCE(p.forward_production, 0::numeric) AS forward_production,
       p.closing_boundary_delta, dc.tied_readings
FROM days d
CROSS JOIN machines m
CROSS JOIN duplicate_check dc
LEFT JOIN production p ON p.day = d.day AND p.tagindex = m.prod_tag
LEFT JOIN runtime r ON r.day = d.day AND r.tagindex = m.run_tag
ORDER BY d.day, m.machine_name
"""

# Independent Iron check: previous reading INSIDE the same date only.
# Equivalent to summing forward deltas and removing the day's last delta.
IRON_CHECK_SQL = """
WITH machines(prod_tag, run_tag, machine_name) AS (
    VALUES (3, 9, 'Pellet mill - 1'),
           (4, 10, 'Pellet mill - 2')
),
readings AS (
    SELECT ts::date AS day, tagindex, val::numeric AS val,
           LAG(val::numeric) OVER (
               PARTITION BY ts::date, tagindex ORDER BY ts
           ) AS prev
    FROM public.totalizer_floattable
    WHERE tagindex IN (3, 4)
      AND ts >= %(start)s AND ts < %(end)s AND val > 0
),
production AS (
    SELECT day, tagindex,
           SUM(COALESCE(val - prev, 0::numeric)) AS qty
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
WITH machines(palletmill, run_tag, machine_name) AS (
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
    SELECT ts::date AS day, palletmill,
           SUM(actual_qty) -
           COALESCE((ARRAY_AGG(closing_boundary_delta ORDER BY ts DESC)
               FILTER (WHERE closing_boundary_delta IS NOT NULL))[1], 0) AS qty,
           SUM(actual_qty) AS forward_production,
           (ARRAY_AGG(closing_boundary_delta ORDER BY ts DESC)
               FILTER (WHERE closing_boundary_delta IS NOT NULL))[1] AS boundary,
           COUNT(*) AS hour_count, COUNT(DISTINCT ts) AS distinct_hours
    FROM public.gd_sikar_pm_trend_hourly
    WHERE ts >= %(start)s AND ts < %(end)s
      AND palletmill IN ('pelletmill-1', 'pelletmill-2')
    GROUP BY ts::date, palletmill
),
runtime AS (
    SELECT ts::date AS day, tagindex, SUM(run_seconds) AS seconds,
           COUNT(*) AS hour_count, COUNT(DISTINCT ts) AS distinct_hours
    FROM public.gd_sikar_runhour_hourly
    WHERE ts >= %(start)s AND ts < %(end)s AND tagindex IN (9, 10)
    GROUP BY ts::date, tagindex
)
SELECT d.day::timestamp, m.machine_name, p.qty,
       r.seconds::numeric / 3600::numeric,
       p.forward_production, p.boundary,
       p.hour_count, p.distinct_hours, r.hour_count, r.distinct_hours
FROM days d CROSS JOIN machines m
LEFT JOIN prod p ON p.day = d.day AND p.palletmill = m.palletmill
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
        application_name="sikar_pm_set",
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
            + ',"forward_production":'
            + format(forward, "f")
            + ',"closing_boundary_delta":'
            + ("null" if boundary is None else format(boundary, "f"))
            + "}"
            for ts, name, qty, hours, forward, boundary in rows
        )
        + "]"
    )


# ==========================================================
# GET REFRESH START TIMESTAMP
# ==========================================================


def get_refresh_start(target, mode):

    if mode == "full":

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
    expected_map = {(row[0], row[1]): row[2:] for row in expected}
    if len(actual) != len(expected) or len(expected_map) != len(expected):
        raise RuntimeError(f"{label}: record count/duplicate mismatch")
    seen = set()
    for row in actual:
        key = tuple(row[:2])
        if key not in expected_map or key in seen:
            raise RuntimeError(f"{label}: invalid record {key}")
        seen.add(key)
        values = row[2:]
        want = expected_map[key]
        if len(want) != len(values):
            raise RuntimeError(f"{label}: column count mismatch")
        for x, y in zip(want, values):
            if x is None or y is None:
                if x is not None or y is not None:
                    raise RuntimeError(
                        f"{label}: NULL mismatch {key}: {want} != {values}"
                    )
            elif abs(Decimal(str(x)) - Decimal(str(y))) > tolerance:
                raise RuntimeError(f"{label}: value mismatch {key}: {want} != {values}")


def get_iron_data(iron, start, end, now, check_gold=False, check_iron=False):
    params = {"start": start, "end": end, "now": now}
    with iron.cursor() as cur:
        cur.execute(DATA_SQL, params)
        raw_rows = cur.fetchall()
        if any(row[-1] for row in raw_rows):
            raise RuntimeError(
                f"Ambiguous Sikar totalizer timestamps in {start} -> {end}. "
                "The Gold SP orders by ts only; duplicate valid timestamps "
                "must be resolved before claiming exact boundary equivalence."
            )
        rows = [row[:-1] for row in raw_rows]
        if check_iron:
            cur.execute(IRON_CHECK_SQL, params)
            independently_calculated = cur.fetchall()
            assert_equal_rows(
                [r[:4] for r in rows], independently_calculated, "Iron reconciliation"
            )
        if check_gold:
            cur.execute(GOLD_CHECK_SQL, params)
            gold_rows = cur.fetchall()
            normalized = []
            for (
                ts,
                name,
                qty,
                hours,
                forward,
                boundary,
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
                normalized.append((ts, name, qty, hours, forward, boundary))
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

    for ts, machine, qty, hours, forward, boundary in rows:

        key = (ts, machine)

        if key in actual_keys:

            raise RuntimeError(f"Duplicate record: {key}")

        actual_keys.add(key)

        if qty is None or hours is None:

            raise RuntimeError(f"NULL calculation: {key}")

        if any(
            x is not None and not x.is_finite() for x in (qty, hours, forward, boundary)
        ):
            raise RuntimeError(f"Non-finite calculation: {key}")
        if hours < 0 or forward is None:
            raise RuntimeError(f"Negative runtime or missing production: {key}")
        if qty != forward - (boundary if boundary is not None else Decimal("0")):
            raise RuntimeError(f"Boundary reconciliation failed: {key}")
        if boundary is None and forward != 0:
            raise RuntimeError(f"Missing closing boundary: {key}")

    if actual_keys != expected_keys:

        raise RuntimeError("Missing or unexpected daily machine records.")


# ==========================================================
# ATOMIC KAKASHI DELETE AND INSERT
# ==========================================================


TARGET_READ_SQL = """
SELECT ts, machine_name, val, run_hour, forward_production, closing_boundary_delta
FROM public.sikar_pelletmill_data
WHERE ts >= %s AND ts < %s
  AND machine_name IN ('Pellet mill - 1', 'Pellet mill - 2')
"""


def write_kakashi(target, start, end, rows):

    json_data = payload(rows)

    with target:

        with target.cursor() as cur:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM public.sikar_pelletmill_data
                    WHERE ts >= %s AND ts < %s
                      AND (machine_name IS NULL OR machine_name NOT IN
                           ('Pellet mill - 1', 'Pellet mill - 2'))
                )
            """,
                (start, end),
            )
            if cur.fetchone()[0]:
                raise RuntimeError("Unexpected Kakashi machine names; target unchanged")

            # ----------------------------------------------
            # DELETE EXISTING DATA
            # ----------------------------------------------

            cur.execute(
                """
                CALL public.delete_sikar_pelletmill_data(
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
                CALL public.insert_sikar_pelletmill_data_jsonb(
                    %s::jsonb
                )
                """,
                (json_data,),
            )

            # ----------------------------------------------
            # VERIFY INSERTED COUNT AND VALUES IN ONE QUERY
            # ----------------------------------------------
            cur.execute(
                TARGET_READ_SQL,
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


def parse_ist(value):
    try:
        result = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "Use YYYY-MM-DD or YYYY-MM-DD HH:MM:SS"
        ) from exc
    if (
        result.tzinfo is not None
        or result.minute
        or result.second
        or result.microsecond
    ):
        raise argparse.ArgumentTypeError("Use an IST timestamp aligned to a full hour")
    return result


def main():
    parser = argparse.ArgumentParser(description="SIKAR PM daily Iron pipeline")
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
    parser.add_argument("--mode", choices=("daily", "full"), default=RUN_MODE)
    parser.add_argument("--from-date", type=parse_ist, help="Start date, IST midnight")
    parser.add_argument(
        "--to-date", type=parse_ist, help="Exclusive end, full hour IST"
    )
    parser.add_argument("--chunk-days", type=int, default=CHUNK_DAYS)
    parser.add_argument(
        "--check-target",
        action="store_true",
        help="Compare existing Kakashi rows without writes",
    )
    args = parser.parse_args()
    if not 1 <= args.chunk_days <= 7:
        parser.error("--chunk-days must be between 1 and 7")
    if args.from_date and (args.from_date < FULL_START or args.from_date.hour):
        parser.error("--from-date must be midnight on or after 2026-01-01")
    if args.from_date and args.to_date and args.from_date >= args.to_date:
        parser.error("--from-date must precede --to-date")
    if args.check_target and args.validate_only:
        parser.error("Choose either --check-target or --validate-only")
    check_iron = args.check_iron or args.validate_only or args.check_target
    readonly = args.validate_only or args.check_target

    if args.mode not in ("daily", "full"):

        raise ValueError("RUN_MODE must be daily or full")

    started = time.perf_counter()

    now = datetime.now(IST).replace(tzinfo=None)

    print("=" * 70)

    print("SIKAR PELLET MILL PIPELINE")

    print(f"Run Mode    : {args.mode.upper()}")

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
                    hashtext('sikar_pm_set')
                )
                """)

            locked = cur.fetchone()[0]

        target.commit()

        if not locked:

            print(
                "Another SIKAR PM pipeline is running. " "Execution skipped.",
                flush=True,
            )

            return

        try:

            # ----------------------------------------------
            # DETERMINE REFRESH WINDOW
            # ----------------------------------------------

            if not args.validate_only:
                with target.cursor() as cur:
                    cur.execute(TARGET_READ_SQL + " LIMIT 0", (FULL_START, FULL_START))
                    if not readonly:
                        cur.execute("""
                            SELECT
                              to_regprocedure('public.delete_sikar_pelletmill_data(timestamp without time zone,timestamp without time zone)'),
                              to_regprocedure('public.insert_sikar_pelletmill_data_jsonb(jsonb)')
                        """)
                        if any(x is None for x in cur.fetchone()):
                            raise RuntimeError(
                                "Required Kakashi procedures missing; apply/check SQL setup first"
                            )
                target.commit()
            start = args.from_date or get_refresh_start(target, args.mode)

            end = get_refresh_end(iron, now)
            if args.to_date is not None:
                if args.to_date > end:
                    raise RuntimeError(
                        f"Requested end exceeds completed Iron watermark: {end}"
                    )
                end = args.to_date
                if (
                    not readonly
                    and end.hour
                    and end < now.replace(hour=0, minute=0, second=0, microsecond=0)
                ):
                    raise RuntimeError(
                        "Historical writes must end at midnight; use a full-day range"
                    )

            if end <= start:

                print(
                    "No completed Iron hours available. " "Kakashi data unchanged.",
                    flush=True,
                )

                return

            print("-" * 70)

            print(f"Refresh Start : {start}")

            print(f"Refresh End   : {end}")

            print(f"Chunk Size    : {args.chunk_days} days")

            print("-" * 70, flush=True)

            total_rows = 0

            total_chunks = 0

            # ----------------------------------------------
            # PROCESS CONFIGURED DAY CHUNKS
            # ----------------------------------------------

            while start < end:

                chunk_end = min(start + timedelta(days=args.chunk_days), end)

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

                if args.check_target:
                    with target.cursor() as cur:
                        cur.execute(TARGET_READ_SQL, (start, chunk_end))
                        actual = cur.fetchall()
                    assert_equal_rows(
                        rows,
                        actual,
                        "Existing Kakashi reconciliation",
                        tolerance=Decimal("0.000000001"),
                    )
                    target.commit()
                    inserted = len(rows)
                elif args.validate_only:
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
                if readonly
                else "PIPELINE COMPLETED SUCCESSFULLY"
            )

            print(f"Run Mode     : {args.mode.upper()}")

            print(f"Total Chunks : {total_chunks}")

            print(f"Total Rows   : {total_rows}")
            print("Daily record validation: PASS")
            print(
                "Target verification: "
                + ("NOT CHECKED" if args.validate_only else "PASS")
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
                        hashtext('sikar_pm_set')
                    )
                    """)

            target.commit()


# ==========================================================
# EXECUTION
# ==========================================================

if __name__ == "__main__":

    main()
