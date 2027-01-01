import argparse
import json
import time

from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import register_default_jsonb

# ============================================================
# DIRECT DATABASE CONNECTION
# SAME STRUCTURE AS RJP PIPELINE
# ============================================================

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


# ============================================================
# PIPELINE CONFIGURATION
# ============================================================

RUN_MODE = "daily"  # "daily" or "full"

FULL_START = datetime(2026, 1, 1)

OVERLAP_DAYS = 2

CHUNK_DAYS = 2

IST = ZoneInfo("Asia/Kolkata")

TOLERANCE = Decimal("0.000000001")

SHARED_LOCK = "sikar_bgm_prd_iron_refresh"

JOB_NAME = "sikar_bgm_set"

NKEYS = 2


# ============================================================
# SIKAR MACHINE CONFIGURATION
# ============================================================

MACHINES = (
    "BAGGING_MACHINE_1",
    "BAGGING_MACHINE_2",
    "BAGGING_MACHINE_3",
    "BAGGING_MACHINE_4",
    "BAGGING_MACHINE_5",
    "BAGGING_MACHINE_6",
)

RUNTIME_MACHINES = MACHINES


# ============================================================
# LAST KAKASHI TIMESTAMP
# ============================================================

LAST_TIMESTAMP_SQL = """

SELECT MAX(ts)

FROM public.sikar_bgm_data

"""


# ============================================================
# COMPLETED IRON WATERMARK
#
# Use continuous runtime readings.
# Require all six bagging runtime tags.
# Never process an incomplete hour.
# ============================================================

WATERMARK_SQL = """

SELECT

    CASE

        WHEN COUNT(latest) = 6

        THEN DATE_TRUNC(

            'hour',

            LEAST(

                MIN(latest),

                %(now)s

            )

        )

    END

FROM (

    SELECT (

        SELECT r.ts

        FROM public.runfloattable r

        WHERE r.tagindex = t.tag

          AND r.ts <= %(now)s

        ORDER BY r.ts DESC

        LIMIT 1

    ) AS latest

    FROM (

        VALUES

            (29),

            (30),

            (31),

            (32),

            (33),

            (34)

    ) t(tag)

) q

"""


# ============================================================
# COMPLETE IRON LAYER EXTRACTION
#
# EXACT BAGGING PRODUCTION AND RUNTIME CALCULATION
# FROM SIKAR GOLD PROCEDURES.
#
# NO GOLD TABLE DEPENDENCY.
# ============================================================

DATA_SQL = """

WITH machines(machine_key, run_tag) AS (

    VALUES

        ('BAGGING_MACHINE_1', 29),

        ('BAGGING_MACHINE_2', 30),

        ('BAGGING_MACHINE_3', 31),

        ('BAGGING_MACHINE_4', 32),

        ('BAGGING_MACHINE_5', 33),

        ('BAGGING_MACHINE_6', 34)

),

------------------------------------------------------------
-- 1. REQUIRED IRON PACKING READINGS
------------------------------------------------------------

current_rows AS MATERIALIZED (

    SELECT

        UPPER(TRIM(p.machinename))
            AS machine_key,

        p.ts,

        p.pid,

        p.bagno,

        p.cumulativeweight::numeric
            AS weight,

        p.targetweight::numeric
            AS target

    FROM public.packingtable p

    WHERE p.ts >= %(start)s

      AND p.ts < %(end)s

      AND UPPER(TRIM(p.machinename)) IN (

          'BAGGING_MACHINE_1',

          'BAGGING_MACHINE_2',

          'BAGGING_MACHINE_3',

          'BAGGING_MACHINE_4',

          'BAGGING_MACHINE_5',

          'BAGGING_MACHINE_6'

      )

),

------------------------------------------------------------
-- 2. DAILY TARGET WEIGHT
--
-- SAME EXISTING PIPELINE TARGET LOGIC.
-- KG TO MT.
------------------------------------------------------------

target AS (

    SELECT

        ts::date AS day,

        machine_key,

        COALESCE(

            SUM(target),

            0

        ) / 1000.0 AS target_mt

    FROM current_rows

    GROUP BY

        ts::date,

        machine_key

),

------------------------------------------------------------
-- 3. VALID CUMULATIVE COUNTER READINGS
------------------------------------------------------------

valid AS (

    SELECT

        machine_key,

        ts,

        pid,

        bagno,

        weight

    FROM current_rows

    WHERE weight IS NOT NULL

      AND weight >= 0

),

------------------------------------------------------------
-- 4. IDENTIFY ACTIVE MACHINES
------------------------------------------------------------

active AS (

    SELECT DISTINCT

        machine_key

    FROM valid

),

------------------------------------------------------------
-- 5. PREVIOUS VALID COUNTER READING
--
-- Preserves midnight production.
-- Preserves production across chunk boundaries.
-- No arbitrary historical lookup limit.
------------------------------------------------------------

seed AS (

    SELECT

        a.machine_key,

        p.ts,

        p.pid,

        p.bagno,

        p.cumulativeweight::numeric AS weight

    FROM active a

    CROSS JOIN LATERAL (

        SELECT

            p.ts,

            p.pid,

            p.bagno,

            p.cumulativeweight

        FROM public.packingtable p

        WHERE UPPER(TRIM(p.machinename))
              = a.machine_key

          AND p.ts < %(start)s

          AND p.cumulativeweight IS NOT NULL

          AND p.cumulativeweight >= 0

          AND TRIM(p.machinename)
              ~* '^BAGGING_MACHINE_[1-6]$'

        ORDER BY

            p.ts DESC,

            p.pid DESC

        LIMIT 1

    ) p

),

------------------------------------------------------------
-- 6. COMBINE PREVIOUS AND CURRENT READINGS
------------------------------------------------------------

stream AS (

    SELECT *
    FROM seed

    UNION ALL

    SELECT *
    FROM valid

),

------------------------------------------------------------
-- 7. CONTINUOUS COUNTER SEQUENCE
------------------------------------------------------------

seq AS (

    SELECT

        *,

        LAG(weight) OVER w AS prev_weight,

        LAG(bagno) OVER w AS prev_bag

    FROM stream

    WINDOW w AS (

        PARTITION BY machine_key

        ORDER BY

            ts,

            pid

    )

),

------------------------------------------------------------
-- 8. EXACT SIKAR BAGGING PRODUCTION
--
-- Counter limit = 10,000,000
-- Rollover threshold = 9,900,000
--
-- Same calculation as SIKAR KPI SP.
------------------------------------------------------------

production AS (

    SELECT

        ts::date AS day,

        machine_key,

        SUM(

            CASE

                --------------------------------------------
                -- NO PREVIOUS VALID READING
                --------------------------------------------

                WHEN prev_weight IS NULL

                THEN 0::numeric

                --------------------------------------------
                -- NORMAL CUMULATIVE COUNTER MOVEMENT
                --------------------------------------------

                WHEN weight >= prev_weight

                THEN

                    weight - prev_weight

                --------------------------------------------
                -- CONFIRMED COUNTER ROLLOVER
                --------------------------------------------

                WHEN prev_weight >= 9900000

                  AND prev_weight <= 10000000

                  AND weight < 1000

                  AND bagno < prev_bag

                THEN

                    10000000

                    - prev_weight

                    + weight

                --------------------------------------------
                -- IGNORE OTHER NEGATIVE MOVEMENTS
                --------------------------------------------

                ELSE 0::numeric

            END

        ) / 1000.0 AS actual_mt

    FROM seq

    WHERE ts >= %(start)s

      AND ts < %(end)s

    GROUP BY

        ts::date,

        machine_key

),

------------------------------------------------------------
-- 9. EXACT SIKAR MACHINE RUNTIME
--
-- val > 0 = Running
-- Each positive reading = 60 seconds
------------------------------------------------------------

runtime AS (

    SELECT

        r.ts::date AS day,

        r.tagindex,

        COUNT(*)::numeric

        * 60 / 3600 AS run_hour

    FROM public.runfloattable r

    WHERE r.tagindex IN (

        29,

        30,

        31,

        32,

        33,

        34

    )

      AND r.ts >= %(start)s

      AND r.ts < %(end)s

      AND r.val::numeric > 0

    GROUP BY

        r.ts::date,

        r.tagindex

),

------------------------------------------------------------
-- 10. GENERATE ALL REQUIRED DATES
------------------------------------------------------------

days AS (

    SELECT

        d::date AS day

    FROM GENERATE_SERIES(

        %(start)s::timestamp,

        %(end)s::timestamp
            - INTERVAL '1 microsecond',

        INTERVAL '1 day'

    ) d

),

------------------------------------------------------------
-- 11. GENERATE ALL SIX MACHINES PER DATE
------------------------------------------------------------

day_keys AS (

    SELECT

        d.day,

        m.machine_key

    FROM days d

    CROSS JOIN machines m

)

------------------------------------------------------------
-- 12. FINAL KAKASHI OUTPUT
------------------------------------------------------------

SELECT

    k.day::timestamp AS ts,

    k.machine_key AS machine_name,

    COALESCE(

        t.target_mt,

        0

    ) AS target_weight,

    COALESCE(

        p.actual_mt,

        0

    ) AS actual_weight,

    COALESCE(

        r.run_hour,

        0

    ) AS run_hour

FROM day_keys k

LEFT JOIN machines m

    ON m.machine_key = k.machine_key

LEFT JOIN target t

    ON t.day = k.day

   AND t.machine_key = k.machine_key

LEFT JOIN production p

    ON p.day = k.day

   AND p.machine_key = k.machine_key

LEFT JOIN runtime r

    ON r.day = k.day

   AND r.tagindex = m.run_tag

ORDER BY

    ts,

    machine_name

"""


# ============================================================
# KAKASHI READBACK QUERY
# ============================================================

TARGET_READ_SQL = """

SELECT

    ts,

    machine_name,

    target_weight,

    actual_weight,

    run_hour

FROM public.sikar_bgm_data

WHERE ts >= %(start)s

  AND ts < %(end)s

ORDER BY

    ts,

    machine_name

"""


# ============================================================
# DIRECT DATABASE CONNECTION
# ============================================================


def connect_db(config):

    conn = psycopg2.connect(
        **config,
        connect_timeout=10,
        application_name=JOB_NAME,
        options=("-c timezone=Asia/Kolkata " "-c max_parallel_workers_per_gather=0"),
    )

    register_default_jsonb(conn, loads=lambda s: json.loads(s, parse_float=Decimal))

    return conn


# ============================================================
# SQL EXECUTION
# ============================================================


def query(conn, sql, params=None):

    with conn.cursor() as cur:

        cur.execute(sql, params)

        return cur.fetchall()


# ============================================================
# EXACT DECIMAL JSON ENCODING
# ============================================================


def encode(value):

    if isinstance(value, Decimal):

        if not value.is_finite():

            raise ValueError("Non-finite numeric value")

        return format(value, "f")

    if isinstance(value, datetime):

        return json.dumps(value.isoformat(sep=" "))

    if isinstance(value, dict):

        return (
            "{"
            + ",".join(json.dumps(str(k)) + ":" + encode(v) for k, v in value.items())
            + "}"
        )

    if isinstance(value, (tuple, list)):

        return "[" + ",".join(encode(v) for v in value) + "]"

    return json.dumps(value, allow_nan=False)


# ============================================================
# NUMERIC COMPARISON
# ============================================================


def equivalent(a, b):

    if a is None or b is None:

        return a is b

    if isinstance(a, dict) or isinstance(b, dict):

        return (
            isinstance(a, dict)
            and isinstance(b, dict)
            and a.keys() == b.keys()
            and all(equivalent(a[k], b[k]) for k in a)
        )

    if isinstance(a, (int, float, Decimal)) and isinstance(b, (int, float, Decimal)):

        return abs(Decimal(str(a)) - Decimal(str(b))) <= TOLERANCE

    return a == b


# ============================================================
# DUPLICATE KEY VALIDATION
# ============================================================


def keyed(rows, nkeys):

    result = {}

    for row in rows:

        key = tuple(row[:nkeys])

        if key in result:

            raise RuntimeError(f"Duplicate key: {key}")

        result[key] = tuple(row[nkeys:])

    return result


# ============================================================
# DAILY ROW COVERAGE VALIDATION
# ============================================================


def validate_rows(rows, start, end):

    days = ((end - timedelta(microseconds=1)).date() - start.date()).days + 1

    expected_keys = {
        (start + timedelta(days=i), machine)
        for i in range(days)
        for machine in MACHINES
    }

    actual_keys = keyed(rows, NKEYS).keys()

    if expected_keys != actual_keys:

        raise RuntimeError(
            "SIKAR BGM machine/day coverage mismatch. "
            f"Expected={len(expected_keys)}, "
            f"Actual={len(actual_keys)}"
        )

    valid_days = {start + timedelta(days=i) for i in range(days)}

    for ts, machine_name in actual_keys:

        if ts not in valid_days or machine_name not in MACHINES:

            raise RuntimeError(f"Unexpected machine or date: " f"{ts}, {machine_name}")

    for row in rows:

        ts, machine_name, target, actual, hours = row

        if any(
            value is None or not value.is_finite() for value in (target, actual, hours)
        ):

            raise RuntimeError(f"Invalid numeric value: " f"{ts}, {machine_name}")

        if actual < 0 or hours < 0:

            raise RuntimeError(f"Negative production/runtime: " f"{ts}, {machine_name}")


# ============================================================
# TARGET READBACK RECONCILIATION
# ============================================================


def assert_rows(expected, actual, label, nkeys):

    e = keyed(expected, nkeys)

    a = keyed(actual, nkeys)

    if e.keys() != a.keys():

        raise RuntimeError(
            f"{label}: "
            f"Missing={list(e.keys() - a.keys())[:5]}, "
            f"Extra={list(a.keys() - e.keys())[:5]}"
        )

    for key, values in e.items():

        if len(values) != len(a[key]) or not all(
            equivalent(x, y) for x, y in zip(values, a[key])
        ):

            raise RuntimeError(
                f"{label}: {key}: " f"Expected={values}, " f"Actual={a[key]}"
            )


# ============================================================
# WRITE USING EXISTING PROCEDURES
#
# Transaction-based:
# DELETE -> INSERT -> VALIDATE -> COMMIT
# ============================================================


def write_target(target, rows, params):

    fields = ("ts", "machine_name", "target_weight", "actual_weight", "run_hour")

    data = encode([dict(zip(fields, row)) for row in rows])

    with target.cursor() as cur:

        # Existing SIKAR delete procedure

        cur.execute(
            """
            CALL public.delete_sikar_bgm_data(
                %s,
                %s
            )
            """,
            (params["start"], params["end"]),
        )

        # Existing SIKAR insert procedure

        cur.execute(
            """
            CALL public.insert_sikar_bgm_data_jsonb(
                %s::jsonb
            )
            """,
            (data,),
        )


# ============================================================
# GET REFRESH START
#
# FULL  = 2026-01-01
# DAILY = MAX(ts) - 2 DAYS
# ============================================================


def get_refresh_start(target, mode):

    if mode == "full":

        return FULL_START

    rows = query(target, LAST_TIMESTAMP_SQL)

    target.commit()

    last = rows[0][0]

    if last is None:

        return FULL_START

    return max(
        FULL_START,
        last.replace(hour=0, minute=0, second=0, microsecond=0)
        - timedelta(days=OVERLAP_DAYS),
    )


# ============================================================
# DATE ARGUMENT VALIDATION
# ============================================================


def parse_date(value):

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


# ============================================================
# DAILY RANGE VALIDATION
#
# Prevent partial historical-day overwrite.
# ============================================================


def check_range(args):

    for dt in (args.from_date, args.to_date):

        if dt is not None and dt.hour:

            raise ValueError("BGM explicit dates must " "be aligned to midnight IST")


# ============================================================
# MAIN PIPELINE
# ============================================================


def main():

    parser = argparse.ArgumentParser(description=JOB_NAME)

    parser.add_argument("--mode", choices=("daily", "full"), default=RUN_MODE)

    parser.add_argument(
        "--full", action="store_true", help="Full historical load from 2026-01-01"
    )

    parser.add_argument("--chunk-days", type=int, default=CHUNK_DAYS)

    parser.add_argument("--from-date", type=parse_date)

    parser.add_argument("--to-date", type=parse_date)

    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="Validate Iron data without writing",
    )

    parser.add_argument(
        "--check-target", action="store_true", help="Compare existing Kakashi with Iron"
    )

    args = parser.parse_args()

    # --------------------------------------------------------
    # VALIDATE CONFIGURATION
    # --------------------------------------------------------

    if not 1 <= args.chunk_days <= 7:

        parser.error("--chunk-days must be between 1 and 7")

    mode = "full" if args.full else args.mode

    if mode not in ("daily", "full"):

        raise ValueError("RUN_MODE must be daily or full")

    readonly = args.validate_only or args.check_target

    if args.from_date and args.from_date < FULL_START:

        parser.error("Start must not precede 2026-01-01")

    if args.from_date and args.to_date and args.from_date >= args.to_date:

        parser.error("Start must precede end")

    check_range(args)

    now = datetime.now(IST).replace(tzinfo=None)

    started = time.perf_counter()

    # --------------------------------------------------------
    # OPEN DIRECT DATABASE CONNECTIONS
    # --------------------------------------------------------

    with closing(connect_db(IRON_DB)) as iron, closing(connect_db(TARGET_DB)) as target:

        iron.set_session(
            readonly=True, autocommit=False, isolation_level="REPEATABLE READ"
        )

        # ----------------------------------------------------
        # SHARED SIKAR PIPELINE LOCK
        #
        # Same shared lock as PRD Energy.
        # Prevent simultaneous heavy source processing.
        # ----------------------------------------------------

        shared_locked = query(
            target,
            """
            SELECT pg_try_advisory_lock(
                hashtext(%s)
            )
            """,
            (SHARED_LOCK,),
        )[0][0]

        target.commit()

        if not shared_locked:

            raise RuntimeError(
                "SIKAR BGM or PRD Energy pipeline "
                "is running. Retry after completion."
            )

        locked = False

        try:

            # ------------------------------------------------
            # JOB-SPECIFIC ADVISORY LOCK
            # ------------------------------------------------

            locked = query(
                target,
                """
                SELECT pg_try_advisory_lock(
                    hashtext(%s)
                )
                """,
                (JOB_NAME,),
            )[0][0]

            target.commit()

            if not locked:

                raise RuntimeError("Another SIKAR BGM pipeline " "instance is running.")

            # ------------------------------------------------
            # VERIFY EXISTING PROCEDURE SIGNATURES
            # ------------------------------------------------

            if not readonly:

                existing = query(
                    target,
                    """
                    SELECT

                        to_regprocedure(

                            'public.delete_sikar_bgm_data(
                                timestamp without time zone,
                                timestamp without time zone
                            )'

                        ) IS NOT NULL,

                        to_regprocedure(

                            'public.insert_sikar_bgm_data_jsonb(jsonb)'

                        ) IS NOT NULL

                    """,
                )[0]

                target.commit()

                if not all(existing):

                    raise RuntimeError(
                        "Existing SIKAR BGM procedure "
                        "signature missing; target unchanged"
                    )

            # ------------------------------------------------
            # GET FULL / DAILY REFRESH START
            # ------------------------------------------------

            start = args.from_date or get_refresh_start(target, mode)

            # ------------------------------------------------
            # GET LATEST COMPLETED IRON HOUR
            # ------------------------------------------------

            end = query(iron, WATERMARK_SQL, {"now": now})[0][0]

            iron.commit()

            if end is None:

                raise RuntimeError(
                    "SIKAR Iron watermark unavailable. " "Target unchanged."
                )

            if args.to_date and args.to_date > end:

                raise RuntimeError(
                    f"Requested end {args.to_date} "
                    f"exceeds completed watermark {end}"
                )

            end = args.to_date or end

            # ------------------------------------------------
            # START LOG
            # ------------------------------------------------

            print(
                f"{JOB_NAME} | "
                f"{mode.upper()} | "
                f"{start} -> {end} IST | "
                f"chunk={args.chunk_days} days | "
                f"read-only={readonly}",
                flush=True,
            )

            if end <= start:

                if args.from_date or args.to_date:

                    raise RuntimeError("No completed hours " "in requested range")

                print(
                    "No completed Iron hours available. " "Target unchanged.",
                    flush=True,
                )

                return

            total = 0

            # ------------------------------------------------
            # CHUNK-WISE PROCESSING
            # ------------------------------------------------

            while start < end:

                chunk_end = min(start + timedelta(days=args.chunk_days), end)

                params = {"start": start, "end": chunk_end, "now": now}

                # --------------------------------------------
                # FETCH AGGREGATED IRON DATA
                # --------------------------------------------

                t = time.perf_counter()

                rows = query(iron, DATA_SQL, params)

                validate_rows(rows, start, chunk_end)

                iron.commit()

                iron_time = time.perf_counter() - t

                t = time.perf_counter()

                # --------------------------------------------
                # CHECK EXISTING KAKASHI DATA
                # NO INSERT OR DELETE
                # --------------------------------------------

                if args.check_target:

                    actual = query(target, TARGET_READ_SQL, params)

                    assert_rows(rows, actual, "Existing Kakashi reconciliation", NKEYS)

                    target.commit()

                # --------------------------------------------
                # WRITE DATA USING EXISTING PROCEDURES
                #
                # DELETE + INSERT + READBACK
                # SAME TRANSACTION
                # --------------------------------------------

                elif not readonly:

                    with target:

                        write_target(target, rows, params)

                        actual = query(target, TARGET_READ_SQL, params)

                        assert_rows(rows, actual, "Kakashi write reconciliation", NKEYS)

                # --------------------------------------------
                # CHUNK COMPLETION LOG
                # --------------------------------------------

                total += len(rows)

                print(
                    f"{start} -> {chunk_end} | "
                    f"rows={len(rows)} | "
                    f"BGM MT="
                    f"{sum(r[3] for r in rows):.6f} | "
                    f"Iron={iron_time:.3f}s | "
                    f"target="
                    f"{time.perf_counter() - t:.3f}s | "
                    f"PASS",
                    flush=True,
                )

                start = chunk_end

            # ------------------------------------------------
            # PIPELINE COMPLETION LOG
            # ------------------------------------------------

            target_status = (
                "PASS"
                if total and (args.check_target or not readonly)
                else "NOT CHECKED"
            )

            print(
                f"Completed | "
                f"rows={total} | "
                f"target={target_status} | "
                f"elapsed="
                f"{time.perf_counter() - started:.3f}s",
                flush=True,
            )

        # ----------------------------------------------------
        # ROLLBACK ON ERROR
        # ----------------------------------------------------

        except Exception:

            iron.rollback()

            target.rollback()

            raise

        # ----------------------------------------------------
        # RELEASE ADVISORY LOCKS
        # ----------------------------------------------------

        finally:

            target.rollback()

            if locked:

                query(
                    target,
                    """
                    SELECT pg_advisory_unlock(
                        hashtext(%s)
                    )
                    """,
                    (JOB_NAME,),
                )

            query(
                target,
                """
                SELECT pg_advisory_unlock(
                    hashtext(%s)
                )
                """,
                (SHARED_LOCK,),
            )

            target.commit()


# ============================================================
# EXECUTION
# ============================================================

if __name__ == "__main__":

    main()
