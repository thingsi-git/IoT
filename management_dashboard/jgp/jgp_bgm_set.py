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
# DATABASE CONNECTION
# DIRECT CONNECTION LIKE RJP PIPELINE
# ============================================================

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


# ============================================================
# PIPELINE CONFIGURATION
# ============================================================

RUN_MODE = "daily"  # "daily" or "full"

FULL_START = datetime(2026, 1, 1)

OVERLAP_DAYS = 2

CHUNK_DAYS = 2

IST = ZoneInfo("Asia/Kolkata")

TOLERANCE = Decimal("0.000000001")

SHARED_LOCK = "jgp_bgm_prd_iron_refresh"

JOB_NAME = "jgp_bgm_set"

NKEYS = 2


# ============================================================
# JGP MACHINE CONFIGURATION
# EXACT MAPPING FROM JGP RUNHOUR SP
# ============================================================

MACHINES = (
    "Bagging 1",
    "Bagging 2",
    "Bagging 3",
    "Bagging 4",
)

RUNTIME_MACHINES = MACHINES


# ============================================================
# LAST SUCCESSFUL KAKASHI TIMESTAMP
# ============================================================

LAST_TIMESTAMP_SQL = """
SELECT MAX(ts)
FROM public.jgp_bgm_data
"""


# ============================================================
# LATEST COMPLETED IRON HOUR
#
# Packing readings may be unavailable when machines are idle.
# Use continuous runtime telemetry as the watermark.
#
# Require all 4 runtime tags.
# Do not process incomplete hours.
# ============================================================

WATERMARK_SQL = """

SELECT
    CASE
        WHEN COUNT(latest) = 4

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
            (9),
            (10),
            (11),
            (12)
    ) t(tag)

) q

"""


# ============================================================
# COMPLETE IRON LAYER DATA QUERY
#
# References:
#   sp_refresh_gd_jgp_bagging_trend_hourly
#   sp_refresh_gd_jgp_kpi_hourly
#   sp_refresh_gd_jgp_runhour_hourly
#
# No Gold table dependency.
# ============================================================

DATA_SQL = """

WITH machines(machine_key, run_tag) AS (

    VALUES

        ('BAGGING 1', 9),
        ('BAGGING 2', 10),
        ('BAGGING 3', 11),
        ('BAGGING 4', 12)

),

------------------------------------------------------------
-- 1. READ REQUIRED IRON PACKING DATA ONLY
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

          'BAGGING 1',
          'BAGGING 2',
          'BAGGING 3',
          'BAGGING 4'

      )

),

------------------------------------------------------------
-- 2. DAILY TARGET WEIGHT
-- KG TO MT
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
-- 5. LAST VALID READING BEFORE CHUNK START
--
-- Preserve midnight and chunk boundary production.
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
              ~* '^Bagging[[:space:]]*[0-9]+$'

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

        LAG(weight) OVER w
            AS prev_weight,

        LAG(bagno) OVER w
            AS prev_bag

    FROM stream

    WINDOW w AS (

        PARTITION BY machine_key

        ORDER BY ts, pid

    )

),

------------------------------------------------------------
-- 8. EXACT BAGGING PRODUCTION
--
-- Same counter rollover logic used by JGP Gold SP.
--
-- Counter limit = 10,000,000
-- Rollover threshold = 9,900,000
--
-- KG TO MT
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
                -- NORMAL COUNTER INCREASE
                --------------------------------------------

                WHEN weight >= prev_weight

                THEN weight - prev_weight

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
                -- IGNORE INVALID NEGATIVE MOVEMENT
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
-- 9. MACHINE RUNTIME
--
-- EXACT JGP RUNHOUR SP LOGIC:
--
-- val > 0   = Running
-- val <= 0  = Not running
-- NULL      = Not counted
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

        9,
        10,
        11,
        12

    )

      AND r.ts >= %(start)s

      AND r.ts < %(end)s

      AND r.val::numeric > 0

    GROUP BY

        r.ts::date,

        r.tagindex

),

------------------------------------------------------------
-- 10. GENERATE EVERY REQUIRED DATE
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
-- 11. GENERATE FOUR MACHINES FOR EVERY DATE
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

    INITCAP(k.machine_key)
        AS machine_name,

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
# KAKASHI READBACK VALIDATION
# ============================================================

TARGET_READ_SQL = """

SELECT

    ts,

    machine_name,

    target_weight,

    actual_weight,

    run_hour

FROM public.jgp_bgm_data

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

        options=(
            "-c timezone=Asia/Kolkata "
            "-c max_parallel_workers_per_gather=0"
        ),

    )

    register_default_jsonb(

        conn,

        loads=lambda s: json.loads(
            s,
            parse_float=Decimal
        ),

    )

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
#
# No conversion to Python float.
# ============================================================

def encode(value):

    if isinstance(value, Decimal):

        if not value.is_finite():

            raise ValueError(
                "Non-finite numeric value"
            )

        return format(value, "f")

    if isinstance(value, datetime):

        return json.dumps(
            value.isoformat(sep=" ")
        )

    if isinstance(value, dict):

        return (

            "{"

            + ",".join(

                json.dumps(str(k))
                + ":"
                + encode(v)

                for k, v in value.items()

            )

            + "}"

        )

    if isinstance(value, (tuple, list)):

        return (

            "["

            + ",".join(
                encode(v) for v in value
            )

            + "]"

        )

    return json.dumps(
        value,
        allow_nan=False
    )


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

            and all(

                equivalent(a[k], b[k])

                for k in a

            )

        )

    if (

        isinstance(a, (int, float, Decimal))

        and isinstance(b, (int, float, Decimal))

    ):

        return (

            abs(
                Decimal(str(a))
                - Decimal(str(b))
            )

            <= TOLERANCE

        )

    return a == b


# ============================================================
# DUPLICATE KEY VALIDATION
# ============================================================

def keyed(rows, nkeys):

    result = {}

    for row in rows:

        key = tuple(row[:nkeys])

        if key in result:

            raise RuntimeError(
                f"Duplicate key: {key}"
            )

        result[key] = tuple(row[nkeys:])

    return result


# ============================================================
# IRON PAYLOAD VALIDATION
# ============================================================

def validate_rows(rows, start, end):

    total_days = (

        (
            end - timedelta(microseconds=1)
        ).date()

        - start.date()

    ).days + 1

    expected_keys = {

        (
            start + timedelta(days=i),
            machine
        )

        for i in range(total_days)

        for machine in MACHINES

    }

    actual_keys = keyed(rows, NKEYS).keys()

    if expected_keys != actual_keys:

        raise RuntimeError(

            "JGP BGM machine/day coverage mismatch. "

            f"Expected={len(expected_keys)}, "

            f"Actual={len(actual_keys)}"

        )

    valid_days = {

        start + timedelta(days=i)

        for i in range(total_days)

    }

    for ts, machine_name in actual_keys:

        if (

            ts not in valid_days

            or machine_name not in MACHINES

        ):

            raise RuntimeError(

                f"Unexpected machine or date: "

                f"{ts}, {machine_name}"

            )

    for row in rows:

        (

            ts,

            machine_name,

            target,

            actual,

            hours

        ) = row

        if any(

            value is None

            or not value.is_finite()

            for value in (

                target,

                actual,

                hours

            )

        ):

            raise RuntimeError(

                f"Invalid numeric value: "

                f"{ts}, {machine_name}"

            )

        if actual < 0 or hours < 0:

            raise RuntimeError(

                f"Negative production/runtime: "

                f"{ts}, {machine_name}"

            )


# ============================================================
# EXACT KAKASHI READBACK VALIDATION
# ============================================================

def assert_rows(
    expected,
    actual,
    label,
    nkeys
):

    expected_map = keyed(
        expected,
        nkeys
    )

    actual_map = keyed(
        actual,
        nkeys
    )

    if expected_map.keys() != actual_map.keys():

        raise RuntimeError(

            f"{label}: "

            f"missing="
            f"{list(expected_map.keys() - actual_map.keys())[:5]}, "

            f"extra="
            f"{list(actual_map.keys() - expected_map.keys())[:5]}"

        )

    for key, values in expected_map.items():

        actual_values = actual_map[key]

        if (

            len(values) != len(actual_values)

            or not all(

                equivalent(x, y)

                for x, y in zip(

                    values,

                    actual_values

                )

            )

        ):

            raise RuntimeError(

                f"{label}: {key}: "

                f"Expected={values}, "

                f"Actual={actual_values}"

            )


# ============================================================
# WRITE TO KAKASHI USING EXISTING PROCEDURES
#
# DELETE + INSERT + VALIDATION
# All performed within the same transaction.
# ============================================================

def write_target(target, rows, params):

    fields = (

        "ts",

        "machine_name",

        "target_weight",

        "actual_weight",

        "run_hour",

    )

    data = encode(

        [

            dict(zip(fields, row))

            for row in rows

        ]

    )

    with target.cursor() as cur:

        # Existing delete procedure

        cur.execute(

            """
            CALL public.delete_jgp_bgm_data(
                %s,
                %s
            )
            """,

            (

                params["start"],

                params["end"]

            )

        )

        # Existing insert procedure

        cur.execute(

            """
            CALL public.insert_jgp_bgm_data_jsonb(
                %s::jsonb
            )
            """,

            (data,)

        )


# ============================================================
# GET REFRESH START
#
# FULL:
#   2026-01-01
#
# DAILY:
#   Last Kakashi timestamp - 2 days
#
# EMPTY TABLE:
#   Automatic full load from 2026-01-01
# ============================================================

def get_refresh_start(target, mode):

    if mode == "full":

        return FULL_START

    rows = query(

        target,

        LAST_TIMESTAMP_SQL

    )

    target.commit()

    last = rows[0][0]

    if last is None:

        return FULL_START

    last_day = last.replace(

        hour=0,

        minute=0,

        second=0,

        microsecond=0

    )

    return max(

        FULL_START,

        last_day - timedelta(

            days=OVERLAP_DAYS

        )

    )


# ============================================================
# DATE ARGUMENT VALIDATION
# ============================================================

def parse_date(value):

    try:

        result = datetime.fromisoformat(value)

    except ValueError as exc:

        raise argparse.ArgumentTypeError(

            "Use YYYY-MM-DD or "
            "YYYY-MM-DD HH:MM:SS (IST)"

        ) from exc

    if (

        result.tzinfo is not None

        or result.minute

        or result.second

        or result.microsecond

    ):

        raise argparse.ArgumentTypeError(

            "Use an IST timestamp "
            "aligned to a full hour"

        )

    return result


# ============================================================
# DAILY RANGE VALIDATION
# ============================================================

def check_range(args):

    for dt in (

        args.from_date,

        args.to_date

    ):

        if dt is not None and dt.hour:

            raise ValueError(

                "BGM explicit dates must "
                "be aligned to midnight IST"

            )


# ============================================================
# MAIN PIPELINE
# ============================================================

def main():

    parser = argparse.ArgumentParser(

        description=JOB_NAME

    )

    parser.add_argument(

        "--mode",

        choices=("daily", "full"),

        default=RUN_MODE

    )

    parser.add_argument(

        "--full",

        action="store_true",

        help="Full load from 2026-01-01"

    )

    parser.add_argument(

        "--chunk-days",

        type=int,

        default=CHUNK_DAYS,

        help="Days per transaction (1-7)"

    )

    parser.add_argument(

        "--from-date",

        type=parse_date

    )

    parser.add_argument(

        "--to-date",

        type=parse_date,

        help="Exclusive end timestamp (IST)"

    )

    parser.add_argument(

        "--validate-only",

        action="store_true",

        help="Validate Iron data without writing"

    )

    parser.add_argument(

        "--check-target",

        action="store_true",

        help="Compare existing Kakashi with Iron"

    )

    args = parser.parse_args()


    # --------------------------------------------------------
    # VALIDATE CONFIGURATION
    # --------------------------------------------------------

    if not 1 <= args.chunk_days <= 7:

        parser.error(

            "--chunk-days must be between 1 and 7"

        )

    mode = "full" if args.full else args.mode

    if mode not in ("daily", "full"):

        raise ValueError(

            "RUN_MODE must be daily or full"

        )

    readonly = (

        args.validate_only

        or args.check_target

    )

    if (

        args.from_date

        and args.from_date < FULL_START

    ):

        parser.error(

            "Start must not precede 2026-01-01"

        )

    if (

        args.from_date

        and args.to_date

        and args.from_date >= args.to_date

    ):

        parser.error(

            "Start must precede end"

        )

    check_range(args)

    now = datetime.now(IST).replace(

        tzinfo=None

    )

    started = time.perf_counter()


    # --------------------------------------------------------
    # OPEN DIRECT DATABASE CONNECTIONS
    # --------------------------------------------------------

    with (

        closing(connect_db(IRON_DB)) as iron,

        closing(connect_db(TARGET_DB)) as target

    ):

        iron.set_session(

            readonly=True,

            autocommit=False,

            isolation_level="REPEATABLE READ"

        )


        # ----------------------------------------------------
        # SHARED ADVISORY LOCK
        #
        # Prevent BGM and PRD Energy from running
        # simultaneously when both use this lock key.
        # ----------------------------------------------------

        shared_locked = query(

            target,

            """
            SELECT pg_try_advisory_lock(
                hashtext(%s)
            )
            """,

            (SHARED_LOCK,)

        )[0][0]

        target.commit()

        if not shared_locked:

            raise RuntimeError(

                "JGP BGM or PRD Energy pipeline "
                "is running. Retry after completion."

            )

        locked = False

        try:

            # ------------------------------------------------
            # INDIVIDUAL JOB LOCK
            # ------------------------------------------------

            locked = query(

                target,

                """
                SELECT pg_try_advisory_lock(
                    hashtext(%s)
                )
                """,

                (JOB_NAME,)

            )[0][0]

            target.commit()

            if not locked:

                raise RuntimeError(

                    "Another JGP BGM pipeline "
                    "instance is running."

                )


            # ------------------------------------------------
            # DETERMINE REFRESH START
            # ------------------------------------------------

            start = (

                args.from_date

                or get_refresh_start(

                    target,

                    mode

                )

            )


            # ------------------------------------------------
            # DETERMINE COMPLETED IRON END
            # ------------------------------------------------

            end = query(

                iron,

                WATERMARK_SQL,

                {

                    "now": now

                }

            )[0][0]

            iron.commit()

            if end is None:

                raise RuntimeError(

                    "JGP Iron watermark unavailable. "
                    "Target unchanged."

                )

            if (

                args.to_date

                and args.to_date > end

            ):

                raise RuntimeError(

                    f"Requested end {args.to_date} "

                    f"exceeds completed Iron "

                    f"watermark {end}"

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

                flush=True

            )

            if end <= start:

                if args.from_date or args.to_date:

                    raise RuntimeError(

                        "No completed hours "
                        "in requested range"

                    )

                print(

                    "No completed Iron hours available. "
                    "Target unchanged.",

                    flush=True

                )

                return

            total = 0


            # ------------------------------------------------
            # CHUNK-WISE DATA PROCESSING
            # ------------------------------------------------

            while start < end:

                chunk_end = min(

                    start + timedelta(

                        days=args.chunk_days

                    ),

                    end

                )

                params = {

                    "start": start,

                    "end": chunk_end,

                    "now": now,

                }


                # --------------------------------------------
                # FETCH AGGREGATED IRON DATA
                # --------------------------------------------

                t = time.perf_counter()

                rows = query(

                    iron,

                    DATA_SQL,

                    params

                )

                validate_rows(

                    rows,

                    start,

                    chunk_end

                )

                iron.commit()

                iron_time = (

                    time.perf_counter() - t

                )

                t = time.perf_counter()


                # --------------------------------------------
                # CHECK EXISTING KAKASHI DATA
                # NO DATABASE WRITES
                # --------------------------------------------

                if args.check_target:

                    actual = query(

                        target,

                        TARGET_READ_SQL,

                        params

                    )

                    assert_rows(

                        rows,

                        actual,

                        "Existing Kakashi reconciliation",

                        NKEYS

                    )

                    target.commit()


                # --------------------------------------------
                # WRITE DATA TO KAKASHI
                #
                # Atomic delete, insert and readback.
                # Automatic rollback on failure.
                # --------------------------------------------

                elif not readonly:

                    with target:

                        write_target(

                            target,

                            rows,

                            params

                        )

                        actual = query(

                            target,

                            TARGET_READ_SQL,

                            params

                        )

                        assert_rows(

                            rows,

                            actual,

                            "Kakashi write reconciliation",

                            NKEYS

                        )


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

                    flush=True

                )

                start = chunk_end


            # ------------------------------------------------
            # PIPELINE COMPLETION LOG
            # ------------------------------------------------

            target_status = (

                "PASS"

                if total and (

                    args.check_target

                    or not readonly

                )

                else "NOT CHECKED"

            )

            print(

                f"Completed | "

                f"rows={total} | "

                f"target={target_status} | "

                f"elapsed="
                f"{time.perf_counter() - started:.3f}s",

                flush=True

            )


        # ----------------------------------------------------
        # ERROR HANDLING
        # ----------------------------------------------------

        except Exception:

            iron.rollback()

            target.rollback()

            raise


        # ----------------------------------------------------
        # RELEASE DATABASE ADVISORY LOCKS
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

                    (JOB_NAME,)

                )

            query(

                target,

                """
                SELECT pg_advisory_unlock(
                    hashtext(%s)
                )
                """,

                (SHARED_LOCK,)

            )

            target.commit()


# ============================================================
# EXECUTION
# ============================================================

if __name__ == "__main__":

    main()