import json
import time
from contextlib import closing
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import psycopg2

# ==========================================================
# PIPELINE CONFIGURATION
# ==========================================================

RUN_MODE = "full"  # daily or full

FULL_START = datetime(2026, 1, 1)

OVERLAP_DAYS = 2

CHUNK_DAYS = 5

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

            ORDER BY f.ts DESC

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
WITH machines (
    prod_tag,
    run_tag,
    machine_name
) AS (

    VALUES
        (17, 9, 'Pellet mill - 1'),
        (19, 10, 'Pellet mill - 2')
),

-- ======================================================
-- PREVIOUS VALID PRODUCTION READING
-- ======================================================

previous_readings AS (

    SELECT
        m.prod_tag AS tagindex,
        f.ts,
        f.millitm,
        f.pid,
        f.val::numeric AS val

    FROM machines m

    CROSS JOIN LATERAL (

        SELECT
            ts,
            millitm,
            pid,
            val

        FROM public.floattable

        WHERE tagindex = m.prod_tag
          AND ts < %(start)s
          AND val > 0

        ORDER BY
            ts DESC,
            millitm DESC,
            pid DESC

        LIMIT 1

    ) f
),

-- ======================================================
-- CURRENT VALID PRODUCTION READINGS
-- ======================================================

current_readings AS (

    SELECT
        tagindex,
        ts,
        millitm,
        pid,
        val::numeric AS val

    FROM public.floattable

    WHERE tagindex IN (17, 19)
      AND ts >= %(start)s
      AND ts < %(end)s
      AND val > 0
),

-- ======================================================
-- COMBINE PREVIOUS AND CURRENT READINGS
-- ======================================================

raw AS (

    SELECT *
    FROM previous_readings

    UNION ALL

    SELECT *
    FROM current_readings
),

-- ======================================================
-- CONTINUOUS PRODUCTION DELTA
-- ======================================================

base AS (

    SELECT
        tagindex,
        ts,
        val,

        LAG(val) OVER (

            PARTITION BY tagindex

            ORDER BY
                ts,
                millitm,
                pid

        ) AS prev

    FROM raw
),

-- ======================================================
-- DAILY PRODUCTION
-- ======================================================

production AS (

    SELECT
        ts::date AS day,
        tagindex,

        SUM(

            CASE

                WHEN prev IS NOT NULL
                 AND val >= prev

                THEN val - prev

                ELSE 0::numeric

            END

        ) AS qty

    FROM base

    WHERE ts >= %(start)s
      AND ts < %(end)s

    GROUP BY
        ts::date,
        tagindex
),

-- ======================================================
-- DAILY RUNTIME
-- ======================================================

runtime AS (

    SELECT
        ts::date AS day,
        tagindex,

        COUNT(*) * 60 AS seconds

    FROM public.runfloattable

    WHERE tagindex IN (9, 10)
      AND ts >= %(start)s
      AND ts < %(end)s
      AND val::numeric > 0

    GROUP BY
        ts::date,
        tagindex
),

-- ======================================================
-- GENERATE ALL EXPECTED DAYS
-- ======================================================

days AS (

    SELECT
        d::date AS day

    FROM generate_series(

        %(start)s::timestamp,

        %(end)s::timestamp
            - INTERVAL '1 microsecond',

        INTERVAL '1 day'

    ) d
)

-- ======================================================
-- FINAL DAILY PRODUCTION AND RUNTIME
-- ======================================================

SELECT

    d.day::timestamp AS ts,

    m.machine_name,

    COALESCE(
        p.qty,
        0::numeric
    ) AS val,

    COALESCE(
        r.seconds,
        0
    )::numeric / 3600::numeric AS run_hour

FROM days d

CROSS JOIN machines m

LEFT JOIN production p
    ON p.day = d.day
   AND p.tagindex = m.prod_tag

LEFT JOIN runtime r
    ON r.day = d.day
   AND r.tagindex = m.run_tag

ORDER BY
    d.day,
    m.machine_name
"""


# ==========================================================
# DATABASE CONNECTION
# ==========================================================


def connect_db(config):

    return psycopg2.connect(
        **config,
        connect_timeout=10,
        application_name="rjp_pm_set",
        options="-c timezone=Asia/Kolkata",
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


def get_iron_data(iron, start, end):

    with iron.cursor() as cur:

        cur.execute(DATA_SQL, {"start": start, "end": end})

        rows = cur.fetchall()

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
            # VERIFY INSERTED RECORD COUNT
            # ----------------------------------------------

            cur.execute(
                """
                SELECT COUNT(*)

                FROM public.rjp_pelletmill_data

                WHERE ts >= %s
                  AND ts < %s

                """,
                (start, end),
            )

            inserted_count = cur.fetchone()[0]

            if inserted_count != len(rows):

                raise RuntimeError(
                    f"Kakashi insertion validation failed. "
                    f"Expected={len(rows)}, "
                    f"Actual={inserted_count}"
                )

    return inserted_count


# ==========================================================
# MAIN PIPELINE
# ==========================================================


def main():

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

        iron.set_session(readonly=True, autocommit=False)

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
            # PROCESS FIVE-DAY CHUNKS
            # ----------------------------------------------

            while start < end:

                chunk_end = min(start + timedelta(days=CHUNK_DAYS), end)

                chunk_started = time.perf_counter()

                # ------------------------------------------
                # READ DIRECTLY FROM IRON
                # ------------------------------------------

                read_started = time.perf_counter()

                rows = get_iron_data(iron, start, chunk_end)

                read_elapsed = time.perf_counter() - read_started

                # ------------------------------------------
                # VALIDATE BEFORE DELETING KAKASHI DATA
                # ------------------------------------------

                validate_rows(rows, start, chunk_end)

                # ------------------------------------------
                # ATOMIC TARGET REFRESH
                # ------------------------------------------

                write_started = time.perf_counter()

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

            print("PIPELINE COMPLETED SUCCESSFULLY")

            print(f"Run Mode     : {RUN_MODE.upper()}")

            print(f"Total Chunks : {total_chunks}")

            print(f"Total Rows   : {total_rows}")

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
