import os
from contextlib import closing
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import psycopg2

RUN_MODE = "daily"  # Set to "daily" to refresh from the Kakashi timestamp.
FULL_START_DATE = "2026-10-01"
FULL_CHUNK_DAYS = 5
IST = ZoneInfo("Asia/Kolkata")

IRON_DB = {
    "host": "127.0.0.1",
    "port": 5432,
    "database": "ibg_badnawar",
    "user": "postgres",
    "password": "Nmnv@12021976",
}

KAKASHI_DB = {
    "host": "127.0.0.1",
    "port": 5432,
    "database": "ibg_kakashi",
    "user": "postgres",
    "password": "Nmnv@12021976",
}

IRON_SQL = """
WITH bounds AS (
    SELECT
        %s::timestamp AS from_ts,
        %s::timestamp AS to_ts
),
mill_map(production_tag, run_tag, machine_name, standard_tph) AS (
    VALUES
        (31, 6, 'Pellet mill - 1', 30::numeric),
        (36, 7, 'Pellet mill - 2', 10::numeric)
),
raw_pm AS MATERIALIZED (
    SELECT
        f.ts,
        f.pid,
        f.tagindex,
        f.ts::date AS production_date,
        f.val::double precision AS val
    FROM public.floattable f
    CROSS JOIN bounds b
    WHERE f.tagindex IN (31, 36)
      AND f.ts >= b.from_ts
      AND f.ts < b.to_ts
      AND f.val IS NOT NULL
),
neighbors AS (
    SELECT
        r.*,
        LAG(val) OVER day_order AS previous_value,
        LEAD(val) OVER day_order AS next_value
    FROM raw_pm r
    WINDOW day_order AS (
        PARTITION BY tagindex, production_date
        ORDER BY ts, pid
    )
),
clean_pm AS (
    SELECT ts, pid, tagindex, production_date, val
    FROM neighbors
    WHERE NOT (
        val = 0
        AND previous_value > 1
        AND next_value >= previous_value
    )
),
previous AS (
    SELECT
        r.*,
        LAG(val) OVER (
            PARTITION BY tagindex, production_date
            ORDER BY ts, pid
        ) AS prev_val
    FROM clean_pm r
),
segments AS (
    SELECT
        r.*,
        SUM(CASE WHEN prev_val - val > 1 THEN 1 ELSE 0 END) OVER (
            PARTITION BY tagindex, production_date
            ORDER BY ts, pid
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS segment_id
    FROM previous r
),
counter_maxima AS (
    SELECT
        ts,
        pid,
        tagindex,
        val,
        MAX(val) OVER (
            PARTITION BY tagindex, production_date, segment_id
            ORDER BY ts, pid
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS previous_max
    FROM segments
),
production_hourly AS (
    SELECT
        date_trunc('hour', ts) AS hour_ts,
        tagindex,
        SUM(
            CASE
                WHEN val > previous_max THEN val - previous_max
                ELSE 0::double precision
            END
            ORDER BY ts, pid
        )::numeric AS actual_qty
    FROM counter_maxima
    GROUP BY 1, 2
),
production_daily AS (
    SELECT
        hour_ts::date AS reading_date,
        tagindex,
        SUM(actual_qty) AS production_mt
    FROM production_hourly
    GROUP BY 1, 2
),
minute_status AS (
    SELECT
        date_trunc('minute', r.ts) AS minute_ts,
        r.tagindex,
        MAX(
            CASE WHEN COALESCE(r.val::numeric, 0) > 0 THEN 1 ELSE 0 END
        ) AS is_running
    FROM public.runfloattable r
    CROSS JOIN bounds b
    WHERE r.tagindex IN (6, 7)
      AND r.ts >= b.from_ts
      AND r.ts < b.to_ts
    GROUP BY 1, 2
),
runtime_daily AS (
    SELECT
        minute_ts::date AS reading_date,
        tagindex,
        COUNT(*) FILTER (WHERE is_running = 1) * 60 AS run_seconds
    FROM minute_status
    GROUP BY 1, 2
),
observed_days AS (
    SELECT production_date AS reading_date, tagindex AS production_tag
    FROM raw_pm
    GROUP BY 1, 2

    UNION

    SELECT r.reading_date, m.production_tag
    FROM runtime_daily r
    JOIN mill_map m ON m.run_tag = r.tagindex
),
daily AS (
    SELECT
        d.reading_date::timestamp AS ts,
        m.machine_name,
        m.standard_tph,
        COALESCE(p.production_mt, 0::numeric) AS val,
        COALESCE(r.run_seconds, 0)::numeric AS run_seconds
    FROM observed_days d
    JOIN mill_map m
      ON m.production_tag = d.production_tag
    LEFT JOIN production_daily p
      ON p.reading_date = d.reading_date
     AND p.tagindex = m.production_tag
    LEFT JOIN runtime_daily r
      ON r.reading_date = d.reading_date
     AND r.tagindex = m.run_tag
)
SELECT
    COALESCE(
        jsonb_agg(
            jsonb_build_object(
                'ts', ts,
                'machine_name', machine_name,
                'val', val,
                'run_hour', run_seconds / 3600.0
            )
            ORDER BY ts, machine_name
        ),
        '[]'::jsonb
    )::text AS payload,
    COUNT(*) AS row_count,
    COALESCE(SUM(val), 0::numeric) AS production_mt,
    COALESCE(SUM(run_seconds * standard_tph), 0::numeric)
        / (SELECT SUM(standard_tph) FROM mill_map) AS production_seconds
FROM daily;
"""


def connect(config):
    return psycopg2.connect(
        **config,
        options="-c timezone=Asia/Kolkata",
        application_name="badnawar_pm_set",
    )


def load_window(now, kakashi):
    if RUN_MODE == "full":
        start = datetime.combine(date.fromisoformat(FULL_START_DATE), time.min)
        end = now.replace(minute=0, second=0, microsecond=0)
        return start, end, timedelta(days=FULL_CHUNK_DAYS)

    with kakashi:
        with kakashi.cursor() as cur:
            cur.execute(
                """
                SELECT MAX(ts)::timestamp AS last_ts
                FROM public.badnawar_pelletmill_data
                WHERE ts < %s
                """,
                (now,),
            )
            last_ts = cur.fetchone()[0]

    last_day = last_ts.date() if last_ts is not None else now.date()
    start = datetime.combine(last_day - timedelta(days=1), time.min)

    print(f"Kakashi last PM timestamp: {last_ts}", flush=True)
    return start, now, timedelta(days=2)


def production_hours(seconds):
    hours, minutes = divmod(int(seconds) // 60, 60)
    return f"{hours}h {minutes}m"


def read_iron(iron, start, end):
    with iron:
        with iron.cursor() as cur:
            cur.execute(IRON_SQL, (start, end))
            return cur.fetchone()


def write_kakashi(kakashi, start, end, payload, row_count):
    with kakashi:
        with kakashi.cursor() as cur:
            cur.execute(
                "CALL public.delete_badnawar_pelletmill_data(%s, %s)",
                (start.isoformat(sep=" "), end.isoformat(sep=" ")),
            )
            if row_count:
                cur.execute(
                    "CALL public.insert_badnawar_pelletmill_data_jsonb(%s::jsonb)",
                    (payload,),
                )


def main():
    if RUN_MODE not in {"daily", "full"}:
        raise SystemExit("Set RUN_MODE to daily or full")

    with closing(connect(IRON_DB)) as iron, closing(connect(KAKASHI_DB)) as kakashi:
        iron.set_session(readonly=True)

        with kakashi:
            with kakashi.cursor() as cur:
                cur.execute("""
                    SELECT pg_try_advisory_lock(
                        hashtext('public.insert_badnawar_pelletmill_data_jsonb')::bigint
                    )
                """)
                locked = cur.fetchone()[0]

        if not locked:
            print("Badnawar PM refresh is already running")
            return

        now = datetime.now(IST).replace(tzinfo=None, microsecond=0)
        start, end, step = load_window(now, kakashi)
        print(f"Badnawar PM {RUN_MODE}: [{start}, {end}) IST", flush=True)

        total_rows = 0
        total_mt = Decimal(0)
        total_seconds = Decimal(0)

        while start < end:
            chunk_end = min(start + step, end)

            payload, row_count, mt, seconds = read_iron(iron, start, chunk_end)
            write_kakashi(kakashi, start, chunk_end, payload, row_count)

            total_rows += row_count
            total_mt += mt
            total_seconds += seconds

            print(
                f"[{start}, {chunk_end}) | {row_count} rows | {mt:.3f} MT | "
                f"Production Hours {production_hours(seconds)}",
                flush=True,
            )
            start = chunk_end

        print(
            f"Completed: {total_rows} rows | {total_mt:.3f} MT | "
            f"Production Hours {production_hours(total_seconds)}"
        )


if __name__ == "__main__":
    main()
