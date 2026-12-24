import json
import time
from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
import psycopg2

RUN_MODE = "daily"  # daily or full
FULL_START = datetime(2026, 1, 1)
CHUNK_DAYS = 5
IST = ZoneInfo("Asia/Kolkata")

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


# Same availability boundaries as the two reference procedures.
WATERMARK_SQL = """
WITH pm AS (
    SELECT CASE WHEN count(latest_ts)=2 THEN min(latest_ts) END AS latest
    FROM (SELECT (SELECT f.ts FROM public.floattable f
                  WHERE f.tagindex=t.tag AND f.ts <= %(now)s
                  ORDER BY f.ts DESC LIMIT 1) AS latest_ts
          FROM (VALUES (17),(19)) t(tag)) q
), runtime AS (
    SELECT ts AS latest FROM public.runfloattable
    WHERE tagindex BETWEEN 0 AND 20 AND ts <= %(now)s
    ORDER BY ts DESC LIMIT 1
)
SELECT date_trunc('hour', least(pm.latest, runtime.latest, %(now)s))
FROM pm CROSS JOIN runtime WHERE pm.latest IS NOT NULL
"""

# Compute in Iron PostgreSQL, not in Python or Gold.
DATA_SQL = """
WITH machines(prod_tag, run_tag, machine_name) AS (
    VALUES (17,9,'Pellet mill - 1'), (19,10,'Pellet mill - 2')
), previous_readings AS (
    SELECT m.prod_tag AS tagindex, f.ts, f.millitm, f.pid, f.val::numeric AS val
    FROM machines m CROSS JOIN LATERAL (
        SELECT ts, millitm, pid, val FROM public.floattable
        WHERE tagindex=m.prod_tag AND ts < %(start)s AND val > 0
        ORDER BY ts DESC, millitm DESC, pid DESC LIMIT 1
    ) f
), current_readings AS (
    SELECT tagindex, ts, millitm, pid, val::numeric AS val
    FROM public.floattable
    WHERE tagindex IN (17,19) AND ts >= %(start)s AND ts < %(end)s AND val > 0
), raw AS (
    SELECT * FROM previous_readings UNION ALL SELECT * FROM current_readings
), base AS (
    SELECT tagindex, ts, val,
           lag(val) OVER (PARTITION BY tagindex ORDER BY ts,millitm,pid) AS prev
    FROM raw
), production AS (
    SELECT ts::date AS day, tagindex,
           sum(CASE WHEN prev IS NOT NULL AND val >= prev THEN val-prev ELSE 0::numeric END) AS qty
    FROM base WHERE ts >= %(start)s AND ts < %(end)s
    GROUP BY ts::date,tagindex
), runtime AS (
    SELECT ts::date AS day, tagindex, count(*)*60 AS seconds
    FROM public.runfloattable
    WHERE tagindex IN (9,10) AND ts >= %(start)s AND ts < %(end)s AND val::numeric > 0
    GROUP BY ts::date,tagindex
), days AS (
    SELECT d::date AS day FROM generate_series(%(start)s::timestamp,
        %(end)s::timestamp - interval '1 microsecond', interval '1 day') d
)
SELECT d.day::timestamp, m.machine_name, coalesce(p.qty,0::numeric),
       coalesce(r.seconds,0)::numeric / 3600::numeric
FROM days d CROSS JOIN machines m
LEFT JOIN production p ON p.day=d.day AND p.tagindex=m.prod_tag
LEFT JOIN runtime r ON r.day=d.day AND r.tagindex=m.run_tag
ORDER BY d.day,m.machine_name
"""


def payload(rows):
    # Emit Decimal as JSON numbers, never binary floats or rounded strings.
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


def main():
    if RUN_MODE not in ("daily", "full"):
        raise ValueError("RUN_MODE must be daily or full")
    started = time.perf_counter()
    now = datetime.now(IST).replace(tzinfo=None)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    start = (
        FULL_START if RUN_MODE == "full" else max(FULL_START, today - timedelta(days=1))
    )
    with closing(psycopg2.connect(**IRON_DB, connect_timeout=10)) as iron, closing(
        psycopg2.connect(**TARGET_DB, connect_timeout=10)
    ) as target:
        iron.set_session(readonly=True, autocommit=False)
        with target.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(hashtext('rjp_pm_set'))")
            locked = cur.fetchone()[0]
        target.commit()
        if not locked:
            print("Another RJP PM pipeline is running; skipped.")
            return
        try:
            with iron.cursor() as cur:
                cur.execute(WATERMARK_SQL, {"now": now})
                result = cur.fetchone()
            iron.commit()
            if not result or result[0] is None:
                raise RuntimeError("Iron watermark unavailable; target unchanged")
            end = result[0]
            if end <= start:
                print("No completed hours in requested window; target unchanged.")
                return
            print(f"Mode={RUN_MODE} Window={start} to {end} IST")
            while start < end:
                chunk_end = min(start + timedelta(days=CHUNK_DAYS), end)
                t = time.perf_counter()
                with iron.cursor() as cur:
                    cur.execute(DATA_SQL, {"start": start, "end": chunk_end})
                    rows = cur.fetchall()
                iron.commit()
                expected = (
                    (chunk_end - timedelta(microseconds=1)).date() - start.date()
                ).days * 2 + 2
                if len(rows) != expected:
                    raise RuntimeError(
                        f"Expected {expected} rows, received {len(rows)}"
                    )
                # Existing target procedures; delete and insert in one transaction.
                with target:
                    with target.cursor() as cur:
                        cur.execute(
                            "CALL public.delete_rjp_pelletmill_data(%s,%s)",
                            (start, chunk_end),
                        )
                        cur.execute(
                            "CALL public.insert_rjp_pelletmill_data_jsonb(%s::jsonb)",
                            (payload(rows),),
                        )
                print(
                    f"{start} to {chunk_end}: {len(rows)} rows; {time.perf_counter()-t:.3f}s",
                    flush=True,
                )
                start = chunk_end
        finally:
            target.rollback()
            with target.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(hashtext('rjp_pm_set'))")
            target.commit()
    print(f"Completed in {time.perf_counter()-started:.3f}s")


if __name__ == "__main__":
    main()
