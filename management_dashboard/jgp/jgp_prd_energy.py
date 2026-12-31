import argparse
import os
import json
import time
from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal, getcontext
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import register_default_jsonb

# Direct connections; use PGPASSWORD or PostgreSQL .pgpass.
IRON_DB = {
    "host": "127.0.0.1",
    "database": "ibg_jagdispur",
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

RUN_MODE = "daily"  # "daily" or "full"
FULL_START = datetime(2026, 1, 1)
OVERLAP_DAYS = 2
CHUNK_DAYS = 2
IST = ZoneInfo("Asia/Kolkata")
# Preserve precision when huge forward and closing counters nearly cancel.
# 1000 significant digits covers even the full finite floating-point reading
# range and its decimal scale. This is Python-only, not a database setting.
getcontext().prec = 1000
TOLERANCE = Decimal("0.000000001")
SHARED_LOCK = "jgp_bgm_prd_iron_refresh"


JOB_NAME = "jgp_prd_energy"
NKEYS = 1
LAST_TIMESTAMP_SQL = "SELECT MAX(ts) FROM public.jgp_prd_energy"
ENERGY_TAGS = (47, 53, 56, 59, 62, 68, 65, 71, 136, 93, 89, 145)
STEAM_TAGS = (0, 1, 2)
STEAM_CONSUMED_TAGS = (1, 2)

# Use the latest actual source telemetry from the selected tags. An inactive
# meter does not freeze all other meters. Never process a partial clock hour.
# Missing individual readings are represented by absent JSON keys.
WATERMARK_SQL = """
SELECT CASE WHEN MAX(latest) IS NOT NULL THEN date_trunc('hour', LEAST(MAX(latest), %(now)s)) END
FROM (
 SELECT (SELECT f.ts FROM public.floattable f
         WHERE f.tagindex=t.tag::smallint AND f.ts<=%(now)s
         ORDER BY f.ts DESC LIMIT 1) AS latest
 FROM (VALUES (47),(53),(56),(59),(62),(68),(65),(71),(136),(93),(89),(145),(0),(1),(2)) t(tag)
) q
"""

# A missing closing reading can arrive after the 2-day overlap. Repair only
# affected earlier hours when fresh valid readings exist (no wide rescan).
PENDING_SQL = """
SELECT ts,pending_tags FROM public.jgp_prd_energy
WHERE ts < %(start)s AND pending_tags <> '{}'::jsonb
ORDER BY ts
"""
PENDING_READY_SQL = """
SELECT EXISTS (
 SELECT 1 FROM public.floattable f
 WHERE f.tagindex=%(tag)s::smallint AND f.ts >= %(hour_end)s AND f.ts<=%(now)s
 AND f.val>0
 AND (NOT %(steam)s OR COALESCE(f.status,'') NOT IN ('U','E'))
)
"""

# Shared scan of the 15 selected counters. Forward delta attaches to earlier
# reading. One future valid reading per active tag.
# Preserve raw precision, signed tolerance and steam-only near-zero reset.
# Boundary JSON stores a value per tag, not an aggregate last-hour boundary.
TAG_CHECK_SQL = """
SELECT DISTINCT tagindex::integer FROM public.tagtable
WHERE tagindex IN (47,53,56,59,62,68,65,71,136,93,89,145)
AND upper(split_part(tagname::text,chr(92),1))='SECTION'
AND upper(reverse(split_part(reverse(tagname::text),chr(92),1)))='ENERGY'
"""

DATA_SQL = """
WITH tags(tag,kind) AS (
 VALUES (47,'E'),(53,'E'),(56,'E'),(59,'E'),(62,'E'),(68,'E'),(65,'E'),(71,'E'),(136,'E'),(93,'E'),(89,'E'),(145,'E'),(0,'S'),(1,'S'),(2,'S')
),
current_readings AS MATERIALIZED (
 SELECT f.tagindex,t.kind,f.ts,f.millitm,f.pid,f.val::numeric AS val
 FROM public.floattable f JOIN tags t ON f.tagindex=t.tag::smallint
 WHERE f.ts >= %(start)s AND f.ts < %(end)s AND f.val>0
 AND (t.kind='E' OR COALESCE(f.status,'') NOT IN ('U','E'))
),
active AS (
 SELECT DISTINCT tagindex,kind FROM current_readings
),
next_readings AS (
 SELECT a.tagindex,a.kind,f.ts,f.millitm,f.pid,f.val::numeric
 FROM active a JOIN LATERAL (
   SELECT f.ts,f.millitm,f.pid,f.val FROM public.floattable f
   WHERE f.tagindex=a.tagindex AND f.ts >= %(end)s AND f.ts <= %(now)s AND f.val>0
     AND (a.kind='E' OR COALESCE(f.status,'') NOT IN ('U','E'))
   ORDER BY f.ts,f.millitm,f.pid LIMIT 1
 ) f ON TRUE
),
stream AS (
 SELECT * FROM current_readings UNION ALL SELECT * FROM next_readings
),
seq AS (
 SELECT *,LEAD(val) OVER (PARTITION BY tagindex ORDER BY ts,millitm,pid) AS next_val
 FROM stream
),
delta AS (
 SELECT date_trunc('hour',ts) AS ts_hour,tagindex,kind,ts,millitm,pid,
   CASE WHEN next_val IS NULL THEN NULL::numeric
        WHEN next_val>=val THEN next_val-val
        WHEN abs(next_val-val)<=abs(val)*0.000001 THEN next_val-val
        WHEN kind='S' AND next_val<=val*0.0001 THEN next_val
        ELSE 0::numeric END AS delta
 FROM seq WHERE ts >= %(start)s AND ts < %(end)s
),
tag_hour AS (
 SELECT ts_hour,tagindex,kind,
   CASE WHEN kind='S' THEN COALESCE(SUM(delta),0)/1000.0 ELSE COALESCE(SUM(delta),0) END AS forward,
   CASE WHEN kind='S' THEN
     COALESCE((ARRAY_AGG(delta ORDER BY ts DESC,millitm DESC,pid DESC))[1],0)/1000.0
   ELSE (ARRAY_AGG(delta ORDER BY ts DESC,millitm DESC,pid DESC))[1] END AS boundary,
   (ARRAY_AGG(delta ORDER BY ts DESC,millitm DESC,pid DESC))[1] IS NULL AS pending
 FROM delta GROUP BY 1,2,3
),
counter_hour AS (
 SELECT ts_hour,
   COALESCE(SUM(forward) FILTER(WHERE tagindex IN (1,2)),0) AS steam_forward,
   COALESCE(SUM(forward) FILTER(WHERE kind='E'),0) AS energy_forward,
   COALESCE(SUM(boundary) FILTER(WHERE tagindex IN (1,2)),0) AS steam_boundary,
   COALESCE(SUM(boundary) FILTER(WHERE kind='E'),0) AS energy_boundary,
   COALESCE(jsonb_object_agg(tagindex::text,boundary) FILTER(WHERE kind='S'),'{}'::jsonb) AS steam_map,
   COALESCE(jsonb_object_agg(tagindex::text,boundary) FILTER(WHERE kind='E'),'{}'::jsonb) AS energy_map,
   COALESCE(jsonb_object_agg(tagindex::text,forward) FILTER(WHERE kind='S'),'{}'::jsonb) AS steam_forward_map,
   COALESCE(jsonb_object_agg(tagindex::text,forward) FILTER(WHERE kind='E'),'{}'::jsonb) AS energy_forward_map,
   COALESCE(jsonb_object_agg(tagindex::text,TRUE) FILTER(WHERE pending),'{}'::jsonb) AS pending_tags
 FROM tag_hour GROUP BY 1
),
production AS (
 SELECT date_trunc('hour',b.batchstarttime) AS ts_hour,
 -- Both production metrics use the same JGP correction.
 COALESCE(SUM(CASE WHEN b.val::numeric<0 OR (b.targetval::numeric>0 AND b.val::numeric>b.targetval::numeric*10)
      THEN b.targetval::numeric ELSE b.val::numeric END),0)/1000.0 AS production_mt,
 COALESCE(SUM(CASE WHEN b.val::numeric<0 OR
      (b.targetval::numeric>0 AND b.val::numeric>b.targetval::numeric*10)
      THEN b.targetval::numeric ELSE b.val::numeric END),0)/1000.0 AS production_for_kpi
 FROM public.batchqtytable1 b WHERE b.batchstarttime >= %(start)s AND b.batchstarttime < %(end)s
 AND COALESCE(UPPER(TRIM(b.matdesc)),'')<>'RAW WATER'
 GROUP BY 1
),
hours AS (
 SELECT generate_series(%(start)s::timestamp,%(end)s::timestamp-interval '1 hour',
 interval '1 hour') AS ts
)
SELECT h.ts,COALESCE(p.production_mt,0),
       COALESCE(c.steam_forward-c.steam_boundary,0),
       COALESCE(c.energy_forward-c.energy_boundary,0),
       COALESCE(c.steam_forward,0),COALESCE(c.energy_forward,0),
       COALESCE(c.steam_map,'{}'::jsonb),COALESCE(c.energy_map,'{}'::jsonb),
       COALESCE(p.production_for_kpi,0),
       COALESCE(c.steam_forward_map,'{}'::jsonb),
       COALESCE(c.energy_forward_map,'{}'::jsonb),
       COALESCE(c.pending_tags,'{}'::jsonb)
FROM hours h LEFT JOIN production p ON p.ts_hour=h.ts
LEFT JOIN counter_hour c ON c.ts_hour=h.ts ORDER BY 1
"""


TARGET_READ_SQL = """
SELECT ts,production,steam,energy,steam_forward,energy_forward,
       steam_boundary_by_tag,energy_boundary_by_tag,production_for_kpi,
       steam_forward_by_tag,energy_forward_by_tag,pending_tags
FROM public.jgp_prd_energy WHERE ts >= %(start)s AND ts < %(end)s ORDER BY ts
"""


def check_range(args):
    if args.from_date and args.to_date and args.from_date >= args.to_date:
        raise ValueError("Start must precede end")


def validate_rows(rows, start, end):
    n = int((end - start).total_seconds() / 3600)
    want = {(start + timedelta(hours=i),) for i in range(n)}
    if keyed(rows, 1).keys() != want:
        raise RuntimeError("PRD/energy missing or duplicated hourly rows")
    for ts, prod, steam, energy, sf, ef, sm, em, prod_kpi, sfm, efm, pending in rows:
        if any(
            v is None or not v.is_finite()
            for v in (prod, steam, energy, sf, ef, prod_kpi)
        ):
            raise RuntimeError(f"Invalid numeric value: {ts}")
        for boundaries, forwards, tags in (
            (sm, sfm, STEAM_TAGS),
            (em, efm, ENERGY_TAGS),
        ):
            if not isinstance(boundaries, dict) or not isinstance(forwards, dict):
                raise RuntimeError(f"Invalid counter metadata: {ts}")
            if boundaries.keys() != forwards.keys() or not boundaries.keys() <= set(
                map(str, tags)
            ):
                raise RuntimeError(f"Counter metadata tag mismatch: {ts}")
            if any(
                v is None or not Decimal(str(v)).is_finite() for v in forwards.values()
            ):
                raise RuntimeError(f"Invalid forward value: {ts}")
            if any(
                v is not None and not Decimal(str(v)).is_finite()
                for v in boundaries.values()
            ):
                raise RuntimeError(f"Invalid boundary value: {ts}")
        consumed_tags = tuple(map(str, STEAM_CONSUMED_TAGS))
        expected_sf = sum((sfm.get(k, 0) for k in consumed_tags), Decimal(0))
        expected_ef = sum(efm.values(), Decimal(0))
        expected_steam = expected_sf - sum(
            (sm.get(k) or 0 for k in consumed_tags), Decimal(0)
        )
        expected_energy = expected_ef - sum((v or 0 for v in em.values()), Decimal(0))
        checks = (
            ("steam_forward", sf, expected_sf),
            ("energy_forward", ef, expected_ef),
            ("steam_exact", steam, expected_steam),
            ("energy_exact", energy, expected_energy),
        )
        for label, actual, expected in checks:
            if not equivalent(actual, expected):
                raise RuntimeError(
                    f"Boundary reconciliation failed: {ts} {label}; "
                    f"actual={actual}, expected={expected}, difference={actual-expected}"
                )
        if not isinstance(pending, dict) or not pending.keys() <= (
            sm.keys() | em.keys()
        ):
            raise RuntimeError(f"Invalid pending metadata: {ts}")


def write_target(target, rows, params):
    fields = (
        "ts",
        "production",
        "steam",
        "energy",
        "steam_forward",
        "energy_forward",
        "steam_boundary_by_tag",
        "energy_boundary_by_tag",
        "production_for_kpi",
        "steam_forward_by_tag",
        "energy_forward_by_tag",
        "pending_tags",
    )
    data = encode(
        [
            dict(
                zip(fields, row),
                steam_consumed_tags=[str(t) for t in STEAM_CONSUMED_TAGS],
            )
            for row in rows
        ]
    )
    with target.cursor() as cur:
        # Existing suffix delete SP is deliberately not used.
        # Existing insert SP upserts only current chunk keys.
        cur.execute("CALL public.insert_jgp_prd_energy_jsonb(%s::jsonb)", (data,))


def repair_pending(iron, target, start, now):
    # Previous completed-hour rows with unresolved forward boundaries.
    old_rows = query(target, PENDING_SQL, {"start": start})
    target.commit()
    for ts, pending in old_rows:
        if not any(
            query(
                iron,
                PENDING_READY_SQL,
                {
                    "tag": int(k),
                    "hour_end": ts + timedelta(hours=1),
                    "now": now,
                    "steam": int(k) in STEAM_TAGS,
                },
            )[0][0]
            for k in pending
        ):
            iron.commit()
            continue
        params = {"start": ts, "end": ts + timedelta(hours=1), "now": now}
        rows = query(iron, DATA_SQL, params)
        validate_rows(rows, params["start"], params["end"])
        iron.commit()
        with target:
            write_target(target, rows, params)
            assert_rows(
                rows,
                query(target, TARGET_READ_SQL, params),
                "Pending-hour reconciliation",
                1,
            )
        print(f"Repaired historical boundary hour {ts}", flush=True)


def connect_db(config):
    conn = psycopg2.connect(
        **config,
        connect_timeout=10,
        application_name=JOB_NAME,
        options="-c timezone=Asia/Kolkata -c max_parallel_workers_per_gather=0",
    )
    register_default_jsonb(conn, loads=lambda s: json.loads(s, parse_float=Decimal))
    return conn


def query(conn, sql, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def encode(value):
    """JSON numeric values remain exact Decimal, not Python float."""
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


def keyed(rows, nkeys):
    result = {}
    for row in rows:
        key = tuple(row[:nkeys])
        if key in result:
            raise RuntimeError(f"Duplicate key: {key}")
        result[key] = tuple(row[nkeys:])
    return result


def assert_rows(expected, actual, label, nkeys):
    e, a = keyed(expected, nkeys), keyed(actual, nkeys)
    if e.keys() != a.keys():
        raise RuntimeError(
            f"{label}: missing={list(e.keys()-a.keys())[:5]}, "
            f"extra={list(a.keys()-e.keys())[:5]}"
        )
    for k, vals in e.items():
        if len(vals) != len(a[k]) or not all(
            equivalent(x, y) for x, y in zip(vals, a[k])
        ):
            raise RuntimeError(f"{label}: {k}: expected {vals}, actual {a[k]}")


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


def parse_date(value):
    try:
        result = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "Use YYYY-MM-DD or YYYY-MM-DD HH:MM:SS (IST)"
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
    parser = argparse.ArgumentParser(description=JOB_NAME)
    parser.add_argument("--mode", choices=("daily", "full"), default=RUN_MODE)
    parser.add_argument("--full", action="store_true", help="backfill from 2026-01-01")
    parser.add_argument(
        "--chunk-days",
        type=int,
        default=CHUNK_DAYS,
        help="days per transaction (1-7; default 2)",
    )
    parser.add_argument("--from-date", type=parse_date)
    parser.add_argument("--to-date", type=parse_date, help="exclusive end (IST)")
    parser.add_argument(
        "--validate-only", action="store_true", help="no writes to Kakashi"
    )
    parser.add_argument(
        "--check-target",
        action="store_true",
        help="compare existing Kakashi; no writes",
    )
    args = parser.parse_args()
    if not 1 <= args.chunk_days <= 7:
        parser.error("--chunk-days must be between 1 and 7")
    mode = "full" if args.full else args.mode
    if mode not in ("daily", "full"):
        raise ValueError("RUN_MODE must be daily or full")
    readonly = args.validate_only or args.check_target
    if args.from_date and args.from_date < FULL_START:
        parser.error("start must not precede 2026-01-01")
    if args.from_date and args.to_date and args.from_date >= args.to_date:
        parser.error("start must precede end")
    check_range(args)
    now = datetime.now(IST).replace(tzinfo=None)
    started = time.perf_counter()
    with closing(connect_db(IRON_DB)) as iron, closing(connect_db(TARGET_DB)) as target:
        iron.set_session(
            readonly=True, autocommit=False, isolation_level="REPEATABLE READ"
        )
        shared_locked = query(
            target, "SELECT pg_try_advisory_lock(hashtext(%s))", (SHARED_LOCK,)
        )[0][0]
        target.commit()
        if not shared_locked:
            raise RuntimeError(
                "BGM or PRD Energy pipeline is running; retry after completion."
            )
        locked = False
        try:
            locked = query(
                target, "SELECT pg_try_advisory_lock(hashtext(%s))", (JOB_NAME,)
            )[0][0]
            target.commit()
            if not locked:
                raise RuntimeError(
                    "Another instance of this job is running; retry after completion."
                )
            actual_tags = {r[0] for r in query(iron, TAG_CHECK_SQL)}
            if actual_tags != set(ENERGY_TAGS):
                raise RuntimeError(
                    f"JGP Energy tag master mismatch: {set(ENERGY_TAGS)-actual_tags}"
                )
            iron.commit()
            start = args.from_date or get_refresh_start(target, mode)
            end = query(iron, WATERMARK_SQL, {"now": now})[0][0]
            iron.commit()
            if end is None:
                raise RuntimeError("Iron watermark unavailable; target unchanged")
            if args.to_date and args.to_date > end:
                raise RuntimeError(
                    f"Requested end {args.to_date} exceeds completed watermark {end}"
                )
            end = args.to_date or end
            print(
                f"{JOB_NAME} | {mode.upper()} | {start} -> {end} IST | "
                f"chunk={args.chunk_days} days | read-only={readonly}",
                flush=True,
            )
            if end <= start:
                if args.from_date or args.to_date:
                    raise RuntimeError("No completed hours in requested range")
                print(
                    "No completed Iron hours available; target unchanged.", flush=True
                )
                return
            if (
                not readonly
                and mode == "daily"
                and not args.from_date
                and not args.to_date
            ):
                repair_pending(iron, target, start, now)
            total = 0
            while start < end:
                chunk_end = min(start + timedelta(days=args.chunk_days), end)
                params = {"start": start, "end": chunk_end, "now": now}
                t = time.perf_counter()
                rows = query(iron, DATA_SQL, params)
                validate_rows(rows, start, chunk_end)
                iron.commit()
                read_time = time.perf_counter() - t
                t = time.perf_counter()
                if args.check_target:
                    actual = query(target, TARGET_READ_SQL, params)
                    assert_rows(rows, actual, "Existing Kakashi reconciliation", NKEYS)
                    target.commit()
                elif not readonly:
                    with target:
                        write_target(target, rows, params)
                        actual = query(target, TARGET_READ_SQL, params)
                        assert_rows(rows, actual, "Kakashi write reconciliation", NKEYS)
                total += len(rows)
                print(
                    f"{start} -> {chunk_end} | rows={len(rows)} | "
                    f"PRD MT={sum(r[1] for r in rows):.6f} | KPI PRD MT={sum(r[8] for r in rows):.6f} | "
                    f"Iron={read_time:.3f}s | target={time.perf_counter()-t:.3f}s | PASS",
                    flush=True,
                )
                start = chunk_end
            print(
                f"Completed | rows={total} | "
                f"target={'PASS' if total and (args.check_target or not readonly) else 'NOT CHECKED'} | "
                f"elapsed={time.perf_counter()-started:.3f}s",
                flush=True,
            )
        except Exception:
            iron.rollback()
            target.rollback()
            raise
        finally:
            target.rollback()
            if locked:
                query(target, "SELECT pg_advisory_unlock(hashtext(%s))", (JOB_NAME,))
            query(target, "SELECT pg_advisory_unlock(hashtext(%s))", (SHARED_LOCK,))
            target.commit()


if __name__ == "__main__":
    main()
