# mjf_dispatch.py

import os
import sys
import logging
from datetime import date, datetime, timedelta

import psycopg2
from psycopg2.extras import execute_values

# ============================================================
# LOGGING
# ============================================================

LOG_DIR = "/home/plcadmin/etl_mjf/pipepython/logs"
os.makedirs(LOG_DIR, exist_ok=True)

LOG_FILE = os.path.join(LOG_DIR, "mjf_dispatch.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger(__name__)

# ============================================================
# SOURCE DATABASE - ibg_itachi
# ============================================================

SOURCE_DB = {
    "host": os.getenv("DISPATCH_PG_HOST", "127.0.0.1"),
    "port": int(os.getenv("DISPATCH_PG_PORT", "5432")),
    "dbname": os.getenv("DISPATCH_PG_DBNAME", "ibg_itachi"),
    "user": os.getenv("DISPATCH_PG_USER", "postgres"),
    "password": os.getenv("DISPATCH_PG_PASSWORD", "Nmnv@12021976"),
}

# ============================================================
# TARGET DATABASE - ibg_muzaffarpur
# ============================================================

TARGET_DB = {
    "host": os.getenv("PG_HOST", "127.0.0.1"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DBNAME", "ibg_muzaffarpur"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "Nmnv@12021976"),
}

# ============================================================
# CONNECTION
# ============================================================

def get_connection(config, name):
    logger.info("Connecting to %s...", name)

    conn = psycopg2.connect(
        host=config["host"],
        port=config["port"],
        dbname=config["dbname"],
        user=config["user"],
        password=config["password"],
    )

    logger.info("Connected to %s.", name)
    return conn

# ============================================================
# GET LATEST AVAILABLE SOURCE DATE
# ============================================================

def get_latest_source_date():
    source_conn = None

    try:
        source_conn = get_connection(SOURCE_DB, "ibg_itachi")

        query = """
            SELECT MAX(budat)
            FROM public.fg_dispatch_data
            WHERE werks = 'N416'
              AND ltrim(matnr, '0') LIKE '71%%';
        """

        with source_conn.cursor() as cur:
            cur.execute(query)
            latest_date = cur.fetchone()[0]

        logger.info("Latest available source dispatch date: %s", latest_date)
        return latest_date

    except Exception:
        logger.exception("Failed to get latest source dispatch date.")
        raise

    finally:
        if source_conn:
            source_conn.close()
            logger.info("ibg_itachi connection closed.")

# ============================================================
# FETCH DISPATCH FROM ibg_itachi
# ============================================================

def fetch_dispatch(source_conn, start_date, end_date):
    query = """
        SELECT
            budat AS dt,
            COALESCE(SUM(menge::numeric), 0) AS dispatch_mt
        FROM public.fg_dispatch_data
        WHERE werks = 'N416'
          AND ltrim(matnr, '0') LIKE '71%%'
          AND budat >= %s
          AND budat < %s
        GROUP BY budat
        ORDER BY budat;
    """

    logger.info("Fetching dispatch: %s -> %s", start_date, end_date)

    with source_conn.cursor() as cur:
        cur.execute(query, (start_date, end_date))
        rows = cur.fetchall()

    logger.info("Fetched %s dispatch days.", len(rows))

    for row in rows:
        logger.info(
            "Source dispatch | dt=%s | dispatch_mt=%s",
            row[0],
            row[1],
        )

    return rows

# ============================================================
# REFRESH INTO ibg_muzaffarpur
# DELETE EXISTING DATE + INSERT FRESH DATA
# ============================================================

def refresh_dispatch(target_conn, rows):
    if not rows:
        logger.info("No dispatch records found.")
        return

    insert_query = """
        INSERT INTO public.mjf_dispatch_daily
        (
            dt,
            dispatch_mt,
            updated_on
        )
        VALUES %s;
    """

    dates_to_refresh = sorted(set(row[0] for row in rows))

    data = [
        (row[0], row[1], datetime.now())
        for row in rows
    ]

    try:
        with target_conn.cursor() as cur:
            cur.execute(
                """
                DELETE FROM public.mjf_dispatch_daily
                WHERE dt = ANY(%s);
                """,
                (dates_to_refresh,),
            )

            deleted_rows = cur.rowcount

            logger.info(
                "Deleted %s existing destination rows for dates: %s",
                deleted_rows,
                dates_to_refresh,
            )

            execute_values(
                cur,
                insert_query,
                data,
                page_size=1000,
            )

        target_conn.commit()

        logger.info(
            "Inserted %s fresh rows into public.mjf_dispatch_daily.",
            len(data),
        )

    except Exception:
        target_conn.rollback()
        logger.exception("Destination refresh failed.")
        raise

# ============================================================
# PROCESS DATE RANGE
# ============================================================

def process_range(start_date, end_date):
    source_conn = None
    target_conn = None

    try:
        source_conn = get_connection(SOURCE_DB, "ibg_itachi")
        target_conn = get_connection(TARGET_DB, "ibg_muzaffarpur")

        rows = fetch_dispatch(
            source_conn,
            start_date,
            end_date,
        )

        refresh_dispatch(
            target_conn,
            rows,
        )

        logger.info(
            "Dispatch ETL successful: %s -> %s",
            start_date,
            end_date,
        )

    except Exception:
        logger.exception(
            "Dispatch ETL failed: %s -> %s",
            start_date,
            end_date,
        )

        if target_conn:
            try:
                target_conn.rollback()
            except Exception:
                pass

        raise

    finally:
        if source_conn:
            source_conn.close()
            logger.info("ibg_itachi connection closed.")

        if target_conn:
            target_conn.close()
            logger.info("ibg_muzaffarpur connection closed.")

# ============================================================
# FULL HISTORICAL LOAD
# ============================================================

def full_load():
    start_date = date(2026, 1, 1)
    final_end = date.today() + timedelta(days=1)

    logger.info(
        "Starting full dispatch load: %s -> %s",
        start_date,
        final_end,
    )

    while start_date < final_end:
        end_date = min(
            start_date + timedelta(days=10),
            final_end,
        )

        logger.info(
            "Processing historical chunk: %s -> %s",
            start_date,
            end_date,
        )

        process_range(
            start_date,
            end_date,
        )

        start_date = end_date

    logger.info("Full dispatch load completed.")

# ============================================================
# INCREMENTAL LOAD
# LOAD ONLY LATEST AVAILABLE SOURCE DATE
# ============================================================

def incremental_load():
    latest_date = get_latest_source_date()

    if latest_date is None:
        logger.info("No dispatch data available in source.")
        return

    start_date = latest_date
    end_date = latest_date + timedelta(days=1)

    logger.info(
        "Starting latest-date dispatch load: %s",
        latest_date,
    )

    process_range(
        start_date,
        end_date,
    )

# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":
    logger.info("======================================")
    logger.info("MJF DISPATCH ETL START")
    logger.info("======================================")

    try:
        if len(sys.argv) > 1 and sys.argv[1].lower() == "full":
            full_load()
        else:
            incremental_load()

        logger.info("======================================")
        logger.info("MJF DISPATCH ETL COMPLETED")
        logger.info("======================================\n")

    except Exception:
        logger.exception("MJF dispatch ETL terminated.")
        sys.exit(1)