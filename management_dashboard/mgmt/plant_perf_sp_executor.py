import os
import sys
from datetime import datetime

import psycopg2


DB_CONFIG = {
    "host": os.getenv("PLANT_DB_HOST", "localhost"),
    "port": int(os.getenv("PLANT_DB_PORT", "5432")),
    "dbname": os.getenv("PLANT_DB_NAME", "ibg_kakashi"),
    "user": os.getenv("PLANT_DB_USER", "postgres"),
    "password": os.getenv("PLANT_DB_PASSWORD", "Nmnv@12021976"),
}


# Add procedures here in the exact order they should execute.
PROCEDURES = [
    "public.sp_refresh_gd_plant_perf",
    "public.sp_refresh_gd_bgm_perf",
    "public.sp_refresh_gd_pelletmill_perf",
    "public.sp_refresh_gd_plant_perf_hourly",
    "public.sp_refresh_gd_quality_set",
    "public.sp_refresh_gd_batching_report",
]


def log(message):
    print(
        f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}",
        flush=True,
    )


def execute_procedures():
    conn = None

    try:
        log("SP executor started.")

        conn = psycopg2.connect(**DB_CONFIG)
        conn.autocommit = False

        log("Database connection established.")

        with conn.cursor() as cursor:

            for procedure in PROCEDURES:
                log(f"Executing: {procedure}")

                start_time = datetime.now()

                cursor.execute(f"CALL {procedure}();")

                elapsed = datetime.now() - start_time

                log(
                    f"Completed: {procedure} "
                    f"in {elapsed.total_seconds():.2f} seconds"
                )

        conn.commit()

        log("All stored procedures completed successfully.")
        return 0

    except Exception as exc:

        if conn:
            conn.rollback()
            log("Transaction rolled back.")

        log(f"ERROR: {exc}")
        return 1

    finally:

        if conn:
            conn.close()
            log("Database connection closed.")

        log("SP executor finished.")


if __name__ == "__main__":
    sys.exit(execute_procedures())