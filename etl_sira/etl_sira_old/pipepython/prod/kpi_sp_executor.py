import os
import sys
import logging
from datetime import datetime

import psycopg2


# =========================================================
# DATABASE CONFIG
# =========================================================

DB_CONFIG = {
    "host": "172.16.0.186",
    "port": 5432,
    "database": "ibg_sira_old",
    "user": "postgres",
    "password": "Nmnv@12021976",
}


# =========================================================
# STORED PROCEDURES TO EXECUTE
#
# Add more procedures here whenever required.
# They will execute in this order.
# =========================================================

STORED_PROCEDURES = [

    # "CALL public.sp_refresh_gd_rjp_kpi_hourly();",
    # "CALL public.sp_refresh_gd_rjp_energy_hourly();",
    "CALL public.sp_refresh_gd_siraold_steam_hourly();",
    "CALL public.sp_refresh_gd_sira_old_electricity_hourly();",
    "CALL public.sp_refresh_gd_siraold_bagging_trend_hourly();",
    "CALL public.sp_refresh_gd_siraold_pm_trend_hourly();",
    "CALL public.sp_refresh_gd_sira_old_runhour_hourly();"


    # Example:
    # "CALL public.sp_refresh_gd_rjp_energy_hourly();",
    # "CALL public.sp_refresh_gd_rjp_steam_hourly();",

]


# =========================================================
# LOG CONFIG
# =========================================================

LOG_DIR = "/home/plcadmin/etl_sira/etl_sira_old/pipepython/logs"

os.makedirs(LOG_DIR, exist_ok=True)

LOG_FILE = os.path.join(
    LOG_DIR,
    "kpi_sp_executor.log"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger(__name__)


# =========================================================
# EXECUTE ONE STORED PROCEDURE
# =========================================================

def execute_sp(conn, sp_query):

    start_time = datetime.now()

    logger.info("--------------------------------------------------")
    logger.info("Starting: %s", sp_query)

    try:

        with conn.cursor() as cursor:

            cursor.execute(sp_query)

        conn.commit()

        end_time = datetime.now()

        duration = (end_time - start_time).total_seconds()

        logger.info(
            "SUCCESS: %s | Duration: %.2f sec",
            sp_query,
            duration
        )

        return True

    except Exception as error:

        conn.rollback()

        end_time = datetime.now()

        duration = (end_time - start_time).total_seconds()

        logger.exception(
            "FAILED: %s | Duration: %.2f sec | Error: %s",
            sp_query,
            duration,
            error,
        )

        return False


# =========================================================
# MAIN EXECUTOR
# =========================================================

def main():

    overall_start = datetime.now()

    logger.info("==================================================")
    logger.info("SP EXECUTOR STARTED")
    logger.info("Total procedures: %d", len(STORED_PROCEDURES))
    logger.info("==================================================")


    conn = None

    successful = []
    failed = []

    try:

        # -------------------------------------------------
        # DATABASE CONNECTION
        # -------------------------------------------------

        conn = psycopg2.connect(**DB_CONFIG)

        logger.info("Database connection successful")


        # -------------------------------------------------
        # EXECUTE PROCEDURES ONE BY ONE
        # -------------------------------------------------

        for sp_query in STORED_PROCEDURES:

            success = execute_sp(
                conn,
                sp_query
            )

            if success:
                successful.append(sp_query)
            else:
                failed.append(sp_query)


    except Exception as error:

        logger.exception(
            "Database connection / executor failure: %s",
            error
        )

        return 1


    finally:

        if conn is not None:

            try:
                conn.close()

                logger.info(
                    "Database connection closed"
                )

            except Exception as error:

                logger.error(
                    "Error closing connection: %s",
                    error
                )


    # =====================================================
    # SUMMARY
    # =====================================================

    overall_end = datetime.now()

    duration = (
        overall_end - overall_start
    ).total_seconds()


    logger.info("==================================================")
    logger.info("SP EXECUTOR COMPLETED")
    logger.info("Successful: %d", len(successful))
    logger.info("Failed: %d", len(failed))
    logger.info("Total duration: %.2f sec", duration)


    if successful:

        logger.info("Successful procedures:")

        for sp in successful:
            logger.info("  OK -> %s", sp)


    if failed:

        logger.error("Failed procedures:")

        for sp in failed:
            logger.error("  FAILED -> %s", sp)


    logger.info("==================================================")


    # Return non-zero if any SP failed
    if failed:
        return 1

    return 0


# =========================================================
# ENTRY POINT
# =========================================================

if __name__ == "__main__":

    sys.exit(main())