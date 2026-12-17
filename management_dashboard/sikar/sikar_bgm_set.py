import psycopg2
import pandas as pd
import json
import time
import gc

from datetime import datetime, timedelta
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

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


def get_engine(db):

    url = URL.create(
        drivername="postgresql+psycopg2",
        username=db["user"],
        password=db["password"],
        host=db["host"],
        port=db["port"],
        database=db["database"],
    )

    return create_engine(url, pool_pre_ping=True)


def get_psycopg_conn(db):

    return psycopg2.connect(**db)


def get_bgm_production(engine, start, end):

    query = """

    SELECT
        ts,
        machinename,
        targetweight,
        actualweight

    FROM public.packingtable

    WHERE ts >= %(start)s
      AND ts <  %(end)s

    """

    df = pd.read_sql(
        query,
        engine,
        params={
            "start": start,
            "end": end
        }
    )

    if df.empty:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "machine_name": pd.Series(dtype="object"),
                "target_weight": pd.Series(dtype="float64"),
                "actual_weight": pd.Series(dtype="float64"),
            }
        )

    # Datatype cleanup
    df["ts"] = pd.to_datetime(
        df["ts"],
        errors="coerce"
    )

    df["machine_name"] = (
        df["machinename"]
        .astype(str)
        .str.strip()
    )

    df["targetweight"] = pd.to_numeric(
        df["targetweight"],
        errors="coerce"
    ).fillna(0)

    df["actualweight"] = pd.to_numeric(
        df["actualweight"],
        errors="coerce"
    ).fillna(0)

    # -------------------------------------------------
    # SOURCE DRIVEN
    # Keep every valid machine coming from packingtable
    # -------------------------------------------------

    df = df[
        df["ts"].notna()
        &
        df["machine_name"].notna()
        &
        (df["machine_name"] != "")
    ].copy()

    # DAY WISE
    df["ts"] = df["ts"].dt.floor("D")

    result = (
        df.groupby(
            ["ts", "machine_name"],
            as_index=False
        )
        .agg(
            target_weight=(
                "targetweight",
                "sum"
            ),
            actual_weight=(
                "actualweight",
                "sum"
            )
        )
    )

    # KG -> MT
    result["target_weight"] = (
        result["target_weight"] / 1000.0
    )

    result["actual_weight"] = (
        result["actual_weight"] / 1000.0
    )

    result["ts"] = pd.to_datetime(
        result["ts"]
    )

    del df

    gc.collect()

    return result

# ======================================
# BGM RUN HOURS
# ======================================


def get_bgm_run_hours(engine, start, end):
    

    query = """

    SELECT
        tagindex,
        ts,
        val

    FROM public.runfloattable

    WHERE tagindex IN (29,30,31,32,33,34)

      AND ts >= %(start)s
      AND ts <  %(end)s

    ORDER BY
        tagindex,
        ts

    """

    df = pd.read_sql(query, engine, params={"start": start, "end": end})

    if df.empty:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "machine_name": pd.Series(dtype="object"),
                "run_hour": pd.Series(dtype="float64"),
            }
        )

    # --------------------------------------
    # Tag -> Machine
    # --------------------------------------

    mapping = {29: "BAGGING_MACHINE_1", 30: "BAGGING_MACHINE_2", 31: "BAGGING_MACHINE_3", 32: "BAGGING_MACHINE_4",  33: "BAGGING_MACHINE_5", 34: "BAGGING_MACHINE_6"}

    df["machine_name"] = df["tagindex"].map(mapping)

    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")

    df["val"] = pd.to_numeric(df["val"], errors="coerce").fillna(0)

    df = df[df["ts"].notna()].copy()

    df.sort_values(["tagindex", "ts"], inplace=True)

    df["next_ts"] = df.groupby("tagindex")["ts"].shift(-1)

    df["gap_seconds"] = (df["next_ts"] - df["ts"]).dt.total_seconds()

    df["seconds"] = 0.0

    mask = (
        (df["val"] > 0)
        & (df["next_ts"].notna())
        & (df["gap_seconds"] > 0)
        & (df["gap_seconds"] <= 120)
    )

    df.loc[mask, "seconds"] = df.loc[mask, "gap_seconds"]


    df["ts"] = df["ts"].dt.floor("D")

    result = df.groupby(["ts", "machine_name"])["seconds"].sum().reset_index()

    result["run_hour"] = (result["seconds"] / 3600.0).round(2)

    result.drop(columns=["seconds"], inplace=True)

    del df

    gc.collect()

    return result


# ======================================
# PREPARE FINAL BGM DATA
# ======================================


def prepare_data(start, end):

    total_start = time.perf_counter()

    engine = get_engine(IRON_DB)

    t = time.perf_counter()

    production = get_bgm_production(engine, start, end)

    print(
        "Production:", round(time.perf_counter() - t, 2), "sec rows:", len(production)
    )


    t = time.perf_counter()

    run_hour = get_bgm_run_hours(engine, start, end)

    print("Run Hour:", round(time.perf_counter() - t, 2), "sec rows:", len(run_hour))

    engine.dispose()

    production["ts"] = pd.to_datetime(production["ts"])

    run_hour["ts"] = pd.to_datetime(run_hour["ts"])

    t = time.perf_counter()

    # df = production.merge(run_hour, on=["ts", "machine_name"], how="left")
    df = production.merge(
        run_hour,
        on=["ts", "machine_name"],
        how="outer"
    )

    df["target_weight"] = df["target_weight"].fillna(0)
    df["actual_weight"] = df["actual_weight"].fillna(0)
    df["run_hour"] = df["run_hour"].fillna(0)

    df["run_hour"] = df["run_hour"].fillna(0)

    df.sort_values(["ts", "machine_name"], inplace=True)

    df.reset_index(drop=True, inplace=True)

    print("Merge:", round(time.perf_counter() - t, 2), "sec")

    del production
    del run_hour

    gc.collect()

    print("Prepare total:", round(time.perf_counter() - total_start, 2), "sec")

    return df


# ======================================
# DELETE TARGET
# ======================================


def delete_target(start_date, end_date):

    start = time.perf_counter()

    conn = get_psycopg_conn(TARGET_DB)

    cur = conn.cursor()

    try:

        cur.execute(
            """
            CALL public.delete_sikar_bgm_data(%s,%s)
            """,
            (start_date, end_date),
        )

        conn.commit()

    except Exception:

        conn.rollback()

        raise

    finally:

        cur.close()

        conn.close()

    print("Delete:", round(time.perf_counter() - start, 2), "sec")


# ======================================
# INSERT COMPLETE 5-DAY DATA
# ======================================


def insert_data(df):

    start = time.perf_counter()

    if df.empty:

        print("No records to insert")

        return

    rows = df.to_dict(orient="records")

    payload = json.dumps(rows, default=str)

    conn = get_psycopg_conn(TARGET_DB)

    cur = conn.cursor()

    try:

        cur.execute(
            """
            CALL public.insert_sikar_bgm_data_jsonb(%s::jsonb)
            """,
            (payload,),
        )

        conn.commit()

    except Exception:

        conn.rollback()

        raise

    finally:

        cur.close()

        conn.close()

    print("Inserted:", len(df), "rows")

    print("Insert:", round(time.perf_counter() - start, 2), "sec")

    del rows
    del payload

    gc.collect()


# ======================================
# FULL LOAD
# 5 DAYS AT A TIME
# ======================================


def main_full():

    job_start = time.perf_counter()

    print("===== sikar BGM FULL LOAD START =====")

    start_date = datetime.strptime("2026-01-01 00:00:00", "%Y-%m-%d %H:%M:%S")

    end_date = datetime.now().replace(minute=0, second=0, microsecond=0)

    current = start_date

    while current < end_date:

        chunk_end = current + timedelta(days=5)

        if chunk_end > end_date:

            chunk_end = end_date

        print()
        print("Processing:", current, "to", chunk_end)

        try:

            start_str = current.strftime("%Y-%m-%d %H:%M:%S")

            end_str = chunk_end.strftime("%Y-%m-%d %H:%M:%S")

            df = prepare_data(start_str, end_str)

            print("Rows prepared:", len(df))

            delete_target(start_str, end_str)

            insert_data(df)

            del df

            gc.collect()

            print("5-day dataframe cleared")

            print("Sleeping 2 seconds...")

            time.sleep(2)

        except Exception as e:

            print("FAILED CHUNK:", current, chunk_end)

            raise e

        current = chunk_end

    print("===== sikar BGM FULL LOAD COMPLETED =====")

    print("Total time:", round(time.perf_counter() - job_start, 2), "sec")


# DAILY REFRESH


# def main_daily():

#     job_start = time.perf_counter()

#     print("===== sikar BGM DAILY REFRESH START =====")

#     now = datetime.now()

#     end_dt = now.replace(hour=0, minute=0, second=0, microsecond=0)

#     start_dt = end_dt - timedelta(days=1)

#     start_date = start_dt.strftime("%Y-%m-%d %H:%M:%S")

#     end_date = end_dt.strftime("%Y-%m-%d %H:%M:%S")

#     print("Window:", start_date, "to", end_date)

#     df = prepare_data(start_date, end_date)

#     print("Rows prepared:", len(df))

#     delete_target(start_date, end_date)

#     insert_data(df)

#     del df

#     gc.collect()

#     print("===== sikar BGM DAILY REFRESH COMPLETED =====")

#     print("Total time:", round(time.perf_counter() - job_start, 2), "sec")

def main_daily():
 
    job_start = time.perf_counter()
 
    print("===== DAILY REFRESH START =====")
 
    now = datetime.now()
 
    # Start from yesterday 00:00
    start_dt = (
        now.replace(hour=0, minute=0, second=0, microsecond=0)
        - timedelta(days=1)
    )
 
    # End at current time
    end_dt = now
 
    start_date = start_dt.strftime("%Y-%m-%d %H:%M:%S")
    end_date = end_dt.strftime("%Y-%m-%d %H:%M:%S")
 
    print("Window:", start_date, "to", end_date)
 
    df = prepare_data(start_date, end_date)
 
    print("Rows prepared:", len(df))
 
    delete_target(start_date, end_date)
 
    if not df.empty:
        insert_data(df)
 
    del df
    gc.collect()
 
    print("Daily DataFrame deleted")
 
    print("===== DAILY REFRESH COMPLETED =====")
 
    print(
        "Total time:",
        round(time.perf_counter() - job_start, 2),
        "sec"
    )


# ======================================
# MAIN
# ======================================

if __name__ == "__main__":

    # First historical load
    # main_full()

    # Scheduler
    main_daily()
