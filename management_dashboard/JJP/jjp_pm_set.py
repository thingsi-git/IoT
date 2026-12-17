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
    "database": "ibg_jjp",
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


# ======================================
# PELLET PRODUCTION
# ======================================


def get_pellet_production(engine, start, end):

    query = f"""
    SELECT
        tagindex,
        ts,
        val::numeric AS value

    FROM public.totalizer_floattable

    WHERE tagindex IN (3,4)

      AND ts >= '{start}'::timestamp - interval '2 minute'

      AND ts < '{end}'

    ORDER BY
        tagindex,
        ts
    """

    df = pd.read_sql(query, engine)

    if df.empty:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "machine_name": pd.Series(dtype="object"),
                "val": pd.Series(dtype="float64"),
            }
        )

    mapping = {3: "Pellet mill - 1", 4: "Pellet mill - 2"}

    df["machine_name"] = df["tagindex"].map(mapping)

    df["ts"] = pd.to_datetime(df["ts"])

    # Same as date_trunc('minute', ts)

    df["minute"] = df["ts"].dt.floor("min")

    # Same as MAX(val) per minute

    df = df.groupby(["minute", "tagindex", "machine_name"])["value"].max().reset_index()

    # Same as LAG()

    df["delta"] = df.groupby("tagindex")["value"].diff()

    # Remove 2-minute buffer AFTER diff calculation

    df = df[df["minute"] >= pd.Timestamp(start)]

    # Production validation

    df["valid_delta"] = 0.0

    # mask = df["delta"] > 0
    mask = (
    (df["delta"] > 0)
    &
    (df["delta"] <= 50)
)

    df.loc[mask, "valid_delta"] = df.loc[mask, "delta"]

    # df["valid_delta"] = 0.0

    # df["max_delta"] = df["machine_name"].map({
    # "Pellet mill - 1": (30 / 60) * 2,
    # "Pellet mill - 2": (30 / 60) * 2,
    #     })

    # mask = (
    # (df["delta"] > 0)
    # &
    # (df["delta"] <= df["max_delta"])
    # )

    # df.loc[mask, "valid_delta"] = df.loc[mask, "delta"]

    # Day-wise production

    result = (
        df.assign(ts=df["minute"].dt.floor("D"))
        .groupby(["ts", "machine_name"])["valid_delta"]
        .sum()
        .reset_index()
    )

    result.rename(columns={"valid_delta": "val"}, inplace=True)

    if result.empty:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "machine_name": pd.Series(dtype="object"),
                "val": pd.Series(dtype="float64"),
            }
        )

    result["ts"] = pd.to_datetime(result["ts"])

    return result


# ======================================
# PELLET RUN HOURS
# ======================================


def get_pellet_run_hours(engine, start, end):

    query = f"""
    SELECT
        tagindex,
        ts,
        val::numeric AS value

    FROM public.runfloattable

    WHERE tagindex IN (7,8)

      AND ts >= '{start}'

      AND ts < '{end}'::timestamp + interval '2 minute'

    ORDER BY
        tagindex,
        ts
    """

    df = pd.read_sql(query, engine)

    if df.empty:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "machine_name": pd.Series(dtype="object"),
                "run_hour": pd.Series(dtype="float64"),
            }
        )

    mapping = {7: "Pellet mill - 1", 8: "Pellet mill - 2"}

    df["machine_name"] = df["tagindex"].map(mapping)

    df["ts"] = pd.to_datetime(df["ts"])

    df = df.sort_values(["tagindex", "ts"])

    # Same as LEAD(ts)

    df["next_ts"] = df.groupby("tagindex")["ts"].shift(-1)

    # Calculate gap

    df["gap_seconds"] = (df["next_ts"] - df["ts"]).dt.total_seconds()

    # Remove future buffer AFTER LEAD calculation

    df = df[df["ts"] < pd.Timestamp(end)]

    df["seconds"] = 0.0

    mask = (
        (df["value"] > 0)
        & (df["next_ts"].notna())
        & (df["gap_seconds"] > 0)
        & (df["gap_seconds"] <= 120)
    )

    df.loc[mask, "seconds"] = df.loc[mask, "gap_seconds"]

    # Day-wise run hours

    result = (
        df.groupby([df["ts"].dt.floor("D"), "machine_name"])["seconds"]
        .sum()
        .reset_index()
    )

    result["run_hour"] = (result["seconds"] / 3600.0).round(2)

    result.drop(columns=["seconds"], inplace=True)

    if result.empty:

        return pd.DataFrame(
            {
                "ts": pd.Series(dtype="datetime64[ns]"),
                "machine_name": pd.Series(dtype="object"),
                "run_hour": pd.Series(dtype="float64"),
            }
        )

    result["ts"] = pd.to_datetime(result["ts"])

    return result


# ======================================
# PREPARE DATA
# ======================================


def prepare_data(start, end):

    total_start = time.perf_counter()

    engine = get_engine(IRON_DB)

    t = time.perf_counter()

    production = get_pellet_production(engine, start, end)

    print(
        "Production:", round(time.perf_counter() - t, 2), "sec rows:", len(production)
    )

    t = time.perf_counter()

    run_hour = get_pellet_run_hours(engine, start, end)

    print("Run Hour:", round(time.perf_counter() - t, 2), "sec rows:", len(run_hour))

    engine.dispose()

    # Timestamp datatype safety

    production["ts"] = pd.to_datetime(production["ts"])

    run_hour["ts"] = pd.to_datetime(run_hour["ts"])

    t = time.perf_counter()

    df = production.merge(
        run_hour,
        on=["ts", "machine_name"],
        how="outer"
    )

    df["val"] = df["val"].fillna(0)

    df["run_hour"] = df["run_hour"].fillna(0)

    df.sort_values(
        ["ts", "machine_name"],
        inplace=True
    )

    print("Merge:", round(time.perf_counter() - t, 2), "sec")

    print("Prepare total:", round(time.perf_counter() - total_start, 2), "sec")

    return df


# ======================================
# DELETE TARGET RANGE
# ======================================


def delete_target(start_date, end_date):

    start = time.perf_counter()

    conn = get_psycopg_conn(TARGET_DB)

    cur = conn.cursor()

    cur.execute(
        """
        CALL public.delete_jjp_pelletmill_data(%s,%s)
        """,
        (start_date, end_date),
    )

    conn.commit()

    cur.close()

    conn.close()

    print("Delete:", round(time.perf_counter() - start, 2), "sec")


# ======================================
# INSERT
# ======================================


def insert_chunks(df):

    start = time.perf_counter()

    conn = get_psycopg_conn(TARGET_DB)

    cur = conn.cursor()

    rows = df.to_dict(orient="records")

    chunk_size = 5000

    total = len(rows)

    for i in range(0, total, chunk_size):

        payload = json.dumps(rows[i : i + chunk_size], default=str)

        cur.execute(
            """
            CALL public.insert_jjp_pelletmill_data_jsonb(%s::jsonb)
            """,
            (payload,),
        )

        conn.commit()

        print("Inserted:", min(i + chunk_size, total), "/", total)

    cur.close()

    conn.close()

    print("Insert:", round(time.perf_counter() - start, 2), "sec")


# ======================================
# FULL REFRESH
# 5-DAY CHUNKS
# ======================================


def main_full():

    job_start = time.perf_counter()

    print("===== FULL LOAD START =====")

    start_date = datetime.strptime("2026-01-01 00:00:00", "%Y-%m-%d %H:%M:%S")

    end_date = datetime.now().replace(minute=0, second=0, microsecond=0)

    current = start_date

    while current < end_date:

        chunk_end = current + timedelta(days=5)

        if chunk_end > end_date:
            chunk_end = end_date

        start_str = current.strftime("%Y-%m-%d %H:%M:%S")

        end_str = chunk_end.strftime("%Y-%m-%d %H:%M:%S")

        print("\nProcessing:", start_str, "to", end_str)

        try:

            df = prepare_data(start_str, end_str)

            print("Rows prepared:", len(df))

            # Always delete this chunk
            # even if source returns no rows

            delete_target(start_str, end_str)

            if not df.empty:

                insert_chunks(df)

            del df

            gc.collect()

            print("Chunk completed. Sleeping 1 second...")

            time.sleep(1)

        except Exception as e:

            print("FAILED CHUNK:", start_str, end_str)

            raise

        current = chunk_end

    print("===== FULL LOAD COMPLETED =====")

    print("Total time:", round(time.perf_counter() - job_start, 2), "sec")


# ======================================
# DAILY REFRESH
# ======================================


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
        insert_chunks(df)
 
    del df
    gc.collect()
 
    print("Daily DataFrame deleted")
 
    print("===== DAILY REFRESH COMPLETED =====")
 
    print(
        "Total time:",
        round(time.perf_counter() - job_start, 2),
        "sec"
    )


if __name__ == "__main__":

    # Historical load
    # main_full()

    # Scheduler
    main_daily()
