import os
import logging
import psycopg2
from psycopg2 import sql
from typing import List
from dataclasses import dataclass

# Configure logging
# logging.basicConfig(
#     level=logging.INFO,
#     format='%(asctime)s - %(levelname)s - %(message)s'
# )


@dataclass
class DBConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    @staticmethod
    def from_env() -> "DBConfig":
        return DBConfig(
            host=os.getenv("PG_HOST", "127.0.0.1"),
            port=int(os.getenv("PG_PORT", 5432)),
            dbname=os.getenv("PG_DBNAME", "ibg_jhika"),
            user=os.getenv("PG_USER", "postgres"),
            password=os.getenv("PG_PASSWORD", "Nmnv@12021976"),
        )


class PostgresProcedureExecutor:
    def __init__(self, config: DBConfig):
        self.config = config
        self.conn = self._connect()

    def _connect(self):
        print("Connecting to Database....")
        try:
            return psycopg2.connect(
                host=self.config.host,
                port=self.config.port,
                dbname=self.config.dbname,
                user=self.config.user,
                password=self.config.password,
            )
            print("Connection established.")
        except Exception as e:
            # logging.error(f"Database connection failed: {e}")
            print(f"Database connection failed: {e}")
            raise

    
    def fetch_stored_procedures(self) -> List[str]:

        print("\n[FETCH] Fetching Procedures...\n")
        try:
            return [
                'sp_append_bronze_batchqty',
                'sp_append_bronze_batchqty1',
                'sp_refresh_gd_jhk_sku_production_details'
            ]
        
        except Exception as e:
            # logging.error(f"Failed to fetch stored procedures: {e}")
            print(f"Failed to fetch stored procedures: {e}")
            return []
        
    def fetch_materialized_views(self) -> List[str]:

        print("\n[FETCH] Fetching Materialized Views...\n")
        try:
            return [
            # "public.mv_jhk_sku_production_details",
            "public.mv_jhk_sku_production_details1",
            # "public.jhk_bin_report",
            "public.mv_baggingmachine_util",
            "public.mv_baggingmachine_util_hourly",
            # "public.mv_jhika_batching_report",
            # "public.mv_jhika_batching_report1",
            "public.mv_jhika_batching_report2",
            # "public.mv_electricity_hourly"
        ]
        
        except Exception as e:
            # logging.error(f"Failed to fetch stored procedures: {e}")
            print(f"Failed to fetch stored procedures: {e}")
            return []

    def execute_procedure(self, proc_name: str):
        print(f"\n[EXECUTE] Calling {proc_name}() ...")
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    sql.SQL("CALL {}()").format(sql.Identifier(*proc_name.split(".")))
                )
                self.conn.commit()
                print(f"Executed: {proc_name}")
        except Exception as e:
            # logging.error(f"Execution failed for {proc_name}: {e}")
            print(f"Execution failed for {proc_name}: {e}")
            try:
                self.conn.rollback()
            except Exception:
                pass

    def execute_refresh_mv(self, mv):
        print("\n[EXECUTE] Executing mv refresh queries")
        
        try:
            with self.conn.cursor() as cur:
                schema, view = mv.split(".", 1)
                stmt = sql.SQL("REFRESH MATERIALIZED VIEW {}.{};").format(
                    sql.Identifier(schema),
                    sql.Identifier(view),
                )
                cur.execute(stmt)
                print(f"Refreshed materialized view: {mv}")

            # commit all at once
            self.conn.commit()
            print(f"Executed: {mv}")

        except Exception as e:
            print(f"Execution failed during mv refresh: {e}")
            try:
                self.conn.rollback()
                print("Rolled back mv refresh transaction.")
            except Exception:
                pass

    def close(self):
        if self.conn:
            print("\nClosing database connection...")
            self.conn.close()
            print("Connection closed.")

    def run_all(self):

        procedures = self.fetch_stored_procedures()
        
        for proc in procedures:
            # print(proc)
            self.execute_procedure(proc)
        
        mviews = self.fetch_materialized_views()
        
        for mv in mviews:
            # print(mv)
            self.execute_refresh_mv(mv)
        
        self.close()


if __name__ == "__main__":
    print("=== Procedure Refresh Script ===")
    config = DBConfig.from_env()
    executor = PostgresProcedureExecutor(config)
    executor.run_all()
