# import pandas as pd
# from sqlalchemy import create_engine, Table, MetaData, select, update
# from datetime import datetime, timedelta
# from sqlalchemy import select, func
# import json
# from urllib.parse import quote_plus
# from sqlalchemy import create_engine, text
# from recipe_stage_validator import (
#     parse_recipe_requirements,
#     evaluate_batch_against_recipe,
# )


# class BatchFlagSetter:

#     def __init__(
#         self,
#         engine,
#         batch_table_name,
#         stage,
#         processing_start_ts,
#     ):
#         self.engine = engine
#         self.metadata = MetaData()

#         self.batch_table_name = batch_table_name
#         self.stage = stage.upper()

#         if isinstance(processing_start_ts, str):
#             processing_start_ts = datetime.fromisoformat(processing_start_ts)

#         self.processing_start_ts = processing_start_ts

#         self.batch_table = Table(
#             batch_table_name, self.metadata, autoload_with=self.engine
#         )

#         # Avoid fetching the same SAP recipe repeatedly
#         # during one ETL execution.
#         self.recipe_cache = {}

#         if self.stage == "PB":
#             self.batch_header_view = "vw_jh_pb2t_batch_header"

#         elif self.stage == "SB":
#             self.batch_header_view = "vw_jh_sb2t_batch_header"

#         else:
#             raise ValueError(f"Unsupported stage: {self.stage}")

#     def check_newer_batches(
#         self,
#         conn,
#         current_batch_no,
#         current_batch_start,
#     ):

#         current_batch_no = int(current_batch_no)

#         if isinstance(
#             current_batch_start,
#             pd.Timestamp,
#         ):
#             current_batch_start = current_batch_start.to_pydatetime()

#         query = text(f"""
#             SELECT COUNT(*)

#             FROM public.{self.batch_header_view}

#             WHERE batch_start > :current_batch_start

#             AND batch_no <> :current_batch_no
#         """)

#         newer_count = (
#             conn.execute(
#                 query,
#                 {
#                     "current_batch_start": current_batch_start,
#                     "current_batch_no": current_batch_no,
#                 },
#             ).scalar()
#             or 0
#         )

#         newer_count = int(newer_count)

#         print(
#             f"  [INFO] Batch {current_batch_no} | "
#             f"Newer physical batches: {newer_count}"
#         )

#         return newer_count

#     def check_batch_time_difference(
#         self,
#         conn,
#         current_batch_no,
#     ):

#         # IMPORTANT:
#         # pandas groupby returns numpy.int64.
#         # psycopg2 expects native Python int.
#         current_batch_no = int(current_batch_no)

#         query = text(f"""
#             SELECT COALESCE(
#                 MAX(batchstarttime)
#                     < NOW() - INTERVAL '2 hours',
#                 FALSE
#             )
#             FROM public.{self.batch_table_name}
#             WHERE batchno = :batch_no
#         """)

#         result = conn.execute(query, {"batch_no": current_batch_no}).scalar()

#         print(
#             f"  [INFO] Batch No: {current_batch_no} | " f"Batch age > 2 hours: {result}"
#         )

#         return bool(result)

#     def get_recipe_json(self, recipename):

#         if recipename in self.recipe_cache:
#             return self.recipe_cache[recipename]

#         try:

#             host = "localhost"
#             port = 5432
#             database = "ibg_itachi"
#             user = "postgres"
#             # Keep your existing secure password/configuration here.
#             password = quote_plus("Nmnv@12021976")

#             engine = create_engine(
#                 f"postgresql+psycopg2://" f"{user}:{password}@{host}:{port}/{database}"
#             )

#             query = text("""
#                 SELECT recipe
#                 FROM public.from_sap_string_recipe
#                 WHERE plant_name = :plant_name
#                 AND recipe_name = :recipe_name
#                 LIMIT 1
#             """)

#             with engine.connect() as conn:

#                 result = conn.execute(
#                     query,
#                     {
#                         "plant_name": "N505",
#                         "recipe_name": recipename,
#                     },
#                 ).fetchone()

#             if result is None:

#                 print(f"  [ERROR] Recipe '{recipename}' " f"not found for N505.")

#                 self.recipe_cache[recipename] = None

#                 return None

#             recipe_json = result[0]

#             if isinstance(recipe_json, str):
#                 recipe_json = json.loads(recipe_json)

#             self.recipe_cache[recipename] = recipe_json

#             return recipe_json

#         except Exception as e:

#             print(f"  [ERROR] Recipe retrieval failed: {e}")

#             return None

#         finally:

#             if "engine" in locals():
#                 engine.dispose()

#     def update_flags(self):

#         with self.engine.begin() as conn:

#             # ========================================================
#             # LOAD ALL CURRENT FLAG-0 ROWS
#             # ========================================================

#             # query = (
#             #     select(self.batch_table)
#             #     .where(self.batch_table.c.t_flag == 0)
#             #     .order_by(
#             #         self.batch_table.c.batchstarttime.asc(),
#             #         self.batch_table.c.batchno.asc(),
#             #     )
#             # )

#             # df = pd.read_sql(query, conn)

#             query = text(f"""
#                 SELECT b.*

#                 FROM public.{self.batch_table_name} b

#                 JOIN public.{self.batch_header_view} h
#                 ON h.batch_no = b.batchno
#                 AND h.recipe_name = b.recipe

#                 WHERE b.t_flag = 0

#                 AND h.batch_start >= :processing_start_ts

#                 ORDER BY
#                     h.batch_start,
#                     b.batchno,
#                     b.batchstarttime,
#                     b.srcpk
#             """)

#             df = pd.read_sql(
#                 query, conn, params={"processing_start_ts": self.processing_start_ts}
#             )

#             if df.empty:

#                 print(f"  [INFO] No pending {self.stage} " f"batches to process.")

#                 return

#             # --------------------------------------------------------
#             # IMPORTANT:
#             # update source rows by srcpk, not only batchno.
#             # --------------------------------------------------------

#             to_update_srcpks = []

#             # Keep chronological order from DataFrame.
#             groups = df.groupby(
#                 ["batchno", "recipe"],
#                 sort=False,
#                 dropna=False,
#             )

#             for (
#                 batch_no,
#                 recipe_name,
#             ), batch_rows in groups:

#                 batch_start = batch_rows["batchstarttime"].min()

#                 print(
#                     "\n"
#                     f"[INFO] {self.stage} Batch={batch_no} | "
#                     f"Recipe={recipe_name}"
#                 )

#                 # ====================================================
#                 # 1. LOAD SAP RECIPE
#                 # ====================================================

#                 recipe_json = self.get_recipe_json(recipe_name)

#                 # ----------------------------------------------------
#                 # Missing recipe is now a HARD HOLD.
#                 #
#                 # We cannot create a valid combined SAP posting
#                 # without the recipe definition.
#                 # ----------------------------------------------------

#                 if not recipe_json:

#                     print(
#                         "  [INFO] SAP recipe not found. "
#                         "Checking whether 10 newer batches have completed..."
#                     )

#                     if (
#                         self.check_newer_batches(
#                             conn,
#                             batch_no,
#                             batch_start,
#                         )
#                         >= 10
#                     ):

#                         print(
#                             "  [WARNING] Allowing batch because "
#                             "10 newer physical batches exist."
#                         )

#                         to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                         continue

#                     elif self.check_batch_time_difference(
#                         conn,
#                         batch_no,
#                     ):

#                         print(
#                             "  [WARNING] Allowing batch because "
#                             "it is older than 2 hours."
#                         )

#                         to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                         continue

#                     else:

#                         print(
#                             f"  [WAIT] Batch {batch_no} "
#                             "is still waiting for recipe / fallback condition."
#                         )

#                         break

#                 # ====================================================
#                 # 2. BUILD CORRECT STAGE REQUIREMENTS
#                 # ====================================================

#                 requirements = parse_recipe_requirements(
#                     recipe_json,
#                     self.stage,
#                 )

#                 if not requirements:

#                     print(
#                         f"  [HOLD] No valid {self.stage} "
#                         f"requirements found in recipe."
#                     )

#                     break

#                 # ====================================================
#                 # 3. EVALUATE ONLY RELEVANT STAGE MATERIALS
#                 # ====================================================

#                 validation = evaluate_batch_against_recipe(
#                     batch_rows,
#                     requirements,
#                     tolerance=0.995,
#                 )

#                 print(
#                     "  [INFO] Required PLC logical items: "
#                     f"{validation['plc_requirement_count']}"
#                 )

#                 print(
#                     "  [INFO] Expected relevant PLC Qty: "
#                     f"{validation['expected_plc_qty']}"
#                 )

#                 print(
#                     "  [INFO] Actual relevant PLC Qty: "
#                     f"{validation['actual_plc_qty']}"
#                 )

#                 if validation["missing_requirements"]:

#                     print("  [INFO] Missing logical requirements:")

#                     for missing in validation["missing_requirements"]:

#                         print(
#                             "       "
#                             f"{missing['logical_key']} | "
#                             f"accepted silos="
#                             f"{missing['accepted_silos']}"
#                         )

#                 # ====================================================
#                 # 4. REQUIRED MATERIALS NOT COMPLETE
#                 # ====================================================

#                 if not validation["materials_complete"]:

#                     print("  [INFO] Required stage materials " "are incomplete.")

#                     if (
#                         self.check_newer_batches(
#                             conn,
#                             batch_no,
#                             batch_start,
#                         )
#                         >= 10
#                     ):

#                         print(
#                             "  [WARNING] Allowing batch because "
#                             "10 newer physical batches exist."
#                         )

#                         to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                         continue

#                     elif self.check_batch_time_difference(
#                         conn,
#                         batch_no,
#                     ):

#                         print(
#                             "  [WARNING] Allowing batch because "
#                             "it is older than 2 hours."
#                         )

#                         to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                         continue

#                     else:

#                         print(f"  [WAIT] Batch {batch_no} " f"is still incomplete.")

#                         break

#                 # ====================================================
#                 # 5. ALL TS VALUES PRESENT
#                 # ====================================================

#                 if batch_rows["ts"].notnull().all():

#                     print(
#                         "  [INFO] All TS values present. "
#                         "Batch is individually ready."
#                     )

#                     to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                     continue

#                 # ====================================================
#                 # 6. RELEVANT RECIPE QUANTITY COMPLETE
#                 #
#                 # Extra bins such as recycle do NOT help this check.
#                 # Manual recipe data is NOT included.
#                 # ====================================================

#                 if validation["quantity_complete"]:

#                     print("  [INFO] Relevant stage quantity " "meets 99.5% tolerance.")

#                     to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                     continue

#                 # ====================================================
#                 # 7. TEN NEWER PHYSICAL BATCHES
#                 # ====================================================

#                 if (
#                     self.check_newer_batches(
#                         conn,
#                         batch_no,
#                         batch_start,
#                     )
#                     >= 10
#                 ):

#                     print(
#                         "  [WARNING] Allowing batch because "
#                         "10 newer physical batches exist."
#                     )

#                     to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                     continue

#                 # ====================================================
#                 # 8. TWO-HOUR FALLBACK
#                 # ====================================================

#                 if self.check_batch_time_difference(
#                     conn,
#                     batch_no,
#                 ):

#                     print(
#                         "  [WARNING] Allowing batch because "
#                         "it is older than 2 hours."
#                     )

#                     to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                     continue

#                 # ====================================================
#                 # 9. HOLD THIS BATCH AND EVERYTHING AFTER IT
#                 # ====================================================

#                 print(
#                     f"  [WAIT] Batch {batch_no} " "is not ready. Holding newer batches."
#                 )

#                 break

#             # ========================================================
#             # SET t_flag = 1
#             # ========================================================

#             if to_update_srcpks:

#                 stmt = (
#                     update(self.batch_table)
#                     .where(self.batch_table.c.srcpk.in_(to_update_srcpks))
#                     .where(self.batch_table.c.t_flag == 0)
#                     .values(t_flag=1)
#                 )

#                 conn.execute(stmt)

#                 print(
#                     f"  [INFO] Updated t_flag=1 for "
#                     f"{len(to_update_srcpks)} source row(s)."
#                 )

#             else:

#                 print("  [INFO] No batches became " "individually ready.")




import pandas as pd
from sqlalchemy import Table, MetaData, update, text
from datetime import datetime
import json
from urllib.parse import quote_plus
from sqlalchemy import create_engine

from recipe_stage_validator import (
    parse_recipe_requirements,
    evaluate_batch_against_recipe,
)


class BatchFlagSetter:

    def __init__(
        self,
        engine,
        batch_table_name,
        stage,
        processing_start_ts,
    ):

        self.engine = engine
        self.metadata = MetaData()

        self.batch_table_name = batch_table_name
        self.stage = stage.upper()

        if isinstance(processing_start_ts, str):
            processing_start_ts = datetime.fromisoformat(
                processing_start_ts
            )

        self.processing_start_ts = processing_start_ts

        self.batch_table = Table(
            batch_table_name,
            self.metadata,
            autoload_with=self.engine,
        )

        # --------------------------------------------------------
        # Cache SAP recipes during one execution
        # --------------------------------------------------------

        self.recipe_cache = {}

        # --------------------------------------------------------
        # Stage-specific batch header view
        # --------------------------------------------------------

        if self.stage == "PB":

            self.batch_header_view = (
                "vw_jh_pb2t_batch_header"
            )

        elif self.stage == "SB":

            self.batch_header_view = (
                "vw_jh_sb2t_batch_header"
            )

        else:

            raise ValueError(
                f"Unsupported stage: {self.stage}"
            )

    # ============================================================
    # CHECK 10 NEWER PHYSICAL BATCHES
    # ============================================================

    def check_newer_batches(
        self,
        conn,
        current_batch_no,
        current_batch_start,
    ):

        current_batch_no = int(current_batch_no)

        if isinstance(
            current_batch_start,
            pd.Timestamp,
        ):

            current_batch_start = (
                current_batch_start.to_pydatetime()
            )

        query = text(
            f"""
            SELECT COUNT(*)

            FROM public.{self.batch_header_view}

            WHERE batch_start > :current_batch_start

              AND batch_no <> :current_batch_no
            """
        )

        newer_count = (
            conn.execute(
                query,
                {
                    "current_batch_start":
                        current_batch_start,

                    "current_batch_no":
                        current_batch_no,
                },
            ).scalar()
            or 0
        )

        newer_count = int(newer_count)

        print(
            f"  [INFO] Batch {current_batch_no} | "
            f"Newer physical batches: {newer_count}"
        )

        return newer_count

    # ============================================================
    # CHECK BATCH AGE
    # ============================================================

    def check_batch_time_difference(
        self,
        conn,
        current_batch_no,
    ):

        current_batch_no = int(
            current_batch_no
        )

        query = text(
            f"""
            SELECT COALESCE(
                MAX(batchstarttime)
                    < NOW() - INTERVAL '2 hours',
                FALSE
            )

            FROM public.{self.batch_table_name}

            WHERE batchno = :batch_no
            """
        )

        result = conn.execute(
            query,
            {
                "batch_no": current_batch_no
            },
        ).scalar()

        print(
            f"  [INFO] Batch No: {current_batch_no} | "
            f"Batch age > 2 hours: {result}"
        )

        return bool(result)

    # ============================================================
    # GET SAP RECIPE
    #
    # IMPORTANT:
    #
    # SAP recipe is OPTIONAL for flag setting.
    #
    # If recipe is unavailable, this method returns None.
    # The caller will use the 10-batch / 2-hour fallback.
    # ============================================================

    def get_recipe_json(
        self,
        recipename,
    ):

        # --------------------------------------------------------
        # Empty recipe name
        # --------------------------------------------------------

        if not recipename:

            print(
                "  [WARNING] Recipe name is empty."
            )

            return None

        recipename = str(
            recipename
        ).strip()

        # --------------------------------------------------------
        # Cache
        # --------------------------------------------------------

        if recipename in self.recipe_cache:

            return self.recipe_cache[
                recipename
            ]

        engine = None

        try:

            host = "localhost"
            port = 5432
            database = "ibg_itachi"
            user = "postgres"

            # Keep your existing secure password/configuration.
            password = quote_plus(
                "Nmnv@12021976"
            )

            engine = create_engine(
                f"postgresql+psycopg2://"
                f"{user}:{password}"
                f"@{host}:{port}/{database}"
            )

            query = text(
                """
                SELECT recipe

                FROM public.from_sap_string_recipe

                WHERE plant_name = :plant_name

                  AND recipe_name = :recipe_name

                LIMIT 1
                """
            )

            with engine.connect() as conn:

                result = conn.execute(
                    query,
                    {
                        "plant_name": "N505",
                        "recipe_name": recipename,
                    },
                ).fetchone()

            if result is None:

                print(
                    f"  [WARNING] SAP recipe "
                    f"'{recipename}' not found."
                )

                print(
                    "  [INFO] PLC data will be handled "
                    "using fallback rules."
                )

                self.recipe_cache[
                    recipename
                ] = None

                return None

            recipe_json = result[0]

            if isinstance(
                recipe_json,
                str,
            ):

                recipe_json = json.loads(
                    recipe_json
                )

            self.recipe_cache[
                recipename
            ] = recipe_json

            return recipe_json

        except Exception as e:

            print(
                f"  [WARNING] SAP recipe retrieval "
                f"failed for '{recipename}': {e}"
            )

            print(
                "  [INFO] PLC data will be handled "
                "using fallback rules."
            )

            self.recipe_cache[
                recipename
            ] = None

            return None

        finally:

            if engine:

                engine.dispose()

    # ============================================================
    # FALLBACK CHECK
    #
    # This is the important part.
    #
    # Used when:
    #
    # 1. SAP recipe does not exist
    # 2. Recipe exists but no valid stage requirements exist
    #
    # Rules:
    #
    #   10 newer batches -> release
    #   OR
    #   older than 2 hours -> release
    #   otherwise -> HOLD
    #
    # Returns:
    #
    #   True  = batch should become t_flag=1
    #   False = batch must remain t_flag=0
    # ============================================================

    def fallback_release_check(
        self,
        conn,
        batch_no,
        batch_start,
    ):

        print(
            "  [FALLBACK] Checking PLC batch "
            "release conditions..."
        )

        # --------------------------------------------------------
        # Condition 1
        # --------------------------------------------------------

        newer_count = self.check_newer_batches(
            conn,
            batch_no,
            batch_start,
        )

        if newer_count >= 10:

            print(
                "  [FALLBACK] Releasing batch because "
                "10 newer physical batches exist."
            )

            return True

        # --------------------------------------------------------
        # Condition 2
        # --------------------------------------------------------

        if self.check_batch_time_difference(
            conn,
            batch_no,
        ):

            print(
                "  [FALLBACK] Releasing batch because "
                "batch is older than 2 hours."
            )

            return True

        # --------------------------------------------------------
        # Hold
        # --------------------------------------------------------

        print(
            f"  [WAIT] Batch {batch_no} does not "
            f"meet fallback release conditions."
        )

        return False

    # ============================================================
    # UPDATE FLAGS
    # ============================================================

    def update_flags(self):

        with self.engine.begin() as conn:

            # ====================================================
            # LOAD CURRENT FLAG-0 ROWS
            # ====================================================

            query = text(
                f"""
                SELECT b.*

                FROM public.{self.batch_table_name} b

                JOIN public.{self.batch_header_view} h

                  ON h.batch_no = b.batchno

                 AND h.recipe_name = b.recipename

                WHERE b.t_flag = 0

                  AND h.batch_start >= :processing_start_ts

                ORDER BY
                    h.batch_start,
                    b.batchno,
                    b.batchstarttime,
                    b.srcpk
                """
            )

            df = pd.read_sql(
                query,
                conn,
                params={
                    "processing_start_ts":
                        self.processing_start_ts
                },
            )

            if df.empty:

                print(
                    f"  [INFO] No pending "
                    f"{self.stage} batches to process."
                )

                return

            # ====================================================
            # SOURCE ROWS TO UPDATE
            #
            # IMPORTANT:
            #
            # Update by srcpk, not batchno.
            # ====================================================

            to_update_srcpks = []

            # ====================================================
            # GROUP BY PHYSICAL BATCH + RECIPE
            # ====================================================

            groups = df.groupby(
                [
                    "batchno",
                    "recipename",
                ],
                sort=False,
                dropna=False,
            )

            for (
                batch_no,
                recipe_name,
            ), batch_rows in groups:

                # ------------------------------------------------
                # Normalize batch number
                # ------------------------------------------------

                batch_no = int(
                    batch_no
                )

                # ------------------------------------------------
                # Batch start
                # ------------------------------------------------

                batch_start = (
                    batch_rows[
                        "batchstarttime"
                    ].min()
                )

                # ------------------------------------------------
                # Recipe name
                # ------------------------------------------------

                if pd.isna(
                    recipe_name
                ):

                    recipe_name = ""

                else:

                    recipe_name = str(
                        recipe_name
                    ).strip()

                print()
                print(
                    "================================================"
                )

                print(
                    f"[INFO] {self.stage} Batch = "
                    f"{batch_no}"
                )

                print(
                    f"[INFO] Recipe = "
                    f"{recipe_name}"
                )

                print(
                    f"[INFO] PLC Rows = "
                    f"{len(batch_rows)}"
                )

                plc_qty = pd.to_numeric(
                    batch_rows["val"],
                    errors="coerce",
                ).fillna(0).sum()

                print(
                    f"[INFO] PLC Qty = {plc_qty}"
                )

                print(
                    "================================================"
                )

                # =================================================
                # 1. LOAD SAP RECIPE
                # =================================================

                recipe_json = self.get_recipe_json(
                    recipe_name
                )

                # =================================================
                # RECIPE NOT AVAILABLE
                #
                # IMPORTANT:
                #
                # DO NOT BREAK.
                #
                # PLC batch can still be released through:
                #
                #   10 newer batches
                #   OR
                #   2-hour fallback
                #
                # This preserves old behavior.
                # =================================================

                if not recipe_json:

                    print(
                        "  [INFO] SAP formula unavailable."
                    )

                    print(
                        "  [INFO] SAP formula is NOT "
                        "required for PLC fallback."
                    )

                    if self.fallback_release_check(
                        conn,
                        batch_no,
                        batch_start,
                    ):

                        to_update_srcpks.extend(
                            batch_rows[
                                "srcpk"
                            ].tolist()
                        )

                        continue

                    print(
                        f"  [WAIT] Holding batch {batch_no}."
                    )

                    # --------------------------------------------
                    # Preserve chronological blocking behavior.
                    # --------------------------------------------

                    break

                # =================================================
                # 2. BUILD STAGE REQUIREMENTS
                # =================================================

                requirements = (
                    parse_recipe_requirements(
                        recipe_json,
                        self.stage,
                    )
                )

                # =================================================
                # RECIPE EXISTS BUT NO VALID REQUIREMENTS
                #
                # Again:
                #
                # DO NOT BREAK IMMEDIATELY.
                #
                # Use the same fallback behavior.
                # =================================================

                if not requirements:

                    print(
                        f"  [WARNING] Recipe exists but "
                        f"no valid {self.stage} requirements "
                        f"were found."
                    )

                    print(
                        "  [INFO] Falling back to PLC "
                        "release rules."
                    )

                    if self.fallback_release_check(
                        conn,
                        batch_no,
                        batch_start,
                    ):

                        to_update_srcpks.extend(
                            batch_rows[
                                "srcpk"
                            ].tolist()
                        )

                        continue

                    print(
                        f"  [WAIT] Holding batch {batch_no}."
                    )

                    break

                # =================================================
                # 3. VALIDATE PLC DATA AGAINST RECIPE
                # =================================================

                validation = (
                    evaluate_batch_against_recipe(
                        batch_rows,
                        requirements,
                        tolerance=0.995,
                    )
                )

                print(
                    "  [INFO] Required PLC logical "
                    "items: "
                    f"{validation['plc_requirement_count']}"
                )

                print(
                    "  [INFO] Expected relevant PLC "
                    "Qty: "
                    f"{validation['expected_plc_qty']}"
                )

                print(
                    "  [INFO] Actual relevant PLC "
                    "Qty: "
                    f"{validation['actual_plc_qty']}"
                )

                print(
                    "  [INFO] Quantity threshold: "
                    f"{validation['qty_threshold']}"
                )

                # =================================================
                # MISSING REQUIREMENTS
                # =================================================

                if validation[
                    "missing_requirements"
                ]:

                    print(
                        "  [INFO] Missing logical "
                        "requirements:"
                    )

                    for missing in (
                        validation[
                            "missing_requirements"
                        ]
                    ):

                        print(
                            "       "
                            f"{missing['logical_key']} "
                            f"| accepted silos="
                            f"{missing['accepted_silos']}"
                        )

                # =================================================
                # 4. MATERIALS INCOMPLETE
                # =================================================

                if not validation[
                    "materials_complete"
                ]:

                    print(
                        "  [INFO] Required stage "
                        "materials are incomplete."
                    )

                    # ------------------------------------------------
                    # 10 newer batches
                    # ------------------------------------------------

                    if (
                        self.check_newer_batches(
                            conn,
                            batch_no,
                            batch_start,
                        )
                        >= 10
                    ):

                        print(
                            "  [WARNING] Allowing batch "
                            "because 10 newer physical "
                            "batches exist."
                        )

                        to_update_srcpks.extend(
                            batch_rows[
                                "srcpk"
                            ].tolist()
                        )

                        continue

                    # ------------------------------------------------
                    # 2-hour fallback
                    # ------------------------------------------------

                    elif self.check_batch_time_difference(
                        conn,
                        batch_no,
                    ):

                        print(
                            "  [WARNING] Allowing batch "
                            "because it is older than "
                            "2 hours."
                        )

                        to_update_srcpks.extend(
                            batch_rows[
                                "srcpk"
                            ].tolist()
                        )

                        continue

                    # ------------------------------------------------
                    # Hold
                    # ------------------------------------------------

                    else:

                        print(
                            f"  [WAIT] Batch {batch_no} "
                            f"is still incomplete."
                        )

                        break

                # =================================================
                # 5. ALL TS VALUES PRESENT
                # =================================================

                if batch_rows[
                    "ts"
                ].notnull().all():

                    print(
                        "  [INFO] All TS values are "
                        "present."
                    )

                    print(
                        "  [INFO] Batch is individually "
                        "ready."
                    )

                    to_update_srcpks.extend(
                        batch_rows[
                            "srcpk"
                        ].tolist()
                    )

                    continue

                # =================================================
                # 6. RELEVANT QUANTITY COMPLETE
                # =================================================

                if validation[
                    "quantity_complete"
                ]:

                    print(
                        "  [INFO] Relevant stage "
                        "quantity meets 99.5% "
                        "tolerance."
                    )

                    to_update_srcpks.extend(
                        batch_rows[
                            "srcpk"
                        ].tolist()
                    )

                    continue

                # =================================================
                # 7. TEN NEWER PHYSICAL BATCHES
                # =================================================

                if (
                    self.check_newer_batches(
                        conn,
                        batch_no,
                        batch_start,
                    )
                    >= 10
                ):

                    print(
                        "  [WARNING] Allowing batch "
                        "because 10 newer physical "
                        "batches exist."
                    )

                    to_update_srcpks.extend(
                        batch_rows[
                            "srcpk"
                        ].tolist()
                    )

                    continue

                # =================================================
                # 8. TWO-HOUR FALLBACK
                # =================================================

                if self.check_batch_time_difference(
                    conn,
                    batch_no,
                ):

                    print(
                        "  [WARNING] Allowing batch "
                        "because it is older than "
                        "2 hours."
                    )

                    to_update_srcpks.extend(
                        batch_rows[
                            "srcpk"
                        ].tolist()
                    )

                    continue

                # =================================================
                # 9. HOLD
                # =================================================

                print(
                    f"  [WAIT] Batch {batch_no} "
                    f"is not ready."
                )

                print(
                    "  [WAIT] Holding newer batches."
                )

                break

            # ====================================================
            # UPDATE FLAG
            # ====================================================

            if to_update_srcpks:

                stmt = (
                    update(
                        self.batch_table
                    )
                    .where(
                        self.batch_table.c.srcpk.in_(
                            to_update_srcpks
                        )
                    )
                    .where(
                        self.batch_table.c.t_flag == 0
                    )
                    .values(
                        t_flag=1
                    )
                )

                result = conn.execute(
                    stmt
                )

                print()
                print(
                    "================================================"
                )

                print(
                    f"  [SUCCESS] Updated "
                    f"t_flag=1 for "
                    f"{result.rowcount} "
                    f"source row(s)."
                )

                print(
                    "================================================"
                )

            else:

                print()
                print(
                    "  [INFO] No batches became "
                    "individually ready."
                )
                