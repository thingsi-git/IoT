# import pandas as pd

# from sqlalchemy import (
#     MetaData,
#     Table,
#     update,
#     text,
# )

# from datetime import datetime
# import json
# from urllib.parse import quote_plus
# from sqlalchemy import create_engine

# from recipe_stage_validator import (
#     parse_recipe_requirements,
#     evaluate_batch_against_recipe,
# )


# class BatchFlagSetter:

#     def __init__(self, engine, batch_table_name, stage, processing_start_ts,):
#         self.engine = engine
#         self.metadata = MetaData()

#         self.batch_table_name = batch_table_name
#         self.stage = stage.upper()

#         if isinstance(processing_start_ts, str):
#             processing_start_ts = datetime.fromisoformat(processing_start_ts)

#         self.processing_start_ts = processing_start_ts

#         self.batch_table = Table(
#             batch_table_name,
#             self.metadata,
#             autoload_with=self.engine,
#         )

#         # --------------------------------------------------------
#         # Cache SAP recipes during one ETL execution.
#         # --------------------------------------------------------

#         self.recipe_cache = {}

#         # --------------------------------------------------------
#         # 6T-specific batch header views
#         # --------------------------------------------------------

#         if self.stage == "PB6":

#             self.batch_header_view = "vw_jh_pb6t_batch_header"

#         elif self.stage == "SB6":

#             self.batch_header_view = "vw_jh_sb6t_batch_header"

#         else:

#             raise ValueError(f"Unsupported 6T stage: {self.stage}")

#     # ============================================================
#     # CHECK NEWER PHYSICAL BATCHES
#     # ============================================================

#     def check_newer_batches(self, conn, current_batch_no, current_batch_start,):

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

#               AND batch_no <> :current_batch_no
#             """)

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

#     # ============================================================
#     # CHECK BATCH AGE
#     # ============================================================

#     def check_batch_time_difference(self, conn, current_batch_no,):

#         current_batch_no = int(current_batch_no)

#         query = text(f"""
#             SELECT COALESCE(
#                 MAX(batchstarttime)
#                     < NOW() - INTERVAL '2 hours',
#                 FALSE
#             )

#             FROM public.{self.batch_table_name}

#             WHERE batchno = :batch_no
#             """)

#         result = conn.execute(
#             query,
#             {"batch_no": current_batch_no},
#         ).scalar()

#         print(
#             f"  [INFO] Batch No: {current_batch_no} | " f"Batch age > 2 hours: {result}"
#         )

#         return bool(result)

#     # ============================================================
#     # GET SAP RECIPE JSON
#     # ============================================================

#     def get_recipe_json(self, recipename,):

#         if recipename in self.recipe_cache:

#             return self.recipe_cache[recipename]

#         engine = None

#         try:

#             # ----------------------------------------------------
#             # Same recipe database used by 2T.
#             # ----------------------------------------------------

#             host = "localhost"
#             port = 5432
#             database = "ibg_itachi"
#             user = "postgres"

#             # Keep your existing secure password/configuration.
#             password = quote_plus("Nmnv@12021976")

#             engine = create_engine(
#                 f"postgresql+psycopg2://"
#                 f"{user}:{password}@"
#                 f"{host}:{port}/{database}"
#             )

#             query = text("""
#                 SELECT recipe

#                 FROM public.from_sap_string_recipe

#                 WHERE plant_name = :plant_name

#                   AND recipe_name = :recipe_name

#                 LIMIT 1
#                 """)

#             with engine.connect() as conn:

#                 result = conn.execute(
#                     query,
#                     {
#                         "plant_name": "N505",
#                         "recipe_name": recipename,
#                     },
#                 ).fetchone()

#             if result is None:

#                 print(f"  [ERROR] Recipe " f"'{recipename}' " f"not found for N505.")

#                 self.recipe_cache[recipename] = None

#                 return None

#             recipe_json = result[0]

#             if isinstance(
#                 recipe_json,
#                 str,
#             ):

#                 recipe_json = json.loads(recipe_json)

#             self.recipe_cache[recipename] = recipe_json

#             return recipe_json

#         except Exception as e:

#             print("  [ERROR] Recipe retrieval failed: " f"{e}")

#             return None

#         finally:

#             if engine is not None:

#                 engine.dispose()

#     # ============================================================
#     # UPDATE FLAGS
#     # ============================================================

#     def update_flags(self):

#         with self.engine.begin() as conn:

#             # ====================================================
#             # LOAD ALL CURRENT FLAG-0 ROWS
#             # ====================================================

#             query = text(f"""
#                 SELECT
#                     b.*

#                 FROM public.{self.batch_table_name} b

#                 JOIN public.{self.batch_header_view} h

#                   ON h.batch_no = b.batchno

#                  AND h.recipe_name = b.recipe

#                 WHERE b.t_flag = 0

#                   AND h.batch_start >=
#                       :processing_start_ts

#                 ORDER BY
#                     h.batch_start,
#                     b.batchno,
#                     b.batchstarttime,
#                     b.srcpk
#                 """)

#             df = pd.read_sql(
#                 query,
#                 conn,
#                 params={"processing_start_ts": self.processing_start_ts},
#             )

#             if df.empty:

#                 print(f"  [INFO] No pending " f"{self.stage}6T batches " f"to process.")

#                 return

#             # ----------------------------------------------------
#             # IMPORTANT:
#             #
#             # Update source rows by srcpk.
#             # Never update only by batchno.
#             # ----------------------------------------------------

#             to_update_srcpks = []

#             # ----------------------------------------------------
#             # Preserve chronological processing order.
#             # ----------------------------------------------------

#             groups = df.groupby(
#                 [
#                     "batchno",
#                     "recipe",
#                 ],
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
#                     f"[INFO] {self.stage}6T "
#                     f"Batch={batch_no} | "
#                     f"Recipe={recipe_name}"
#                 )

#                 # =================================================
#                 # 1. LOAD SAP RECIPE
#                 # =================================================

#                 recipe_json = self.get_recipe_json(recipe_name)

#                 # -------------------------------------------------
#                 # Missing recipe = HARD HOLD.
#                 # -------------------------------------------------

#                 if not recipe_json:

#                     print(
#                         "  [HOLD] SAP recipe "
#                         "not found. "
#                         "Batch will remain "
#                         "t_flag=0."
#                     )

#                     break

#                 # =================================================
#                 # 2. BUILD STAGE-AWARE REQUIREMENTS
#                 # =================================================

#                 requirements = parse_recipe_requirements(
#                     recipe_json,
#                     self.stage,
#                 )

#                 if not requirements:

#                     print(
#                         f"  [HOLD] No valid "
#                         f"{self.stage} "
#                         f"requirements found "
#                         f"in recipe."
#                     )

#                     break

#                 # =================================================
#                 # 3. VALIDATE BATCH
#                 # =================================================

#                 validation = evaluate_batch_against_recipe(
#                     batch_rows,
#                     requirements,
#                     tolerance=0.995,
#                 )

#                 print(
#                     "  [INFO] Required PLC "
#                     "logical items: "
#                     f"{validation['plc_requirement_count']}"
#                 )

#                 print(
#                     "  [INFO] Expected relevant "
#                     "PLC Qty: "
#                     f"{validation['expected_plc_qty']}"
#                 )

#                 print(
#                     "  [INFO] Actual relevant "
#                     "PLC Qty: "
#                     f"{validation['actual_plc_qty']}"
#                 )

#                 print("  [INFO] Quantity threshold: " f"{validation['qty_threshold']}")

#                 if validation["missing_requirements"]:

#                     print("  [INFO] Missing logical " "requirements:")

#                     for missing in validation["missing_requirements"]:

#                         print(
#                             "       "
#                             f"{missing['logical_key']} | "
#                             "accepted silos="
#                             f"{missing['accepted_silos']}"
#                         )

#                 # =================================================
#                 # 4. REQUIRED MATERIALS INCOMPLETE
#                 # =================================================

#                 if not validation["materials_complete"]:

#                     print("  [INFO] Required stage " "materials are " "incomplete.")

#                     # ---------------------------------------------
#                     # 10 newer batches fallback
#                     # ---------------------------------------------

#                     if (
#                         self.check_newer_batches(
#                             conn,
#                             batch_no,
#                             batch_start,
#                         )
#                         >= 10
#                     ):

#                         print(
#                             "  [WARNING] Allowing "
#                             "batch because "
#                             "10 newer physical "
#                             "batches exist."
#                         )

#                         to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                         continue

#                     # ---------------------------------------------
#                     # 2-hour fallback
#                     # ---------------------------------------------

#                     elif self.check_batch_time_difference(
#                         conn,
#                         batch_no,
#                     ):

#                         print(
#                             "  [WARNING] Allowing "
#                             "batch because "
#                             "it is older than "
#                             "2 hours."
#                         )

#                         to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                         continue

#                     else:

#                         print(f"  [WAIT] Batch " f"{batch_no} is still " "incomplete.")

#                         break

#                 # =================================================
#                 # 5. ALL TS VALUES PRESENT
#                 # =================================================

#                 if batch_rows["ts"].notnull().all():

#                     print(
#                         "  [INFO] All TS values "
#                         "present. Batch is "
#                         "individually ready."
#                     )

#                     to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                     continue

#                 # =================================================
#                 # 6. QUANTITY COMPLETE
#                 # =================================================

#                 if validation["quantity_complete"]:

#                     print(
#                         "  [INFO] Relevant "
#                         "stage quantity "
#                         "meets 99.5% "
#                         "tolerance."
#                     )

#                     to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                     continue

#                 # =================================================
#                 # 7. TEN NEWER PHYSICAL BATCHES
#                 # =================================================

#                 if (
#                     self.check_newer_batches(
#                         conn,
#                         batch_no,
#                         batch_start,
#                     )
#                     >= 10
#                 ):

#                     print(
#                         "  [WARNING] Allowing "
#                         "batch because "
#                         "10 newer physical "
#                         "batches exist."
#                     )

#                     to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                     continue

#                 # =================================================
#                 # 8. TWO-HOUR FALLBACK
#                 # =================================================

#                 if self.check_batch_time_difference(
#                     conn,
#                     batch_no,
#                 ):

#                     print(
#                         "  [WARNING] Allowing "
#                         "batch because "
#                         "it is older than "
#                         "2 hours."
#                     )

#                     to_update_srcpks.extend(batch_rows["srcpk"].tolist())

#                     continue

#                 # =================================================
#                 # 9. HOLD FRONTIER
#                 # =================================================

#                 print(
#                     f"  [WAIT] Batch {batch_no} "
#                     "is not ready. "
#                     "Holding newer batches."
#                 )

#                 break

#             # ====================================================
#             # SET t_flag = 1
#             # ====================================================

#             if to_update_srcpks:

#                 stmt = (
#                     update(self.batch_table)
#                     .where(self.batch_table.c.srcpk.in_(to_update_srcpks))
#                     .where(self.batch_table.c.t_flag == 0)
#                     .values(t_flag=1)
#                 )

#                 result = conn.execute(stmt)

#                 print(
#                     "  [INFO] Updated "
#                     "t_flag=1 for "
#                     f"{result.rowcount} "
#                     "source row(s)."
#                 )

#             else:

#                 print("  [INFO] No batches " "became individually " "ready.")


import json
from datetime import datetime
from urllib.parse import quote_plus

import pandas as pd

from sqlalchemy import (
    MetaData,
    Table,
    create_engine,
    text,
    update,
)

from recipe_stage_validator import (
    parse_recipe_requirements,
    evaluate_batch_against_recipe,
)


class BatchFlagSetter:

    def __init__(self, engine, batch_table_name, stage, processing_start_ts,):

        self.engine = engine
        self.metadata = MetaData()

        self.batch_table_name = batch_table_name
        self.stage = stage.upper().strip()

        if isinstance(
            processing_start_ts,
            str,
        ):
            processing_start_ts = datetime.fromisoformat(processing_start_ts)

        self.processing_start_ts = processing_start_ts

        self.batch_table = Table(
            batch_table_name,
            self.metadata,
            autoload_with=self.engine,
        )

        # --------------------------------------------------------
        # Cache SAP recipes during one ETL execution.
        # --------------------------------------------------------

        self.recipe_cache = {}

        # --------------------------------------------------------
        # 6T-specific batch header views
        # --------------------------------------------------------

        if self.stage == "PB6":

            self.batch_header_view = "vw_jh_pb6t_batch_header"

        elif self.stage == "SB6":

            self.batch_header_view = "vw_jh_sb6t_batch_header"

        else:

            raise ValueError(f"Unsupported 6T stage: {self.stage}")

    # ============================================================
    # CHECK NEWER PHYSICAL BATCHES
    # ============================================================

    def check_newer_batches(self, conn, current_batch_no, current_batch_start,):

        current_batch_no = int(current_batch_no)

        if isinstance(
            current_batch_start,
            pd.Timestamp,
        ):

            current_batch_start = current_batch_start.to_pydatetime()

        query = text(f"""
            SELECT COUNT(*)

            FROM public.{self.batch_header_view}

            WHERE batch_start > :current_batch_start

              AND batch_no <> :current_batch_no
            """)

        newer_count = (
            conn.execute(
                query,
                {
                    "current_batch_start": current_batch_start,
                    "current_batch_no": current_batch_no,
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

    def check_batch_time_difference(self, conn, current_batch_no,):

        current_batch_no = int(current_batch_no)

        query = text(f"""
            SELECT COALESCE(
                MAX(batchstarttime)
                    < NOW() - INTERVAL '2 hours',
                FALSE
            )

            FROM public.{self.batch_table_name}

            WHERE batchno = :batch_no
            """)

        result = conn.execute(
            query,
            {
                "batch_no": current_batch_no,
            },
        ).scalar()

        print(
            f"  [INFO] Batch No: {current_batch_no} | " f"Batch age > 2 hours: {result}"
        )

        return bool(result)

    # ============================================================
    # GET SAP RECIPE JSON
    # ============================================================

    def get_recipe_json(self, recipename,):

        # --------------------------------------------------------
        # Empty recipe name.
        #
        # This is NOT a failure.
        #
        # The flag setter is PLC-first.
        # --------------------------------------------------------

        if recipename is None:

            print("  [INFO] Recipe name is NULL. " "Skipping SAP recipe lookup.")

            return None

        recipename = str(recipename).strip()

        if not recipename:

            print("  [INFO] Recipe name is empty. " "Skipping SAP recipe lookup.")

            return None

        # --------------------------------------------------------
        # Cache
        # --------------------------------------------------------

        if recipename in self.recipe_cache:

            return self.recipe_cache[recipename]

        engine = None

        try:

            # ----------------------------------------------------
            # Same recipe database used by the existing flow.
            # ----------------------------------------------------

            host = "localhost"
            port = 5432
            database = "ibg_itachi"
            user = "postgres"

            password = quote_plus("Nmnv@12021976")

            engine = create_engine(
                f"postgresql+psycopg2://"
                f"{user}:{password}@"
                f"{host}:{port}/{database}"
            )

            query = text("""
                SELECT recipe

                FROM public.from_sap_string_recipe

                WHERE plant_name = :plant_name

                  AND recipe_name = :recipe_name

                LIMIT 1
                """)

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
                    f"  [WARNING] SAP recipe " f"'{recipename}' " f"not found for N505."
                )

                # ------------------------------------------------
                # IMPORTANT:
                #
                # Missing SAP recipe is NOT a hard failure.
                # Cache None and allow PLC fallback logic.
                # ------------------------------------------------

                self.recipe_cache[recipename] = None

                return None

            recipe_json = result[0]

            if isinstance(
                recipe_json,
                str,
            ):

                recipe_json = json.loads(recipe_json)

            self.recipe_cache[recipename] = recipe_json

            return recipe_json

        except Exception as e:

            print("  [WARNING] SAP recipe " "retrieval failed: " f"{e}")

            # ----------------------------------------------------
            # IMPORTANT:
            #
            # SAP lookup failure must not stop PLC flagging.
            # ----------------------------------------------------

            self.recipe_cache[recipename] = None

            return None

        finally:

            if engine is not None:

                engine.dispose()

    # ============================================================
    # UPDATE FLAGS
    # ============================================================

    def update_flags(self):

        with self.engine.begin() as conn:

            # ====================================================
            # LOAD ALL CURRENT FLAG-0 ROWS
            # ====================================================

            query = text(f"""
                SELECT
                    b.*

                FROM public.{self.batch_table_name} b

                JOIN public.{self.batch_header_view} h

                  ON h.batch_no = b.batchno

                 AND h.recipe_name = b.recipename

                WHERE b.t_flag = 0

                  AND h.batch_start >=
                      :processing_start_ts

                ORDER BY
                    h.batch_start,
                    b.batchno,
                    b.batchstarttime,
                    b.srcpk
                """)

            df = pd.read_sql(
                query,
                conn,
                params={"processing_start_ts": self.processing_start_ts},
            )

            if df.empty:

                print(f"  [INFO] No pending " f"{self.stage}6T batches " f"to process.")

                return

            # ----------------------------------------------------
            # Update by srcpk.
            # Never update only by batch number.
            # ----------------------------------------------------

            to_update_srcpks = []

            # ----------------------------------------------------
            # Preserve chronological order.
            # ----------------------------------------------------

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

                batch_start = batch_rows["batchstarttime"].min()

                print()
                print("================================================")

                print(f"[INFO] {self.stage}6T " f"Batch={batch_no}")

                print(f"[INFO] Recipe={recipe_name}")

                print(f"[INFO] PLC rows=" f"{len(batch_rows)}")

                # =================================================
                # 1. TRY SAP RECIPE
                #
                # SAP recipe is OPTIONAL.
                # =================================================

                recipe_json = self.get_recipe_json(recipe_name)

                # =================================================
                # 2. SAP RECIPE AVAILABLE
                #
                # Use recipe-aware validation when possible.
                # =================================================

                if recipe_json:

                    requirements = parse_recipe_requirements(
                        recipe_json,
                        self.stage,
                    )

                    # ------------------------------------------------
                    # Valid SAP formula requirements available.
                    # ------------------------------------------------

                    if requirements:

                        validation = evaluate_batch_against_recipe(
                            batch_rows,
                            requirements,
                            tolerance=0.995,
                        )

                        print("  [INFO] SAP recipe " "requirements found.")

                        print(
                            "  [INFO] Required PLC "
                            "logical items: "
                            f"{validation['plc_requirement_count']}"
                        )

                        print(
                            "  [INFO] Expected relevant "
                            "PLC Qty: "
                            f"{validation['expected_plc_qty']}"
                        )

                        print(
                            "  [INFO] Actual relevant "
                            "PLC Qty: "
                            f"{validation['actual_plc_qty']}"
                        )

                        print(
                            "  [INFO] Quantity threshold: "
                            f"{validation['qty_threshold']}"
                        )

                        # ------------------------------------------------
                        # Missing logical requirements.
                        # ------------------------------------------------

                        if validation["missing_requirements"]:

                            print("  [INFO] Missing logical " "requirements:")

                            for missing in validation["missing_requirements"]:

                                print(
                                    "       "
                                    f"{missing['logical_key']} | "
                                    "accepted silos="
                                    f"{missing['accepted_silos']}"
                                )

                        # =================================================
                        # 3. REQUIRED MATERIALS INCOMPLETE
                        # =================================================

                        if not validation["materials_complete"]:

                            print(
                                "  [INFO] Required stage "
                                "materials are "
                                "incomplete."
                            )

                            # ------------------------------------------------
                            # 10 newer batches fallback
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
                                    "  [WARNING] Allowing "
                                    "batch because "
                                    "10 newer physical "
                                    "batches exist."
                                )

                                to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                                continue

                            # ------------------------------------------------
                            # 2-hour fallback
                            # ------------------------------------------------

                            if self.check_batch_time_difference(
                                conn,
                                batch_no,
                            ):

                                print(
                                    "  [WARNING] Allowing "
                                    "batch because "
                                    "it is older than "
                                    "2 hours."
                                )

                                to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                                continue

                            print(
                                f"  [WAIT] Batch " f"{batch_no} is still " "incomplete."
                            )

                            break

                        # =================================================
                        # 4. ALL TS VALUES PRESENT
                        # =================================================

                        if batch_rows["ts"].notnull().all():

                            print(
                                "  [INFO] All TS values "
                                "present. Batch is "
                                "individually ready."
                            )

                            to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                            continue

                        # =================================================
                        # 5. QUANTITY COMPLETE
                        # =================================================

                        if validation["quantity_complete"]:

                            print(
                                "  [INFO] Relevant "
                                "stage quantity "
                                "meets 99.5% "
                                "tolerance."
                            )

                            to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                            continue

                        # =================================================
                        # 6. TEN NEWER BATCHES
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
                                "  [WARNING] Allowing "
                                "batch because "
                                "10 newer physical "
                                "batches exist."
                            )

                            to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                            continue

                        # =================================================
                        # 7. TWO-HOUR FALLBACK
                        # =================================================

                        if self.check_batch_time_difference(
                            conn,
                            batch_no,
                        ):

                            print(
                                "  [WARNING] Allowing "
                                "batch because "
                                "it is older than "
                                "2 hours."
                            )

                            to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                            continue

                        # =================================================
                        # 8. HOLD FRONTIER
                        # =================================================

                        print(
                            f"  [WAIT] Batch "
                            f"{batch_no} is not "
                            "ready. Holding "
                            "newer batches."
                        )

                        break

                    # ------------------------------------------------
                    # SAP recipe exists but contains no valid stage
                    # requirements.
                    #
                    # Do NOT stop.
                    #
                    # Fall through to PLC-only readiness.
                    # ------------------------------------------------

                    print(
                        f"  [WARNING] SAP recipe exists "
                        f"but contains no valid "
                        f"{self.stage} requirements."
                    )

                    print("  [INFO] Continuing with " "PLC-only readiness rules.")

                else:

                    # =================================================
                    # NO SAP RECIPE
                    #
                    # IMPORTANT:
                    #
                    # Do NOT break.
                    #
                    # PLC data is still allowed to become ready.
                    # =================================================

                    print("  [INFO] SAP formula data " "unavailable.")

                    print("  [INFO] Continuing with " "PLC-only readiness rules.")

                # =================================================
                # PLC-ONLY READINESS
                #
                # Reached when:
                #
                #   - recipe missing
                #   - recipe lookup failed
                #   - recipe has no valid stage requirements
                #
                # We do NOT attempt recipe quantity comparison.
                # =================================================

                # =================================================
                # 9. ALL TS VALUES PRESENT
                # =================================================

                if batch_rows["ts"].notnull().all():

                    print("  [INFO] All PLC TS values " "are present.")

                    print(
                        "  [INFO] Updating t_flag=1 "
                        "without SAP formula "
                        "dependency."
                    )

                    to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                    continue

                # =================================================
                # 10. TEN NEWER PHYSICAL BATCHES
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
                        "  [WARNING] SAP formula "
                        "unavailable, but allowing "
                        "batch because 10 newer "
                        "physical batches exist."
                    )

                    to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                    continue

                # =================================================
                # 11. TWO-HOUR FALLBACK
                # =================================================

                if self.check_batch_time_difference(
                    conn,
                    batch_no,
                ):

                    print(
                        "  [WARNING] SAP formula "
                        "unavailable, but allowing "
                        "batch because it is "
                        "older than 2 hours."
                    )

                    to_update_srcpks.extend(batch_rows["srcpk"].tolist())

                    continue

                # =================================================
                # 12. HOLD FRONTIER
                # =================================================

                print(f"  [WAIT] Batch {batch_no} " "is not ready.")

                print(
                    "  [WAIT] Waiting for either "
                    "complete PLC TS values, "
                    "10 newer batches, or "
                    "2-hour fallback."
                )

                break

            # ====================================================
            # SET t_flag = 1
            # ====================================================

            if to_update_srcpks:

                stmt = (
                    update(self.batch_table)
                    .where(self.batch_table.c.srcpk.in_(to_update_srcpks))
                    .where(self.batch_table.c.t_flag == 0)
                    .values(t_flag=1)
                )

                result = conn.execute(stmt)

                print()
                print("================================================")

                print(
                    "[INFO] Updated "
                    "t_flag=1 for "
                    f"{result.rowcount} "
                    "source row(s)."
                )

                print("================================================")

            else:

                print("  [INFO] No batches became " "individually ready.")
