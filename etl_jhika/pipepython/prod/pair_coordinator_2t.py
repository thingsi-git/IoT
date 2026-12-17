# from datetime import datetime
# from sqlalchemy import text


# class PairCoordinator2T:
#     """
#     Coordinates PB2T <-> SB2T physical batches.

#     Pairing rules
#     ------------------------------------------------------------
#     1. Work only from configured pairing_start_ts.
#     2. Ignore already transformed physical batches.
#     3. Never skip an older pending batch.
#     4. Only t_flag=1 / ready_for_pairing batches participate.
#     5. PB/SB matching is based ONLY on formula code.
#     6. Document number is ignored.
#     7. Pair common chronological batches immediately.
#     8. PB/SB counts do NOT need to be equal.
#     9. Pair MIN(PB ready, SB ready).
#     10. If one side moves to a NEW formula, remaining batches
#         of the old formula can be paired against EMPTY.
#     11. EMPTY pairs are created ONLY during a formula transition.
#     12. If one side is temporarily absent, WAIT.
#     13. Existing pairs are immutable.
#     """

#     def __init__(
#         self,
#         engine,
#         pairing_start_ts,
#         plant_code="N505",
#         batch_type="2T",
#     ):

#         self.engine = engine
#         self.plant_code = plant_code
#         self.batch_type = batch_type

#         if isinstance(pairing_start_ts, str):
#             pairing_start_ts = datetime.fromisoformat(pairing_start_ts)

#         self.pairing_start_ts = pairing_start_ts

#     # ============================================================
#     # FORMULA CODE
#     # ============================================================

#     @staticmethod
#     def get_formula_code(recipe_name):

#         if recipe_name is None:
#             return ""

#         recipe_name = str(recipe_name).strip()

#         if not recipe_name:
#             return ""

#         parts = recipe_name.split("~")

#         # Example:
#         #
#         # FIN-32/6~F-32-6~20265050000048
#         #
#         # becomes:
#         #
#         # FIN-32/6~F-32-6
#         #
#         # Document number is ignored.

#         if len(parts) >= 3:
#             return "~".join(parts[:-1]).strip()

#         return recipe_name

#     # ============================================================
#     # LOAD UNPAIRED PB
#     # ============================================================

#     def get_unpaired_pb_batches(self, conn):

#         query = text("""
#             SELECT
#                 h.batch_no,
#                 h.recipe_name,
#                 h.batch_start,
#                 h.batch_ts,
#                 h.source_row_count,
#                 h.min_t_flag,
#                 h.max_t_flag,
#                 h.ready_for_pairing

#             FROM public.vw_jh_pb2t_batch_header h

#             WHERE
#                 h.batch_start >= :pairing_start_ts

#                 AND h.max_t_flag < 2

#                 AND NOT EXISTS
#                 (
#                     SELECT 1
#                     FROM public.jh_batch_pair_2t p

#                     WHERE
#                         p.plant_code = :plant_code

#                         AND p.batch_type = :batch_type

#                         AND p.pb_batch_no = h.batch_no

#                         AND p.pb_batch_start = h.batch_start
#                 )

#             ORDER BY
#                 h.batch_start,
#                 h.batch_no;
#         """)

#         return (
#             conn.execute(
#                 query,
#                 {
#                     "pairing_start_ts": self.pairing_start_ts,
#                     "plant_code": self.plant_code,
#                     "batch_type": self.batch_type,
#                 },
#             )
#             .mappings()
#             .all()
#         )

#     # ============================================================
#     # LOAD UNPAIRED SB
#     # ============================================================

#     def get_unpaired_sb_batches(self, conn):

#         query = text("""
#             SELECT
#                 h.batch_no,
#                 h.recipe_name,
#                 h.batch_start,
#                 h.batch_ts,
#                 h.source_row_count,
#                 h.min_t_flag,
#                 h.max_t_flag,
#                 h.ready_for_pairing

#             FROM public.vw_jh_sb2t_batch_header h

#             WHERE
#                 h.batch_start >= :pairing_start_ts

#                 AND h.max_t_flag < 2

#                 AND NOT EXISTS
#                 (
#                     SELECT 1
#                     FROM public.jh_batch_pair_2t p

#                     WHERE
#                         p.plant_code = :plant_code

#                         AND p.batch_type = :batch_type

#                         AND p.sb_batch_no = h.batch_no

#                         AND p.sb_batch_start = h.batch_start
#                 )

#             ORDER BY
#                 h.batch_start,
#                 h.batch_no;
#         """)

#         return (
#             conn.execute(
#                 query,
#                 {
#                     "pairing_start_ts": self.pairing_start_ts,
#                     "plant_code": self.plant_code,
#                     "batch_type": self.batch_type,
#                 },
#             )
#             .mappings()
#             .all()
#         )

#     # ============================================================
#     # READY PREFIX
#     # ============================================================

#     @classmethod
#     def get_ready_prefix(
#         cls,
#         rows,
#         stage_name="2T",
#     ):

#         if not rows:

#             print(
#                 f"[READY PREFIX] {stage_name}: "
#                 "No unmatched rows."
#             )

#             return []

#         first_recipe = rows[0]["recipe_name"]

#         first_formula = cls.get_formula_code(first_recipe)

#         ready_rows = []

#         for row in rows:

#             current_recipe = row["recipe_name"]

#             current_formula = cls.get_formula_code(current_recipe)

#             # ----------------------------------------------------
#             # FORMULA CHANGED
#             # ----------------------------------------------------

#             if current_formula != first_formula:

#                 print()
#                 print(f"[READY PREFIX] {stage_name}")
#                 print(
#                     f"[READY PREFIX] Formula = "
#                     f"{first_formula}"
#                 )
#                 print(
#                     f"[READY PREFIX] Ready batches = "
#                     f"{len(ready_rows)}"
#                 )
#                 print(
#                     f"[READY PREFIX] STOPPED at batch "
#                     f"{row['batch_no']}"
#                 )
#                 print(
#                     "[READY PREFIX] Reason = "
#                     "FORMULA_CHANGED"
#                 )
#                 print(
#                     f"[READY PREFIX] Expected formula = "
#                     f"{first_formula}"
#                 )
#                 print(
#                     f"[READY PREFIX] Found formula    = "
#                     f"{current_formula}"
#                 )
#                 print(
#                     f"[READY PREFIX] Full recipe found = "
#                     f"{current_recipe}"
#                 )

#                 break

#             # ----------------------------------------------------
#             # NOT READY
#             # ----------------------------------------------------

#             if not row["ready_for_pairing"]:

#                 print()
#                 print(f"[READY PREFIX] {stage_name}")
#                 print(
#                     f"[READY PREFIX] Formula = "
#                     f"{first_formula}"
#                 )
#                 print(
#                     f"[READY PREFIX] Ready batches = "
#                     f"{len(ready_rows)}"
#                 )
#                 print(
#                     f"[READY PREFIX] STOPPED at batch "
#                     f"{row['batch_no']}"
#                 )
#                 print(
#                     "[READY PREFIX] Reason = "
#                     "READY_FOR_PAIRING_FALSE"
#                 )

#                 break

#             # ----------------------------------------------------
#             # INVALID START
#             # ----------------------------------------------------

#             if row["batch_start"] is None:

#                 print()
#                 print(f"[READY PREFIX] {stage_name}")
#                 print(
#                     f"[READY PREFIX] STOPPED at batch "
#                     f"{row['batch_no']}"
#                 )
#                 print(
#                     "[READY PREFIX] Reason = "
#                     "BATCH_START_IS_NULL"
#                 )

#                 break

#             ready_rows.append(row)

#         return ready_rows

#     # ============================================================
#     # INSERT NORMAL PAIR
#     # ============================================================

#     def insert_pair(
#         self,
#         conn,
#         pb_row,
#         sb_row,
#     ):

#         pb_recipe = pb_row["recipe_name"]
#         sb_recipe = sb_row["recipe_name"]

#         pb_formula = self.get_formula_code(pb_recipe)
#         sb_formula = self.get_formula_code(sb_recipe)

#         if pb_formula != sb_formula:

#             raise RuntimeError(
#                 "Formula mismatch during 2T pair insertion: "
#                 f"PB={pb_formula} | "
#                 f"SB={sb_formula}"
#             )

#         query = text("""
#             INSERT INTO public.jh_batch_pair_2t
#             (
#                 plant_code,
#                 batch_type,
#                 recipe_name,

#                 pb_batch_no,
#                 pb_batch_start,
#                 pb_batch_ts,

#                 sb_batch_no,
#                 sb_batch_start,
#                 sb_batch_ts,

#                 pair_status,
#                 pb_transform_status,
#                 sb_transform_status,
#                 sap_status
#             )

#             VALUES
#             (
#                 :plant_code,
#                 :batch_type,
#                 :recipe_name,

#                 :pb_batch_no,
#                 :pb_batch_start,
#                 :pb_batch_ts,

#                 :sb_batch_no,
#                 :sb_batch_start,
#                 :sb_batch_ts,

#                 'PAIRED',
#                 'PENDING',
#                 'PENDING',
#                 'NOT_READY'
#             )

#             RETURNING
#                 pair_id,
#                 logical_batch_no,
#                 recipe_name,
#                 pb_batch_no,
#                 sb_batch_no;
#         """)

#         result = (
#             conn.execute(
#                 query,
#                 {
#                     "plant_code": self.plant_code,
#                     "batch_type": self.batch_type,
#                     "recipe_name": pb_recipe,
#                     "pb_batch_no": pb_row["batch_no"],
#                     "pb_batch_start": pb_row["batch_start"],
#                     "pb_batch_ts": pb_row["batch_ts"],
#                     "sb_batch_no": sb_row["batch_no"],
#                     "sb_batch_start": sb_row["batch_start"],
#                     "sb_batch_ts": sb_row["batch_ts"],
#                 },
#             )
#             .mappings()
#             .first()
#         )

#         if result is None:

#             raise RuntimeError(
#                 "2T normal pair insertion failed."
#             )

#         return result

#     # ============================================================
#     # INSERT PB -> EMPTY SB
#     #
#     # IMPORTANT:
#     # This method is now called ONLY when a formula transition
#     # has been detected.
#     # ============================================================

#     def insert_pb_empty_pair(
#         self,
#         conn,
#         pb_row,
#     ):

#         query = text("""
#             INSERT INTO public.jh_batch_pair_2t
#             (
#                 plant_code,
#                 batch_type,
#                 recipe_name,

#                 pb_batch_no,
#                 pb_batch_start,
#                 pb_batch_ts,

#                 sb_batch_no,
#                 sb_batch_start,
#                 sb_batch_ts,

#                 pair_status,
#                 pb_transform_status,
#                 sb_transform_status,
#                 sap_status
#             )

#             VALUES
#             (
#                 :plant_code,
#                 :batch_type,
#                 :recipe_name,

#                 :pb_batch_no,
#                 :pb_batch_start,
#                 :pb_batch_ts,

#                 NULL,
#                 NULL,
#                 NULL,

#                 'PAIRED',
#                 'PENDING',
#                 'DONE',
#                 'NOT_READY'
#             )

#             RETURNING
#                 pair_id,
#                 logical_batch_no,
#                 recipe_name,
#                 pb_batch_no,
#                 sb_batch_no;
#         """)

#         result = (
#             conn.execute(
#                 query,
#                 {
#                     "plant_code": self.plant_code,
#                     "batch_type": self.batch_type,
#                     "recipe_name": pb_row["recipe_name"],
#                     "pb_batch_no": pb_row["batch_no"],
#                     "pb_batch_start": pb_row["batch_start"],
#                     "pb_batch_ts": pb_row["batch_ts"],
#                 },
#             )
#             .mappings()
#             .first()
#         )

#         if result is None:

#             raise RuntimeError(
#                 "2T PB -> EMPTY pair insertion failed."
#             )

#         return result

#     # ============================================================
#     # INSERT EMPTY PB -> SB
#     #
#     # IMPORTANT:
#     # This method is now called ONLY when a formula transition
#     # has been detected.
#     # ============================================================

#     def insert_empty_sb_pair(
#         self,
#         conn,
#         sb_row,
#     ):

#         query = text("""
#             INSERT INTO public.jh_batch_pair_2t
#             (
#                 plant_code,
#                 batch_type,
#                 recipe_name,

#                 pb_batch_no,
#                 pb_batch_start,
#                 pb_batch_ts,

#                 sb_batch_no,
#                 sb_batch_start,
#                 sb_batch_ts,

#                 pair_status,
#                 pb_transform_status,
#                 sb_transform_status,
#                 sap_status
#             )

#             VALUES
#             (
#                 :plant_code,
#                 :batch_type,
#                 :recipe_name,

#                 NULL,
#                 NULL,
#                 NULL,

#                 :sb_batch_no,
#                 :sb_batch_start,
#                 :sb_batch_ts,

#                 'PAIRED',
#                 'DONE',
#                 'PENDING',
#                 'NOT_READY'
#             )

#             RETURNING
#                 pair_id,
#                 logical_batch_no,
#                 recipe_name,
#                 pb_batch_no,
#                 sb_batch_no;
#         """)

#         result = (
#             conn.execute(
#                 query,
#                 {
#                     "plant_code": self.plant_code,
#                     "batch_type": self.batch_type,
#                     "recipe_name": sb_row["recipe_name"],
#                     "sb_batch_no": sb_row["batch_no"],
#                     "sb_batch_start": sb_row["batch_start"],
#                     "sb_batch_ts": sb_row["batch_ts"],
#                 },
#             )
#             .mappings()
#             .first()
#         )

#         if result is None:

#             raise RuntimeError(
#                 "2T EMPTY -> SB pair insertion failed."
#             )

#         return result

#     # ============================================================
#     # MAIN
#     # ============================================================

#     def create_pairs(self):

#         created_pairs = []

#         with self.engine.begin() as conn:

#             conn.execute(
#                 text("""
#                     SELECT pg_advisory_xact_lock(
#                         hashtext(:lock_name)::bigint
#                     );
#                 """),
#                 {
#                     "lock_name": (
#                         f"{self.plant_code}_"
#                         f"{self.batch_type}_"
#                         f"PAIR_COORDINATOR"
#                     )
#                 },
#             )

#             print(
#                 "\n[INFO] Starting 2T "
#                 "PB/SB Pair Coordinator..."
#             )

#             while True:

#                 pb_rows = self.get_unpaired_pb_batches(conn)
#                 sb_rows = self.get_unpaired_sb_batches(conn)

#                 print(
#                     f"[INFO] Unpaired active PB batches: "
#                     f"{len(pb_rows)} | "
#                     f"SB batches: {len(sb_rows)}"
#                 )

#                 # =================================================
#                 # NOTHING TO DO
#                 # =================================================

#                 if not pb_rows and not sb_rows:

#                     break

#                 # =================================================
#                 # ONLY PB EXISTS
#                 #
#                 # NEW BEHAVIOR:
#                 # DO NOT CREATE EMPTY SB.
#                 #
#                 # Wait for SB.
#                 # =================================================

#                 if pb_rows and not sb_rows:

#                     print(
#                         "[WAIT] PB batches are available, "
#                         "but no unmatched SB batches exist."
#                     )

#                     print(
#                         "[WAIT] Remaining PB batches will "
#                         "wait for SB batches."
#                     )

#                     break

#                 # =================================================
#                 # ONLY SB EXISTS
#                 #
#                 # NEW BEHAVIOR:
#                 # DO NOT CREATE EMPTY PB.
#                 #
#                 # Wait for PB.
#                 # =================================================

#                 if sb_rows and not pb_rows:

#                     print(
#                         "[WAIT] SB batches are available, "
#                         "but no unmatched PB batches exist."
#                     )

#                     print(
#                         "[WAIT] Remaining SB batches will "
#                         "wait for PB batches."
#                     )

#                     break

#                 # =================================================
#                 # OLDEST FORMULAS
#                 # =================================================

#                 pb_oldest = pb_rows[0]
#                 sb_oldest = sb_rows[0]

#                 pb_formula = self.get_formula_code(
#                     pb_oldest["recipe_name"]
#                 )

#                 sb_formula = self.get_formula_code(
#                     sb_oldest["recipe_name"]
#                 )

#                 print(
#                     f"[INFO] Oldest PB recipe: "
#                     f"{pb_oldest['recipe_name']}"
#                 )

#                 print(
#                     f"[INFO] Oldest SB recipe: "
#                     f"{sb_oldest['recipe_name']}"
#                 )

#                 print(
#                     f"[INFO] PB formula code: "
#                     f"{pb_formula}"
#                 )

#                 print(
#                     f"[INFO] SB formula code: "
#                     f"{sb_formula}"
#                 )

#                 # =================================================
#                 # SAME FORMULA
#                 # =================================================

#                 if pb_formula == sb_formula:

#                     pb_ready = self.get_ready_prefix(
#                         pb_rows,
#                         "PB2T",
#                     )

#                     sb_ready = self.get_ready_prefix(
#                         sb_rows,
#                         "SB2T",
#                     )

#                     pb_count = len(pb_ready)
#                     sb_count = len(sb_ready)

#                     print(
#                         f"[INFO] Formula: "
#                         f"{pb_formula}"
#                     )

#                     print(
#                         f"[INFO] Ready unmatched PB count: "
#                         f"{pb_count}"
#                     )

#                     print(
#                         f"[INFO] Ready unmatched SB count: "
#                         f"{sb_count}"
#                     )

#                     if pb_count == 0 or sb_count == 0:

#                         print(
#                             "[WAIT] Formula matches, "
#                             "but one side has no ready batch."
#                         )

#                         break

#                     pair_count = min(
#                         pb_count,
#                         sb_count,
#                     )

#                     print(
#                         f"[INFO] Creating "
#                         f"{pair_count} common pair(s)."
#                     )

#                     for index in range(pair_count):

#                         pb_row = pb_ready[index]
#                         sb_row = sb_ready[index]

#                         pair = self.insert_pair(
#                             conn,
#                             pb_row,
#                             sb_row,
#                         )

#                         created_pairs.append(dict(pair))

#                         print(
#                             "[PAIR] "
#                             f"Logical={pair['logical_batch_no']} | "
#                             f"PB={pair['pb_batch_no']} | "
#                             f"SB={pair['sb_batch_no']} | "
#                             f"Formula={pb_formula}"
#                         )

#                     continue

#                 # =================================================
#                 # DIFFERENT FORMULAS
#                 #
#                 # EMPTY PAIRING IS ALLOWED ONLY HERE.
#                 # =================================================

#                 print(
#                     "[INFO] PB/SB formulas are different."
#                 )

#                 # -------------------------------------------------
#                 # Determine older side.
#                 # -------------------------------------------------

#                 pb_is_older = (
#                     pb_oldest["batch_start"]
#                     <= sb_oldest["batch_start"]
#                 )

#                 # =================================================
#                 # PB OLD FORMULA
#                 # SB NEW FORMULA
#                 # =================================================

#                 if pb_is_older:

#                     old_pb_ready = self.get_ready_prefix(
#                         pb_rows,
#                         "PB2T",
#                     )

#                     if not old_pb_ready:

#                         print(
#                             "[WAIT] Old PB formula has "
#                             "no ready batches."
#                         )

#                         break

#                     print(
#                         "[FORMULA TRANSITION] "
#                         "SB moved to a new formula."
#                     )

#                     print(
#                         f"[FORMULA TRANSITION] "
#                         f"Old PB formula = {pb_formula}"
#                     )

#                     print(
#                         f"[FORMULA TRANSITION] "
#                         f"New SB formula = {sb_formula}"
#                     )

#                     print(
#                         f"[INFO] Pairing "
#                         f"{len(old_pb_ready)} PB "
#                         f"old-formula batch(es) "
#                         f"with EMPTY SB."
#                     )

#                     for pb_row in old_pb_ready:

#                         pair = self.insert_pb_empty_pair(
#                             conn,
#                             pb_row,
#                         )

#                         created_pairs.append(dict(pair))

#                         print(
#                             "[PAIR EMPTY] "
#                             f"Logical={pair['logical_batch_no']} | "
#                             f"PB={pair['pb_batch_no']} | "
#                             f"SB=EMPTY | "
#                             f"Formula={pb_formula}"
#                         )

#                     continue

#                 # =================================================
#                 # SB OLD FORMULA
#                 # PB NEW FORMULA
#                 # =================================================

#                 else:

#                     old_sb_ready = self.get_ready_prefix(
#                         sb_rows,
#                         "SB2T",
#                     )

#                     if not old_sb_ready:

#                         print(
#                             "[WAIT] Old SB formula has "
#                             "no ready batches."
#                         )

#                         break

#                     print(
#                         "[FORMULA TRANSITION] "
#                         "PB moved to a new formula."
#                     )

#                     print(
#                         f"[FORMULA TRANSITION] "
#                         f"Old SB formula = {sb_formula}"
#                     )

#                     print(
#                         f"[FORMULA TRANSITION] "
#                         f"New PB formula = {pb_formula}"
#                     )

#                     print(
#                         f"[INFO] Pairing "
#                         f"{len(old_sb_ready)} SB "
#                         f"old-formula batch(es) "
#                         f"with EMPTY PB."
#                     )

#                     for sb_row in old_sb_ready:

#                         pair = self.insert_empty_sb_pair(
#                             conn,
#                             sb_row,
#                         )

#                         created_pairs.append(dict(pair))

#                         print(
#                             "[PAIR EMPTY] "
#                             f"Logical={pair['logical_batch_no']} | "
#                             f"PB=EMPTY | "
#                             f"SB={pair['sb_batch_no']} | "
#                             f"Formula={sb_formula}"
#                         )

#                     continue

#         print(
#             "\n[INFO] Pair Coordinator completed. "
#             f"Total new pairs: {len(created_pairs)}"
#         )

#         return created_pairs


from datetime import datetime
from sqlalchemy import text


class PairCoordinator2T:
    """
    N505 JHIKA
    PB2T <-> SB2T Pair Coordinator

    ============================================================
    FINAL PAIRING LOGIC
    ============================================================

    1. Work only from pairing_start_ts.

    2. Only physical batches with max_t_flag < 2 are considered.

    3. A batch participates only when ready_for_pairing = TRUE.

    4. PB/SB matching uses the COMPLETE recipe_name.

       Example:
           FISH-28/3~FISH-28-~20265050000044

       The complete value is the recipe identity.

    5. Pair chronologically.

    6. If both sides have the same recipe:
           pair PB[0] with SB[0]
           pair PB[1] with SB[1]
           ...

    7. PB/SB counts do NOT need to be equal.

       PB = 36
       SB = 30

       Pair 30.
       Remaining PB 6 stay waiting.

    8. If one side has an extra physical batch belonging to
       another recipe before the current recipe of the other
       side, that individual physical batch is ignored.

    9. IMPORTANT:
       Ignoring is physical-batch based, NOT recipe based.

       We store:
           (batch_no, batch_start)

       in an in-memory ignored set.

    10. Ignored batches:
          - remain in source table
          - are NOT deleted
          - t_flag is NOT changed
          - are NOT transformed
          - do NOT create EMPTY pairs

    11. After ignoring a physical batch, every subsequent DB
        reload filters that exact physical batch.

        This prevents infinite loops.

    12. If one side has not yet reached the other's recipe,
        WAIT.

    13. Once both sides reach the same recipe, normal pairing
        resumes.

    14. Existing pairs are immutable.

    15. No formula-code comparison is performed.

    16. No EMPTY pairs are created.

    17. logical_batch_no is generated by PostgreSQL.
    """

    def __init__(
        self,
        engine,
        pairing_start_ts,
        plant_code="N505",
        batch_type="2T",
    ):

        self.engine = engine
        self.plant_code = plant_code
        self.batch_type = batch_type

        if isinstance(pairing_start_ts, str):
            pairing_start_ts = datetime.fromisoformat(pairing_start_ts)

        self.pairing_start_ts = pairing_start_ts

    # ============================================================
    # NORMALIZE RECIPE
    # ============================================================

    @staticmethod
    def normalize_recipe(recipe_name):

        if recipe_name is None:
            return ""

        return str(recipe_name).strip()

    # ============================================================
    # PHYSICAL BATCH KEY
    # ============================================================

    @staticmethod
    def batch_key(row):

        return (
            row["batch_no"],
            row["batch_start"],
        )

    # ============================================================
    # LOAD UNPAIRED PB
    # ============================================================

    def get_unpaired_pb_batches(self, conn):

        query = text("""
            SELECT
                h.batch_no,
                h.recipe_name,
                h.batch_start,
                h.batch_ts,
                h.source_row_count,
                h.min_t_flag,
                h.max_t_flag,
                h.ready_for_pairing

            FROM public.vw_jh_pb2t_batch_header h

            WHERE
                h.batch_start >= :pairing_start_ts

                AND h.max_t_flag < 2

                AND NOT EXISTS
                (
                    SELECT 1
                    FROM public.jh_batch_pair_2t p

                    WHERE
                        p.plant_code = :plant_code

                        AND p.batch_type = :batch_type

                        AND p.pb_batch_no = h.batch_no

                        AND p.pb_batch_start = h.batch_start
                )

            ORDER BY
                h.batch_start,
                h.batch_no;
        """)

        return (
            conn.execute(
                query,
                {
                    "pairing_start_ts": self.pairing_start_ts,
                    "plant_code": self.plant_code,
                    "batch_type": self.batch_type,
                },
            )
            .mappings()
            .all()
        )

    # ============================================================
    # LOAD UNPAIRED SB
    # ============================================================

    def get_unpaired_sb_batches(self, conn):

        query = text("""
            SELECT
                h.batch_no,
                h.recipe_name,
                h.batch_start,
                h.batch_ts,
                h.source_row_count,
                h.min_t_flag,
                h.max_t_flag,
                h.ready_for_pairing

            FROM public.vw_jh_sb2t_batch_header h

            WHERE
                h.batch_start >= :pairing_start_ts

                AND h.max_t_flag < 2

                AND NOT EXISTS
                (
                    SELECT 1
                    FROM public.jh_batch_pair_2t p

                    WHERE
                        p.plant_code = :plant_code

                        AND p.batch_type = :batch_type

                        AND p.sb_batch_no = h.batch_no

                        AND p.sb_batch_start = h.batch_start
                )

            ORDER BY
                h.batch_start,
                h.batch_no;
        """)

        return (
            conn.execute(
                query,
                {
                    "pairing_start_ts": self.pairing_start_ts,
                    "plant_code": self.plant_code,
                    "batch_type": self.batch_type,
                },
            )
            .mappings()
            .all()
        )

    # ============================================================
    # FILTER PHYSICAL BATCHES IGNORED DURING THIS RUN
    # ============================================================

    @classmethod
    def filter_ignored_batches(
        cls,
        rows,
        ignored_batches,
    ):

        if not ignored_batches:
            return rows

        return [row for row in rows if cls.batch_key(row) not in ignored_batches]

    # ============================================================
    # GET READY PREFIX FOR EXACT RECIPE
    # ============================================================

    @classmethod
    def get_ready_prefix(
        cls,
        rows,
        recipe_name,
        stage_name,
    ):

        recipe_name = cls.normalize_recipe(recipe_name)

        ready_rows = []

        for row in rows:

            row_recipe = cls.normalize_recipe(row["recipe_name"])

            if row_recipe != recipe_name:
                break

            if row["batch_start"] is None:

                print(
                    f"[WAIT] {stage_name} batch "
                    f"{row['batch_no']} has NULL batch_start."
                )

                break

            if not row["ready_for_pairing"]:

                print(f"[WAIT] {stage_name} batch " f"{row['batch_no']} is not ready.")

                break

            ready_rows.append(row)

        return ready_rows

    # ============================================================
    # FIND FIRST RECIPE POSITION
    # ============================================================

    @classmethod
    def find_recipe_index(
        cls,
        rows,
        recipe_name,
    ):

        recipe_name = cls.normalize_recipe(recipe_name)

        for index, row in enumerate(rows):

            if cls.normalize_recipe(row["recipe_name"]) == recipe_name:
                return index

        return None

    # ============================================================
    # INSERT NORMAL PAIR
    # ============================================================

    def insert_pair(
        self,
        conn,
        pb_row,
        sb_row,
    ):

        pb_recipe = self.normalize_recipe(pb_row["recipe_name"])

        sb_recipe = self.normalize_recipe(sb_row["recipe_name"])

        if pb_recipe != sb_recipe:

            raise RuntimeError(
                "2T COMPLETE RECIPE MISMATCH: " f"PB={pb_recipe} | " f"SB={sb_recipe}"
            )

        query = text("""
            INSERT INTO public.jh_batch_pair_2t
            (
                plant_code,
                batch_type,
                recipe_name,

                pb_batch_no,
                pb_batch_start,
                pb_batch_ts,

                sb_batch_no,
                sb_batch_start,
                sb_batch_ts,

                pair_status,
                pb_transform_status,
                sb_transform_status,
                sap_status
            )

            VALUES
            (
                :plant_code,
                :batch_type,
                :recipe_name,

                :pb_batch_no,
                :pb_batch_start,
                :pb_batch_ts,

                :sb_batch_no,
                :sb_batch_start,
                :sb_batch_ts,

                'PAIRED',
                'PENDING',
                'PENDING',
                'NOT_READY'
            )

            RETURNING
                pair_id,
                logical_batch_no,
                recipe_name,
                pb_batch_no,
                sb_batch_no;
        """)

        result = (
            conn.execute(
                query,
                {
                    "plant_code": self.plant_code,
                    "batch_type": self.batch_type,
                    "recipe_name": pb_recipe,
                    "pb_batch_no": pb_row["batch_no"],
                    "pb_batch_start": pb_row["batch_start"],
                    "pb_batch_ts": pb_row["batch_ts"],
                    "sb_batch_no": sb_row["batch_no"],
                    "sb_batch_start": sb_row["batch_start"],
                    "sb_batch_ts": sb_row["batch_ts"],
                },
            )
            .mappings()
            .first()
        )

        if result is None:

            raise RuntimeError("2T pair insertion failed.")

        return result

    # ============================================================
    # IGNORE PHYSICAL PREFIX
    # ============================================================

    def ignore_prefix(
        self,
        rows,
        count,
        ignored_batches,
        stage_name,
    ):

        if count <= 0:
            return

        print(
            f"[ALIGN] Ignoring {count} "
            f"{stage_name} physical batch(es) "
            f"before target recipe."
        )

        for row in rows[:count]:

            key = self.batch_key(row)

            ignored_batches.add(key)

            print(
                f"[IGNORE] {stage_name}="
                f"{row['batch_no']} | "
                f"Recipe={row['recipe_name']} | "
                f"Start={row['batch_start']}"
            )

        print(f"[IGNORE] {stage_name} physical batches " "remain untouched in source.")

    # ============================================================
    # MAIN
    # ============================================================

    def create_pairs(self):

        created_pairs = []

        # --------------------------------------------------------
        # IMPORTANT
        #
        # Individual physical batches only.
        #
        # NEVER store the recipe itself here.
        # --------------------------------------------------------

        ignored_pb_batches = set()
        ignored_sb_batches = set()

        with self.engine.begin() as conn:

            # ----------------------------------------------------
            # Prevent two coordinators from running together.
            # ----------------------------------------------------

            conn.execute(
                text("""
                    SELECT pg_advisory_xact_lock(
                        hashtext(:lock_name)::bigint
                    );
                """),
                {
                    "lock_name": (
                        f"{self.plant_code}_" f"{self.batch_type}_" f"PAIR_COORDINATOR"
                    )
                },
            )

            print("\n[INFO] Starting 2T " "PB/SB Pair Coordinator...")

            while True:

                # =================================================
                # ALWAYS RELOAD DATABASE
                # =================================================

                raw_pb_rows = self.get_unpaired_pb_batches(conn)

                raw_sb_rows = self.get_unpaired_sb_batches(conn)

                # =================================================
                # REMOVE PHYSICAL BATCHES IGNORED THIS RUN
                # =================================================

                pb_rows = self.filter_ignored_batches(
                    raw_pb_rows,
                    ignored_pb_batches,
                )

                sb_rows = self.filter_ignored_batches(
                    raw_sb_rows,
                    ignored_sb_batches,
                )

                print(
                    f"[INFO] Active unpaired PB: "
                    f"{len(pb_rows)} | "
                    f"SB: {len(sb_rows)}"
                )

                # =================================================
                # NOTHING
                # =================================================

                if not pb_rows and not sb_rows:

                    break

                # =================================================
                # ONLY PB
                # =================================================

                if pb_rows and not sb_rows:

                    print("[WAIT] PB batches are waiting " "for SB batches.")

                    break

                # =================================================
                # ONLY SB
                # =================================================

                if sb_rows and not pb_rows:

                    print("[WAIT] SB batches are waiting " "for PB batches.")

                    break

                # =================================================
                # HEADS
                # =================================================

                pb_head = pb_rows[0]
                sb_head = sb_rows[0]

                pb_recipe = self.normalize_recipe(pb_head["recipe_name"])

                sb_recipe = self.normalize_recipe(sb_head["recipe_name"])

                print()
                print("============================================================")

                print(f"[INFO] PB head = " f"{pb_head['batch_no']} | " f"{pb_recipe}")

                print(f"[INFO] SB head = " f"{sb_head['batch_no']} | " f"{sb_recipe}")

                # =================================================
                # SAME RECIPE
                # =================================================

                if pb_recipe == sb_recipe:

                    print("[INFO] SAME COMPLETE RECIPE.")

                    pb_ready = self.get_ready_prefix(
                        pb_rows,
                        pb_recipe,
                        "PB2T",
                    )

                    sb_ready = self.get_ready_prefix(
                        sb_rows,
                        sb_recipe,
                        "SB2T",
                    )

                    pb_count = len(pb_ready)
                    sb_count = len(sb_ready)

                    print(f"[INFO] Ready PB = " f"{pb_count}")

                    print(f"[INFO] Ready SB = " f"{sb_count}")

                    if pb_count == 0 or sb_count == 0:

                        print(
                            "[WAIT] Same recipe exists "
                            "but both sides do not yet "
                            "have a ready batch."
                        )

                        break

                    pair_count = min(
                        pb_count,
                        sb_count,
                    )

                    print(f"[INFO] Creating " f"{pair_count} pair(s).")

                    for index in range(pair_count):

                        pair = self.insert_pair(
                            conn,
                            pb_ready[index],
                            sb_ready[index],
                        )

                        created_pairs.append(dict(pair))

                        print(
                            "[PAIR] "
                            f"Logical={pair['logical_batch_no']} | "
                            f"PB={pair['pb_batch_no']} | "
                            f"SB={pair['sb_batch_no']} | "
                            f"Recipe={pair['recipe_name']}"
                        )

                    continue

                # =================================================
                # DIFFERENT RECIPES
                # =================================================

                print("[TRANSITION] PB and SB have " "different recipes.")

                # -------------------------------------------------
                # CASE A
                #
                # PB recipe exists later in SB queue.
                #
                # Example:
                #
                # PB:
                #   FF
                #
                # SB:
                #   FISH50
                #   FF
                #
                # Ignore FISH50.
                # Then pair FF.
                # -------------------------------------------------

                sb_alignment_index = self.find_recipe_index(
                    sb_rows,
                    pb_recipe,
                )

                if sb_alignment_index is not None and sb_alignment_index > 0:

                    prefix = sb_rows[:sb_alignment_index]

                    # ------------------------------------------------
                    # Do not skip a non-ready physical batch.
                    # ------------------------------------------------

                    not_ready_prefix = [
                        row for row in prefix if not row["ready_for_pairing"]
                    ]

                    if not_ready_prefix:

                        print(
                            "[WAIT] SB contains batches "
                            "before PB's recipe, but at "
                            "least one is not ready."
                        )

                        break

                    print("[ALIGN] PB current recipe " "exists later in SB queue.")

                    print(f"[ALIGN] PB recipe = " f"{pb_recipe}")

                    print(f"[ALIGN] SB alignment index = " f"{sb_alignment_index}")

                    self.ignore_prefix(
                        sb_rows,
                        sb_alignment_index,
                        ignored_sb_batches,
                        "SB2T",
                    )

                    # ------------------------------------------------
                    # VERY IMPORTANT:
                    #
                    # Continue causes DB reload.
                    # The ignored physical batches are filtered
                    # from that reload.
                    # ------------------------------------------------

                    continue

                # =================================================
                # CASE B
                #
                # SB recipe exists later in PB queue.
                #
                # Example:
                #
                # PB:
                #   FISH50
                #   FF
                #
                # SB:
                #   FF
                #
                # Ignore PB FISH50 only if it is genuinely an
                # extra physical batch before SB's current recipe.
                # -------------------------------------------------

                pb_alignment_index = self.find_recipe_index(
                    pb_rows,
                    sb_recipe,
                )

                if pb_alignment_index is not None and pb_alignment_index > 0:

                    prefix = pb_rows[:pb_alignment_index]

                    not_ready_prefix = [
                        row for row in prefix if not row["ready_for_pairing"]
                    ]

                    if not_ready_prefix:

                        print(
                            "[WAIT] PB contains batches "
                            "before SB's recipe, but at "
                            "least one is not ready."
                        )

                        break

                    print("[ALIGN] SB current recipe " "exists later in PB queue.")

                    print(f"[ALIGN] SB recipe = " f"{sb_recipe}")

                    print(f"[ALIGN] PB alignment index = " f"{pb_alignment_index}")

                    self.ignore_prefix(
                        pb_rows,
                        pb_alignment_index,
                        ignored_pb_batches,
                        "PB2T",
                    )

                    continue

                # =================================================
                # CASE C
                #
                # Neither current recipe is available later.
                #
                # Therefore one side has not yet reached the
                # other's recipe.
                #
                # WAIT.
                # =================================================

                print(
                    "[WAIT] Recipes are different and "
                    "no safe alignment point exists."
                )

                print(f"[WAIT] PB recipe = {pb_recipe}")

                print(f"[WAIT] SB recipe = {sb_recipe}")

                print("[WAIT] No physical batch will be " "discarded.")

                break

        print()
        print("[INFO] 2T Pair Coordinator completed.")

        print(f"[INFO] Total new pairs: " f"{len(created_pairs)}")

        print(f"[INFO] Ignored PB physical batches: " f"{len(ignored_pb_batches)}")

        print(f"[INFO] Ignored SB physical batches: " f"{len(ignored_sb_batches)}")

        return created_pairs
