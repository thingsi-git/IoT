from datetime import datetime
from sqlalchemy import text


class PairCoordinator6T:
    """
    N505 JHIKA
    PB6T <-> SB6T Pair Coordinator

    ============================================================
    FINAL 6T PAIRING LOGIC
    ============================================================

    1. Work only from configured pairing_start_ts.

    2. Only physical batches with max_t_flag < 2 are considered.

    3. Only ready_for_pairing = TRUE batches participate.

    4. PB/SB matching uses COMPLETE recipe_name.

       Document number IS INCLUDED.

    5. Pair chronologically.

    6. If both sides have the same complete recipe:

           PB1 <-> SB1
           PB2 <-> SB2
           PB3 <-> SB3

    7. Counts do NOT need to be equal.

       PB = 36
       SB = 30

       Pair 30.
       Remaining PB 6 remain waiting.

    8. If one side contains an extra physical batch from
       another recipe before the recipe currently required
       by the other side, ignore that physical batch.

    9. IGNORE IS PHYSICAL-BATCH BASED.

       Key:
           (batch_no, batch_start)

       Never ignore an entire recipe.

    10. Ignored physical batches:
          - remain in batchqty source table
          - are not deleted
          - t_flag is not modified
          - are not transformed
          - do not create EMPTY pairs

    11. Ignored batches are kept in an in-memory set during
        this coordinator execution.

        Every DB reload filters them.

        Therefore no infinite loop.

    12. If the required recipe has not appeared on the other
        side yet, WAIT.

    13. Once alignment exists, pair normally.

    14. Existing pairs are immutable.

    15. No EMPTY pairs.

    16. PostgreSQL generates logical_batch_no.
    """

    def __init__(
        self,
        engine,
        pairing_start_ts,
        plant_code="N505",
        batch_type="6T",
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
    # LOAD UNPAIRED PB6T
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

            FROM public.vw_jh_pb6t_batch_header h

            WHERE
                h.batch_start >= :pairing_start_ts

                AND h.max_t_flag < 2
                
                AND h.recipe_name IS NOT NULL AND h.recipe_name <> ''

                AND NOT EXISTS
                (
                    SELECT 1
                    FROM public.jh_batch_pair_6t p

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
    # LOAD UNPAIRED SB6T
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

            FROM public.vw_jh_sb6t_batch_header h

            WHERE
                h.batch_start >= :pairing_start_ts

                AND h.max_t_flag < 2

                AND h.recipe_name IS NOT NULL AND h.recipe_name <> ''

                AND NOT EXISTS
                (
                    SELECT 1
                    FROM public.jh_batch_pair_6t p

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
    # FILTER IGNORED PHYSICAL BATCHES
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
    # READY PREFIX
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
    # FIND FIRST RECIPE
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
                "6T COMPLETE RECIPE MISMATCH: " f"PB={pb_recipe} | " f"SB={sb_recipe}"
            )

        query = text("""
            INSERT INTO public.jh_batch_pair_6t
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

            raise RuntimeError("6T pair insertion failed.")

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

        print(f"[IGNORE] {stage_name} source rows remain " "untouched.")

    # ============================================================
    # MAIN
    # ============================================================

    def create_pairs(self):

        created_pairs = []

        # --------------------------------------------------------
        # INDIVIDUAL PHYSICAL BATCHES ONLY
        # --------------------------------------------------------

        ignored_pb_batches = set()
        ignored_sb_batches = set()

        with self.engine.begin() as conn:

            # ----------------------------------------------------
            # Prevent concurrent coordinators.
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

            print("\n[INFO] Starting 6T " "PB/SB Pair Coordinator...")

            while True:

                # =================================================
                # RELOAD FROM DATABASE
                # =================================================

                raw_pb_rows = self.get_unpaired_pb_batches(conn)

                raw_sb_rows = self.get_unpaired_sb_batches(conn)

                # =================================================
                # FILTER PHYSICAL BATCHES IGNORED THIS RUN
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

                    print("[WAIT] PB batches are waiting " "for SB.")

                    break

                # =================================================
                # ONLY SB
                # =================================================

                if sb_rows and not pb_rows:

                    print("[WAIT] SB batches are waiting " "for PB.")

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
                # SAME COMPLETE RECIPE
                # =================================================

                if pb_recipe == sb_recipe:

                    print("[INFO] SAME COMPLETE RECIPE.")

                    pb_ready = self.get_ready_prefix(
                        pb_rows,
                        pb_recipe,
                        "PB6T",
                    )

                    sb_ready = self.get_ready_prefix(
                        sb_rows,
                        sb_recipe,
                        "SB6T",
                    )

                    pb_count = len(pb_ready)
                    sb_count = len(sb_ready)

                    print(f"[INFO] Ready PB = " f"{pb_count}")

                    print(f"[INFO] Ready SB = " f"{sb_count}")

                    if pb_count == 0 or sb_count == 0:

                        print("[WAIT] Same recipe exists " "but one side is not ready.")

                        break

                    pair_count = min(
                        pb_count,
                        sb_count,
                    )

                    print(f"[INFO] Creating " f"{pair_count} pair(s).")

                    for index in range(pair_count):

                        pb_row = pb_ready[index]
                        sb_row = sb_ready[index]

                        pair = self.insert_pair(
                            conn,
                            pb_row,
                            sb_row,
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

                # =================================================
                # CASE A
                #
                # PB recipe exists later in SB.
                #
                # Example from your actual data:
                #
                # PB:
                #   45107 FF 24/3
                #
                # SB:
                #   45270 FISH...000050
                #   45271 FF 24/3
                #
                # 45270 is an extra SB physical batch.
                #
                # Ignore 45270.
                #
                # Then:
                #
                # PB 45107 <-> SB 45271
                # =================================================

                sb_alignment_index = self.find_recipe_index(
                    sb_rows,
                    pb_recipe,
                )

                if sb_alignment_index is not None and sb_alignment_index > 0:

                    prefix = sb_rows[:sb_alignment_index]

                    not_ready_prefix = [
                        row for row in prefix if not row["ready_for_pairing"]
                    ]

                    if not_ready_prefix:

                        print(
                            "[WAIT] SB has physical batches "
                            "before PB's recipe, but at "
                            "least one is not ready."
                        )

                        break

                    print("[ALIGN] PB recipe found later " "in SB queue.")

                    print(f"[ALIGN] Target recipe = " f"{pb_recipe}")

                    print(f"[ALIGN] Alignment index = " f"{sb_alignment_index}")

                    self.ignore_prefix(
                        sb_rows,
                        sb_alignment_index,
                        ignored_sb_batches,
                        "SB6T",
                    )

                    # ------------------------------------------------
                    # IMPORTANT:
                    #
                    # On the next iteration the database is queried
                    # again, but ignored physical batches are filtered.
                    #
                    # Therefore 45270 cannot cause a loop.
                    # ------------------------------------------------

                    continue

                # =================================================
                # CASE B
                #
                # SB recipe exists later in PB.
                # =================================================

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
                            "[WAIT] PB has physical batches "
                            "before SB's recipe, but at "
                            "least one is not ready."
                        )

                        break

                    print("[ALIGN] SB recipe found later " "in PB queue.")

                    print(f"[ALIGN] Target recipe = " f"{sb_recipe}")

                    print(f"[ALIGN] Alignment index = " f"{pb_alignment_index}")

                    self.ignore_prefix(
                        pb_rows,
                        pb_alignment_index,
                        ignored_pb_batches,
                        "PB6T",
                    )

                    continue

                # =================================================
                # CASE C
                #
                # Neither recipe appears later.
                #
                # We cannot safely align.
                #
                # WAIT.
                # =================================================

                print("[WAIT] Different recipes and " "no safe alignment exists.")

                print(f"[WAIT] PB recipe = " f"{pb_recipe}")

                print(f"[WAIT] SB recipe = " f"{sb_recipe}")

                print("[WAIT] No physical batch will " "be discarded.")

                break

        print()
        print("[INFO] 6T Pair Coordinator completed.")

        print(f"[INFO] Total new pairs: " f"{len(created_pairs)}")

        print(f"[INFO] Ignored PB physical batches: " f"{len(ignored_pb_batches)}")

        print(f"[INFO] Ignored SB physical batches: " f"{len(ignored_sb_batches)}")

        return created_pairs
