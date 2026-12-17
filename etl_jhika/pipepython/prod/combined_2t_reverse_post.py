# ============================================================
# combined_2t_reverse_post.py
# ============================================================

import os
import json
import psycopg2
from psycopg2 import extras

import requests
from requests.auth import HTTPBasicAuth

from datetime import datetime

from mail import ErrorNotificationService

email = ErrorNotificationService()

curr_file_path = os.path.abspath(__file__)


# ============================================================
# SAP CONFIGURATION
# ============================================================

zplc_rev_posting_url = "http://ibgsaps4prd.abisexport.com:8001/sap/opu/odata/SAP/ZPLC_SAP_AUTOMATION_SRV/PLCReversePostingSet"

username = "IBGEFFORT"
password = "iBgPLC@cs25"


# ============================================================
# SAFETY SWITCH
# ============================================================

# True  = construct and validate payload only
# False = actually post to SAP
#
# KEEP THIS TRUE FOR INITIAL TESTING.
#
DRY_RUN = False


# ============================================================
# DATABASE CLASS
# ============================================================


class Database:

    def __init__(self):

        self.host = "127.0.0.1"
        self.database = "ibg_jhika"
        self.user = "postgres"
        self.password = "Nmnv@12021976"
        self.port = 5432

        self.connection = None
        self.cursor = None

    def connect(self):

        try:

            self.connection = psycopg2.connect(
                host=self.host,
                database=self.database,
                user=self.user,
                password=self.password,
                port=self.port,
            )

            self.cursor = self.connection.cursor(cursor_factory=extras.DictCursor)

            print("[DB-INFO] Main database connected")

        except Exception as e:

            print(f"[DB-ERROR] Database connection failed: {e}")

            raise

    def close(self):

        if self.cursor:

            self.cursor.close()

        if self.connection:

            self.connection.close()

        print("[DB-INFO] Database connection closed")

    def execute_query(self, query, params=None):

        try:

            self.cursor.execute(query, params)

            if query.strip().upper().startswith("SELECT"):

                return self.cursor.fetchall()

            else:

                self.connection.commit()

                return self.cursor.rowcount

        except Exception as e:

            self.connection.rollback()

            print(f"[DB-ERROR] Query failed: {e}")

            raise


# ============================================================
# ITACHI DATABASE
# ============================================================


class ItachiDB:

    def __init__(self):

        self.host = "127.0.0.1"
        self.database = "ibg_itachi"
        self.user = "postgres"
        self.password = "Nmnv@12021976"
        self.port = 5432

        self.connection = None
        self.cursor = None

    def connect(self):

        self.connection = psycopg2.connect(
            host=self.host,
            database=self.database,
            user=self.user,
            password=self.password,
            port=self.port,
        )

        self.cursor = self.connection.cursor(cursor_factory=extras.DictCursor)

        print("[ITACHI-DB] Recipe database connected")

    def close(self):

        if self.cursor:

            self.cursor.close()

        if self.connection:

            self.connection.close()

    def execute_query(self, query, params=None):

        self.cursor.execute(query, params)

        return self.cursor.fetchall()


# ============================================================
# COMBINED 2T REVERSE POSTING
# ============================================================


class CombinedReversePosting2T:

    def __init__(self, plant_code="N505"):

        self.plant_code = plant_code
        self.line = "2t_combined"

    # ========================================================
    # GET READY PAIRS
    # ========================================================

    def get_ready_pairs(self):

        db = None

        try:

            db = Database()
            db.connect()

            query = """

                SELECT

                    pair_id,
                    logical_batch_no,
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

                    sap_status,
                    sap_attempt_count,
                    sap_last_error,

                    paired_at,
                    transformed_at,
                    posted_at,

                    created_at,
                    updated_at

                FROM public.jh_batch_pair_2t

                WHERE
                    
                    plant_code = %s

                    AND batch_type = '2T'

                    AND sap_status = 'READY'

                ORDER BY
                    logical_batch_no;

            """

            rows = db.execute_query(
                query,
                (self.plant_code,),
            )

            print(f"[INFO] READY 2T combined pairs found: " f"{len(rows)}")

            return rows

        except Exception as e:

            print(
                "[ERROR] Getting READY 2T pairs failed:",
                e,
            )

            email.send_email(
                filename=curr_file_path,
                message=("[ERROR] get_ready_pairs 2T\n" + str(e)),
            )

            return []

        finally:

            if db:
                db.close()

    # ========================================================
    # UPDATE PAIR STATUS
    # ========================================================

    def update_pair_status(self, pair_id, status, error_message=None,):

        db = None

        try:

            db = Database()
            db.connect()

            # ------------------------------------------------
            # POSTING
            # ------------------------------------------------

            if status == "POSTING":

                query = """

                    UPDATE public.jh_batch_pair_2t

                    SET

                        sap_status = 'POSTING',

                        sap_attempt_count =
                            COALESCE(
                                sap_attempt_count,
                                0
                            ) + 1,

                        sap_last_error = NULL,

                        updated_at = NOW()

                    WHERE pair_id = %s;

                """

                db.execute_query(
                    query,
                    (pair_id,),
                )

            # ------------------------------------------------
            # POSTED
            # ------------------------------------------------

            elif status == "POSTED":

                query = """

                    UPDATE public.jh_batch_pair_2t

                    SET

                        sap_status = 'POSTED',

                        pair_status = 'POSTED',

                        sap_last_error = NULL,

                        posted_at = NOW(),

                        updated_at = NOW()

                    WHERE pair_id = %s;

                """

                db.execute_query(
                    query,
                    (pair_id,),
                )

            # ------------------------------------------------
            # SAP ERROR
            # ------------------------------------------------

            elif status == "SAP_ERROR":

                query = """

                    UPDATE public.jh_batch_pair_2t

                    SET

                        sap_status = 'ERROR',

                        pair_status = 'SAP_ERROR',

                        sap_last_error = %s,

                        updated_at = NOW()

                    WHERE pair_id = %s;

                """

                db.execute_query(
                    query,
                    (
                        error_message,
                        pair_id,
                    ),
                )

            else:

                raise ValueError(f"Unsupported SAP status: {status}")

        except Exception as e:

            print(
                "[ERROR] Updating 2T pair status failed:",
                e,
            )

            raise

        finally:

            if db:
                db.close()

    # ========================================================
    # FETCH PB2T BRONZE
    # ========================================================

    def get_pb_bronze_batch(
        self,
        batch_no,
        recipe_name,
    ):

        db = None

        try:

            db = Database()
            db.connect()

            query = """

                SELECT *

                FROM public.jh_bz_batchqty_pb2t

                WHERE

                    batch_no = %s

                    AND recipe_name = %s

                ORDER BY ts DESC

                LIMIT 1;

            """

            rows = db.execute_query(
                query,
                (
                    batch_no,
                    recipe_name,
                ),
            )

            if rows:

                return dict(rows[0])

            return None

        except Exception as e:

            print(
                "[ERROR] PB2T bronze fetch failed:",
                e,
            )

            raise

        finally:

            if db:
                db.close()

    # ========================================================
    # FETCH SB2T BRONZE
    # ========================================================

    def get_sb_bronze_batch(
        self,
        batch_no,
        recipe_name,
    ):

        db = None

        try:

            db = Database()
            db.connect()

            query = """

                SELECT *

                FROM public.jh_bz_batchqty_sb2t

                WHERE

                    batch_no = %s

                    AND recipe_name = %s

                ORDER BY ts DESC

                LIMIT 1;

            """

            rows = db.execute_query(
                query,
                (
                    batch_no,
                    recipe_name,
                ),
            )

            if rows:

                return dict(rows[0])

            return None

        except Exception as e:

            print(
                "[ERROR] SB2T bronze fetch failed:",
                e,
            )

            raise

        finally:

            if db:
                db.close()

    # ========================================================
    # PROCESS BATCH ROW
    #
    # Same structure as 6T.
    #
    # Bronze rows are already converted to dictionaries,
    # but this method keeps the processing flow explicit.
    # ========================================================

    def process_batch_row(
        self,
        row,
    ):

        print("\n  [INFO] Processing 2T batch data...")

        if not row:

            return None

        if isinstance(
            row,
            dict,
        ):

            return dict(row)

        try:

            return dict(row)

        except Exception as e:

            print(
                "[ERROR] Could not convert 2T batch row " "to dict:",
                e,
            )

            return None

    # ========================================================
    # PROCESS SAP RECIPE
    #
    # Exact recipe match first.
    # LIKE fallback second.
    #
    # Recipe name is ALWAYS taken dynamically from the pair.
    # ========================================================

    def process_json_recipe(
        self,
        recipe_name,
    ):

        print("\n  [INFO] Processing 2T recipe data...")

        itachi = None

        try:

            itachi = ItachiDB()
            itachi.connect()

            if not recipe_name:

                print("  [WARNING] No recipe name found.")

                return None

            # ------------------------------------------------
            # EXACT MATCH
            # ------------------------------------------------

            query = """

                SELECT recipe

                FROM from_sap_string_recipe

                WHERE recipe_name = %s

                LIMIT 1;

            """

            print(
                "  [INFO] Looking for exact SAP recipe:",
                recipe_name,
            )

            result = itachi.execute_query(
                query,
                (recipe_name,),
            )

            # ------------------------------------------------
            # LIKE FALLBACK
            # ------------------------------------------------

            if not result:

                print("  [WARNING] Exact SAP recipe not found.")

                print(
                    "  [INFO] Trying LIKE:",
                    recipe_name,
                )

                query = """

                    SELECT recipe

                    FROM from_sap_string_recipe

                    WHERE recipe_name LIKE %s

                    ORDER BY recipe_name

                    LIMIT 1;

                """

                result = itachi.execute_query(
                    query,
                    (recipe_name + "%",),
                )

            if not result:

                print(
                    "  [WARNING] SAP recipe not found:",
                    recipe_name,
                )

                return None

            json_string = result[0][0]

            # ------------------------------------------------
            # ALREADY DICT
            # ------------------------------------------------

            if isinstance(
                json_string,
                dict,
            ):

                return json_string

            # ------------------------------------------------
            # JSON STRING
            # ------------------------------------------------

            try:

                sap_dict = json.loads(json_string)

                return sap_dict

            except json.JSONDecodeError as e:

                print(
                    "  [ERROR] Error decoding SAP recipe JSON:",
                    e,
                )

                return None

        except Exception as e:

            print(
                "  [ERROR] Error while processing " "2T SAP recipe:",
                e,
            )

            raise

        finally:

            if itachi:
                itachi.close()

    # ========================================================
    # PROPAGATE VIRTUAL BIN DETAILS
    #
    # Generic implementation.
    #
    # Example:
    #
    # s1_sm101_1_virtual:
    #
    #     ~s1_sm101_2-SM12
    #
    # Result:
    #
    # s1_sm101_2_mat
    # s1_sm101_2_matname
    # s1_sm101_2_matname2
    # s1_sm101_2_group
    # s1_sm101_2_seq
    # s1_sm101_2_ff
    # s1_sm101_2_cf
    # s1_sm101_2_code = SM12
    #
    # For multiple virtual bins:
    #
    # source
    #   -> target1
    #   -> target2
    #   -> target3
    #
    # all targets receive the source recipe metadata while
    # their physical bin code comes from the virtual mapping.
    # ========================================================

    def propagate_virtual_bin_details(
        self,
        data,
    ):

        if not isinstance(
            data,
            dict,
        ):

            print("  [INFO] SAP recipe is not a dictionary.")

            return data

        print("\n  [INFO] Propagating virtual bin details...")

        fields = [
            "mat",
            "matname",
            "matname2",
            "group",
            "check1",
            "check2",
            "seq",
            "ff",
            "cf",
        ]

        mapping_count = 0

        # ----------------------------------------------------
        # Snapshot is important because new keys are added
        # while propagation is happening.
        # ----------------------------------------------------

        for key, value in list(data.items()):

            key = str(key)

            if not key.endswith("_virtual"):

                continue

            if value is None:

                continue

            virtual_value = str(value).strip()

            if not virtual_value:

                continue

            source_key = key[: -len("_virtual")]

            print(f"  [INFO] Processing {key}: " f"{virtual_value}")

            entries = virtual_value.split("~")

            for entry in entries:

                entry = entry.strip()

                if not entry:

                    continue

                if "-" not in entry:

                    print("  [WARNING] Invalid virtual-bin " f"entry '{entry}'")

                    continue

                # ------------------------------------------------
                # rsplit protects target names containing '-'
                # ------------------------------------------------

                target_key, target_code = entry.rsplit(
                    "-",
                    1,
                )

                target_key = target_key.strip()
                target_code = target_code.strip()

                if not target_key:

                    continue

                print(
                    f"  [INFO] Virtual mapping: "
                    f"{source_key} -> "
                    f"{target_key} "
                    f"code: {target_code}"
                )

                # ------------------------------------------------
                # COPY RECIPE METADATA
                # ------------------------------------------------

                for field in fields:

                    source_field = f"{source_key}_{field}"

                    target_field = f"{target_key}_{field}"

                    source_value = data.get(source_field)

                    # Do not overwrite an explicitly
                    # populated target field.
                    if not data.get(target_field):

                        data[target_field] = source_value

                # ------------------------------------------------
                # VIRTUAL BIN CODE
                #
                # Virtual definition is authoritative.
                # ------------------------------------------------

                if target_code:

                    data[f"{target_key}_code"] = target_code

                mapping_count += 1

        print(f"  [INFO] Virtual mappings propagated: " f"{mapping_count}")

        print("  [INFO] Finished virtual-bin propagation.")

        return data

    # ========================================================
    # RESOLVE VIRTUAL BIN
    #
    # Kept for compatibility with the older 2T flow.
    #
    # IMPORTANT:
    # For multiple virtual-bin definitions, this method
    # returns the first virtual target only.
    #
    # build_sb_items/build_pb_items below use the actual
    # mapped recipe slots, so multiple virtual targets are
    # handled correctly there.
    # ========================================================

    def resolve_virtual_bin(
        self,
        sap_dict,
        sap_key,
    ):

        virtual_key = f"{sap_key}_virtual"

        virtual_value = sap_dict.get(virtual_key)

        if not virtual_value:

            return sap_key

        virtual_value = str(virtual_value).strip()

        for entry in virtual_value.split("~"):

            entry = entry.strip()

            if not entry:

                continue

            if "-" not in entry:

                continue

            target_key, target_code = entry.rsplit(
                "-",
                1,
            )

            target_key = target_key.strip()

            if target_key:

                return target_key

        return sap_key

    # ========================================================
    # PB2T ITEMS
    # ========================================================

    def build_pb_items(
        self,
        pb_row,
        sap_dict,
    ):

        print("\n[STEP] Processing PB2T batch row...")

        items = []

        # ----------------------------------------------------
        # 2T PB PHYSICAL BIN -> SAP RECIPE SLOT
        # ----------------------------------------------------

        PB_MAPPING = {
            # P1
            1: "p1_b01",
            2: "p1_b02",
            3: "p1_b03",
            4: "p1_b04",
            # P2
            5: "p2_b05",
            6: "p2_b06",
            7: "p2_b10",
            8: "p2_b11",
            9: "p2_b14",
            10: "p2_b15",
            # P3
            11: "p3_b07",
            12: "p3_b08",
            13: "p3_b09",
            14: "p3_b12",
            15: "p3_b13",
            16: "p3_b16",
            17: "p3_b17",
            # P4
            18: "p4_a101_1",
            19: "p4_a101_4",
        }

        for bin_no in range(
            1,
            20,
        ):

            qty = pb_row.get(f"bin{bin_no}_lockwt")

            if qty is None:

                continue

            try:

                qty = float(qty)

            except (
                TypeError,
                ValueError,
            ):

                print(f"[WARNING] Invalid PB2T quantity " f"bin{bin_no}: {qty}")

                continue

            if qty == 0:

                continue

            sap_key = PB_MAPPING.get(bin_no)

            # ------------------------------------------------
            # NO SAP MAPPING
            # ------------------------------------------------

            if not sap_key:

                item = {
                    "itemNo": bin_no,
                    "itemMatnr": "",
                    "itemQuantity": round(
                        qty,
                        3,
                    ),
                    "itemMeins": "KG",
                    "matname": (
                        pb_row.get(f"bin{bin_no}_name")
                        or pb_row.get(f"bin{bin_no}_matdesc")
                        or ""
                    ),
                    "matname2": "",
                    "bin": "",
                    "bin1Check1": "",
                    "bin1Check2": "",
                    "flag1": None,
                    "flag2": None,
                    "flag3": None,
                    "flag4": None,
                    "flag5": None,
                }

                items.append(item)

                print(
                    f"[PB ITEM] source_bin={bin_no} "
                    f"sap_key=None "
                    f"sap_bin= "
                    f"qty={qty}"
                )

                continue

            # ------------------------------------------------
            # IMPORTANT:
            #
            # Do NOT blindly resolve the virtual source here.
            #
            # propagate_virtual_bin_details() has already
            # populated target recipe slots.
            #
            # The physical PB mapping therefore uses the
            # physical SAP recipe slot directly.
            # ------------------------------------------------

            matnr = sap_dict.get(
                f"{sap_key}_mat",
                "",
            )

            matname = (
                sap_dict.get(f"{sap_key}_matname")
                or pb_row.get(f"bin{bin_no}_name")
                or pb_row.get(f"bin{bin_no}_matdesc")
                or ""
            )

            matname2 = sap_dict.get(
                f"{sap_key}_matname2",
                "",
            )

            bin_code = sap_dict.get(
                f"{sap_key}_code",
                "",
            )

            check1 = sap_dict.get(
                f"{sap_key}_check1",
                "",
            )

            check2 = sap_dict.get(
                f"{sap_key}_check2",
                "",
            )

            flag1 = sap_dict.get(
                f"{sap_key}_flag1",
                None,
            )

            flag2 = sap_dict.get(
                f"{sap_key}_flag2",
                None,
            )

            flag3 = sap_dict.get(
                f"{sap_key}_flag3",
                None,
            )

            flag4 = sap_dict.get(
                f"{sap_key}_flag4",
                None,
            )

            flag5 = sap_dict.get(
                f"{sap_key}_flag5",
                None,
            )

            # ------------------------------------------------
            # DIR~ RECIPE-DRIVEN QUANTITY
            # ------------------------------------------------

            if matname2 and "DIR~" in str(matname2).upper():

                recipe_qty = sap_dict.get(f"{sap_key}_tot")

                try:

                    if recipe_qty is not None:

                        qty = float(recipe_qty)

                except (
                    TypeError,
                    ValueError,
                ):

                    pass

            item = {
                "itemNo": bin_no,
                "itemMatnr": matnr,
                "itemQuantity": round(
                    qty,
                    3,
                ),
                "itemMeins": "KG",
                "matname": matname,
                "matname2": matname2,
                "bin": bin_code,
                "bin1Check1": check1,
                "bin1Check2": check2,
                "flag1": flag1,
                "flag2": flag2,
                "flag3": flag3,
                "flag4": flag4,
                "flag5": flag5,
            }

            items.append(item)

            print(
                f"[PB ITEM] "
                f"source_bin={bin_no} "
                f"sap_key={sap_key} "
                f"sap_bin={bin_code} "
                f"qty={qty}"
            )

        return items

    # ========================================================
    # SB2T ITEMS
    # ========================================================

    def build_sb_items(
        self,
        sb_row,
        sap_dict,
    ):

        print("\n[STEP] Processing SB2T batch row...")

        items = []

        # ----------------------------------------------------
        # 2T SB PHYSICAL BIN -> SAP RECIPE SLOT
        # ----------------------------------------------------

        SB_MAPPING = {
            # S1
            1: "s1_sm101_1",
            2: "s1_sm101_2",
            # S2
            3: "s2_m102_1",
            4: "s2_m102_2",
            5: "s2_m102_3",
            6: "s2_m102_4",
            # S3
            7: "s3_main_hopp",
            # S5
            8: "s5_a101_2",
            9: "s5_a101_3",
        }

        for bin_no in range(
            1,
            10,
        ):

            qty = sb_row.get(f"bin{bin_no}_lockwt")

            if qty is None:

                continue

            try:

                qty = float(qty)

            except (
                TypeError,
                ValueError,
            ):

                print(f"[WARNING] Invalid SB2T quantity " f"bin{bin_no}: {qty}")

                continue

            if qty == 0:

                continue

            sap_key = SB_MAPPING.get(bin_no)

            # ------------------------------------------------
            # NO SAP MAPPING
            # ------------------------------------------------

            if not sap_key:

                item = {
                    "itemNo": bin_no,
                    "itemMatnr": "",
                    "itemQuantity": round(
                        qty,
                        3,
                    ),
                    "itemMeins": "KG",
                    "matname": (
                        sb_row.get(f"bin{bin_no}_name")
                        or sb_row.get(f"bin{bin_no}_matdesc")
                        or ""
                    ),
                    "matname2": "",
                    "bin": "",
                    "bin1Check1": "",
                    "bin1Check2": "",
                    "flag1": None,
                    "flag2": None,
                    "flag3": None,
                    "flag4": None,
                    "flag5": None,
                }

                items.append(item)

                print(
                    f"[SB ITEM] "
                    f"source_bin={bin_no} "
                    f"sap_key=None "
                    f"sap_bin= "
                    f"qty={qty}"
                )

                continue

            # ------------------------------------------------
            # SAP METADATA
            #
            # Virtual propagation has already populated the
            # target recipe slots.
            # ------------------------------------------------

            matnr = sap_dict.get(
                f"{sap_key}_mat",
                "",
            )

            matname = (
                sap_dict.get(f"{sap_key}_matname")
                or sb_row.get(f"bin{bin_no}_name")
                or sb_row.get(f"bin{bin_no}_matdesc")
                or ""
            )

            matname2 = sap_dict.get(
                f"{sap_key}_matname2",
                "",
            )

            bin_code = sap_dict.get(
                f"{sap_key}_code",
                "",
            )

            check1 = sap_dict.get(
                f"{sap_key}_check1",
                "",
            )

            check2 = sap_dict.get(
                f"{sap_key}_check2",
                "",
            )

            flag1 = sap_dict.get(
                f"{sap_key}_flag1",
                None,
            )

            flag2 = sap_dict.get(
                f"{sap_key}_flag2",
                None,
            )

            flag3 = sap_dict.get(
                f"{sap_key}_flag3",
                None,
            )

            flag4 = sap_dict.get(
                f"{sap_key}_flag4",
                None,
            )

            flag5 = sap_dict.get(
                f"{sap_key}_flag5",
                None,
            )

            # ------------------------------------------------
            # DIR~ RECIPE-DRIVEN QUANTITY
            # ------------------------------------------------

            if matname2 and "DIR~" in str(matname2).upper():

                recipe_qty = sap_dict.get(f"{sap_key}_tot")

                try:

                    if recipe_qty is not None:

                        qty = float(recipe_qty)

                except (
                    TypeError,
                    ValueError,
                ):

                    pass

            item = {
                "itemNo": bin_no,
                "itemMatnr": matnr,
                "itemQuantity": round(
                    qty,
                    3,
                ),
                "itemMeins": "KG",
                "matname": matname,
                "matname2": matname2,
                "bin": bin_code,
                "bin1Check1": check1,
                "bin1Check2": check2,
                "flag1": flag1,
                "flag2": flag2,
                "flag3": flag3,
                "flag4": flag4,
                "flag5": flag5,
            }

            items.append(item)

            print(
                f"[SB ITEM] "
                f"source_bin="
                f"{sb_row.get(f'bin{bin_no}_name') or bin_no} "
                f"sap_key={sap_key} "
                f"sap_bin={bin_code} "
                f"qty={qty}"
            )

        return items

    # ========================================================
    # Manual ITEMS
    # ========================================================

    def manual_items(self, sap_dict):
        print("\n[STEP] Processing manual items...")
        
        items = []
        
        for i in range(1, 9):
            man_mat = sap_dict.get(f"man{i}_mat", "")
            man_tot = sap_dict.get(f"man{i}_tot", 0)
            man_matname = sap_dict.get(f"man{i}_matname", "")
            man_matname2= sap_dict.get(f"man{i}_matname2", "")
            man_code = sap_dict.get(f"man{i}_code", "")
            man_check1 = sap_dict.get(f"man{i}_check1", "")
            man_check2 = sap_dict.get(f"man{i}_check2", "")

            if man_code and man_tot > 0:
                items.append({
                    "itemNo": i,
                    "itemMatnr": man_mat,
                    "itemQuantity": man_tot,
                    "itemMeins": "KG",
                    "matname": man_matname,
                    "matname2": man_matname2,
                    "bin": man_code,
                    "bin1Check1": man_check1,
                    "bin1Check2": man_check2
                })
        
        return items

    # ========================================================
    # MERGE ITEMS
    # ========================================================

    def merge_items(
        self,
        pb_items,
        sb_items,
        manual_items
    ):

        items = []

        items.extend(pb_items)

        items.extend(sb_items)
        
        items.extend(manual_items)

        # ----------------------------------------------------
        # Final item numbering is assigned only after PB + SB
        # are merged.
        # ----------------------------------------------------

        for index, item in enumerate(
            items,
            start=1,
        ):

            item["itemNo"] = index

        return items

    # ========================================================
    # HEADER EXCLUSION RULES
    #
    # Currently intentionally empty.
    #
    # If later confirmed:
    #
    #     "OIL"
    #     "WATER"
    #
    # can be added without changing item generation.
    # ========================================================

    HEADER_EXCLUDED_WORDS = []

    def is_header_excluded(
        self,
        item,
    ):

        matname = str(
            item.get(
                "matname",
                "",
            )
        ).upper()

        matname2 = str(
            item.get(
                "matname2",
                "",
            )
        ).upper()

        for word in self.HEADER_EXCLUDED_WORDS:

            if word in matname:

                return True

            if word in matname2:

                return True

        return False

    # ========================================================
    # IDENTIFY SB PRIMARY
    #
    # 2T-specific primary logic.
    # ========================================================

    def is_sb_primary_quantity(
        self,
        item,
    ):

        matname = str(
            item.get(
                "matname",
                "",
            )
        ).upper()

        matname2 = str(
            item.get(
                "matname2",
                "",
            )
        ).upper()

        item_matnr = str(
            item.get(
                "itemMatnr",
                "",
            )
        ).upper()

        # ----------------------------------------------------
        # Recipe description
        # ----------------------------------------------------

        if "TOTAL OF PRIMARY" in matname2:

            return True

        # ----------------------------------------------------
        # Existing recipe naming convention
        # ----------------------------------------------------

        if matname.endswith("~202"):

            return True

        # ----------------------------------------------------
        # 2T primary material
        # ----------------------------------------------------

        if item_matnr == "2TONMAT1":

            return True

        return False

    # ========================================================
    # HEADER QUANTITY
    # ========================================================

    def calculate_header_quantity(
        self,
        items,
    ):

        total = 0.0

        for item in items:

            # ------------------------------------------------
            # Primary quantity is excluded from header.
            # ------------------------------------------------

            if self.is_sb_primary_quantity(item):

                continue

            # ------------------------------------------------
            # Explicit header exclusions
            # ------------------------------------------------

            if self.is_header_excluded(item):

                continue

            total += item.get("itemQuantity") or 0

        return round(
            total,
            3,
        )

    # ========================================================
    # PRIMARY QUANTITY
    # ========================================================

    def calculate_primary_quantity(
        self,
        items,
    ):

        total = 0.0

        for item in items:

            if self.is_sb_primary_quantity(item):

                total += item.get("itemQuantity") or 0

        return round(
            total,
            3,
        )

    # ========================================================
    # NON-PRIMARY QUANTITY
    # ========================================================

    def calculate_non_primary_quantity(
        self,
        items,
    ):

        total = 0.0

        for item in items:

            if self.is_sb_primary_quantity(item):

                continue

            total += item.get("itemQuantity") or 0

        return round(
            total,
            3,
        )

    # ========================================================
    # CALCULATE BRONZE TOTAL
    #
    # Used only for validation/debugging.
    # ========================================================

    def calculate_bronze_row_total(
        self,
        row,
        prefix="bin",
        max_bins=25,
    ):

        total = 0.0

        for bin_no in range(
            1,
            max_bins + 1,
        ):

            value = row.get(f"{prefix}{bin_no}_lockwt")

            if value is None:

                continue

            try:

                total += float(value)

            except (
                TypeError,
                ValueError,
            ):

                continue

        return round(
            total,
            3,
        )

    # ========================================================
    # VALIDATE PAYLOAD QUANTITY
    #
    # This does not alter the quantities.
    # It only verifies that generated item quantities match
    # the source bronze quantities.
    # ========================================================

    def validate_payload_quantity(
        self,
        pb_row,
        sb_row,
        items,
    ):

        print("\n[VALIDATION] Checking payload quantities...")

        pb_total = self.calculate_bronze_row_total(
            pb_row,
            max_bins=19,
        )

        sb_total = self.calculate_bronze_row_total(
            sb_row,
            max_bins=9,
        )

        bronze_total = round(
            pb_total + sb_total,
            3,
        )

        payload_total = round(
            sum(
                float(item.get("itemQuantity", 0,) or 0)
                for item in items
                if item.get("bin1Check1")!='MANUAL'
            ),
            3,
        )

        difference = round(
            bronze_total - payload_total,
            3,
        )

        print(
            "[VALIDATION] PB bronze total :",
            pb_total,
        )

        print(
            "[VALIDATION] SB bronze total :",
            sb_total,
        )

        print(
            "[VALIDATION] Bronze total     :",
            bronze_total,
        )

        print(
            "[VALIDATION] Payload total    :",
            payload_total,
        )

        print(
            "[VALIDATION] Difference       :",
            difference,
        )

        # ----------------------------------------------------
        # Tolerance only for floating-point representation.
        # ----------------------------------------------------

        if abs(difference) > 0.01:
            raise Exception(
                "2T payload quantity validation failed: "
                f"bronze={bronze_total}, "
                f"payload={payload_total}, "
                f"difference={difference}"
            )

        print("[VALIDATION] Quantity validation PASSED")
        
        return {
            "pb_bronze_total": pb_total,
            "sb_bronze_total": sb_total,
            "bronze_total": bronze_total,
            "payload_total": payload_total,
            "difference": difference,
        }

    # ========================================================
    # CONSTRUCT COMBINED JSON
    # ========================================================

    def construct_json(
        self,
        pair,
        pb_row,
        sb_row,
        sap_dict,
    ):

        print("\n  [INFO] Constructing combined 2T JSON...")

        # ----------------------------------------------------
        # PB ITEMS
        # ----------------------------------------------------

        pb_items = self.build_pb_items(
            pb_row,
            sap_dict,
        )

        # ----------------------------------------------------
        # SB ITEMS
        # ----------------------------------------------------

        sb_items = self.build_sb_items(
            sb_row,
            sap_dict,
        )
        
        # ----------------------------------------------------
        # MANUAL ITEMS
        # ----------------------------------------------------

        manual_items = self.manual_items(
            sap_dict
        )

        # ----------------------------------------------------
        # MERGE
        # ----------------------------------------------------

        items = self.merge_items(
            pb_items,
            sb_items,
            manual_items
        )

        # ----------------------------------------------------
        # VALIDATE GENERATED ITEMS
        # ----------------------------------------------------

        validation = self.validate_payload_quantity(
            pb_row,
            sb_row,
            items,
        )

        # ----------------------------------------------------
        # HEADER QUANTITY
        # ----------------------------------------------------

        quantity = self.calculate_header_quantity(items)

        # ----------------------------------------------------
        # PRIMARY QUANTITY
        # ----------------------------------------------------

        primary_quantity = self.calculate_primary_quantity(items)

        # ----------------------------------------------------
        # NON-PRIMARY QUANTITY
        # ----------------------------------------------------

        non_primary_quantity = self.calculate_non_primary_quantity(items)

        # ====================================================
        # TIMESTAMP
        # ====================================================

        ts = pb_row.get("ts")

        if ts:

            if isinstance(
                ts,
                datetime,
            ):

                ts = ts.strftime("%Y-%m-%d %H:%M:%S")

            else:

                ts = str(ts)

            try:

                date_part, time_part = ts.split(
                    " ",
                    1,
                )

            except ValueError:

                date_part = ""
                time_part = ""

        else:

            date_part = ""
            time_part = ""

        # ====================================================
        # RECIPE / DOCUMENT INFORMATION
        #
        # ALWAYS derived from the current pair recipe.
        #
        # Example:
        #
        # FIN-30-4~F-30-4-~20265050000043
        #
        # recipe_number = 20265050000043
        # year          = 2026
        # doc_number    = 5050000043
        #
        # Another recipe will automatically produce its own
        # year and document number.
        # ====================================================

        recipe_name = pair["recipe_name"]

        if "~" in recipe_name:

            recipe_number = recipe_name.split("~")[-1]

            if (
                len(recipe_number) >= 4
                and recipe_number[:4].isdigit()
            ):
                year = recipe_number[:4]
                doc_number = recipe_number[4:]

            else:
                year = ""
                doc_number = ""

        else:

            recipe_number = ""
            year = ""
            doc_number = ""

        print("\n[RECIPE INFO]")

        print(
            "Recipe Name :",
            recipe_name,
        )

        print(
            "Recipe No   :",
            recipe_number,
        )

        print(
            "GJahr       :",
            year,
        )

        print(
            "Document No :",
            doc_number,
        )

        # ====================================================
        # JSON RECORD
        # ====================================================

        json_record = {
            "date": date_part,
            "time": time_part,
            "plcdoc": doc_number,
            "gjahr": year,
            "plantCode": self.plant_code,
            "recipeNo": sap_dict.get("recipecode"),
            "recipeName": recipe_name,
            "batchNo": pair["logical_batch_no"],
            "batchCount": None,
            "docNo": doc_number,
            "versionNo": sap_dict.get("prod_version"),
            "sapCodeHdr": sap_dict.get("sap_code_hdr"),
            "sapDescHdr": sap_dict.get("sap_desc_hdr"),
            "prodStartDt": date_part,
            "prodEndDt": date_part,
            "quantity": quantity,
            "sapUomHdr": "KG",
            "headerflag1": sap_dict.get(
                "headerflag1",
                None,
            ),
            "headerflag2": sap_dict.get(
                "headerflag2",
                None,
            ),
            "headerflag3": pb_row["batch_no"],
            "headerflag4": sb_row["batch_no"],
            "headerflag5": sap_dict.get(
                "headerflag5",
                None,
            ),
            "items": items,
        }

        # ====================================================
        # FINAL SAP WRAPPER
        # ====================================================

        payload = json.dumps(
            {
                "data": json.dumps(
                    [json_record],
                    separators=(
                        ",",
                        ":",
                    ),
                )
            },
            indent=4,
        )

        stats = {
            "pb_item_count": len(pb_items),
            "sb_item_count": len(sb_items),
            "total_item_count": len(items),
            "header_quantity": quantity,
            "primary_quantity": (primary_quantity),
            "non_primary_quantity": (non_primary_quantity),
            "pb_bronze_total": validation["pb_bronze_total"],
            "sb_bronze_total": validation["sb_bronze_total"],
            "bronze_total": validation["bronze_total"],
            "payload_total": validation["payload_total"],
            "quantity_difference": validation["difference"],
        }

        return payload, stats

    # ========================================================
    # KEEP SAP RECORD
    # ========================================================

    def keep_record(
        self,
        pair,
        return_code,
        return_message,
        json_string,
    ):

        db = None

        try:

            db = Database()
            db.connect()

            query = """

                INSERT INTO public.jh_reverse_posting_sap

                (
                    plant_name,
                    date_time,
                    processing_required,

                    batch_number,

                    return_code,
                    return_message,

                    json_string,

                    api_return_code,

                    line
                )

                VALUES

                (
                    %s,
                    %s,
                    %s,

                    %s,

                    %s,
                    %s,

                    %s,

                    %s,

                    %s
                );

            """

            db.execute_query(
                query,
                (
                    self.plant_code,
                    pair["pb_batch_start"],
                    (0 if return_code // 100 == 2 else 1),
                    pair["logical_batch_no"],
                    return_code,
                    return_message,
                    json_string,
                    return_code,
                    self.line,
                ),
            )

        except Exception as e:

            print(
                "[ERROR] Could not keep SAP " "reverse-posting record:",
                e,
            )

            raise

        finally:

            if db:
                db.close()

    # ========================================================
    # POST TO SAP
    # ========================================================

    def post_to_sap(
        self,
        pair,
        payload,
    ):

        pair_id = pair["pair_id"]

        logical_batch_no = pair["logical_batch_no"]

        # ----------------------------------------------------
        # POSTING STATUS
        # ----------------------------------------------------

        self.update_pair_status(
            pair_id,
            "POSTING",
        )

        try:

            headers = {
                "X-Requested-With": "*",
                "Content-Type": "application/json",
            }

            response = requests.post(
                zplc_rev_posting_url,
                data=payload,
                headers=headers,
                auth=HTTPBasicAuth(
                    username,
                    password,
                ),
                timeout=120,
            )

            # ------------------------------------------------
            # ALWAYS SAVE ACTUAL HTTP RESPONSE
            # ------------------------------------------------

            self.keep_record(
                pair,
                response.status_code,
                response.text,
                payload,
            )

            # ------------------------------------------------
            # SUCCESS
            # ------------------------------------------------

            if response.status_code // 100 == 2:

                self.update_pair_status(
                    pair_id,
                    "POSTED",
                )

                print(
                    "[SUCCESS] 2T SAP Posted:",
                    logical_batch_no,
                )

                return True

            # ------------------------------------------------
            # HTTP ERROR
            # ------------------------------------------------

            error_message = f"SAP HTTP " f"{response.status_code}: " f"{response.text}"

            self.update_pair_status(
                pair_id,
                "SAP_ERROR",
                error_message,
            )

            email.send_email(
                filename=curr_file_path,
                message=(
                    "[ERROR] 2T SAP posting failed\n"
                    f"Logical Batch: {logical_batch_no}\n"
                    f"{error_message}"
                ),
            )

            print(
                "[SAP ERROR]",
                logical_batch_no,
                error_message,
            )

            return False

        except Exception as e:

            # ------------------------------------------------
            # No HTTP response.
            # ------------------------------------------------

            error_message = str(e)

            self.keep_record(
                pair,
                500,
                error_message,
                payload,
            )

            self.update_pair_status(
                pair_id,
                "SAP_ERROR",
                error_message,
            )

            email.send_email(
                filename=curr_file_path,
                message=(
                    "[ERROR] 2T SAP posting exception\n"
                    f"Logical Batch: {logical_batch_no}\n"
                    f"{error_message}"
                ),
            )

            print(
                "[POSTING EXCEPTION]",
                logical_batch_no,
                error_message,
            )

            return False

    # ========================================================
    # PROCESS READY PAIRS
    # ========================================================

    def process_pairs(self):

        pairs = self.get_ready_pairs()

        if not pairs:

            print("[INFO] No READY 2T pairs.")

            return

        total_pairs = len(pairs)

        success_count = 0
        failed_count = 0

        print()

        print("============================================================")

        print("COMBINED 2T REVERSE POSTING")

        print(f"Plant       : {self.plant_code}")

        print(f"Pairs       : {total_pairs}")

        print(f"DRY_RUN     : {DRY_RUN}")

        print("============================================================")

        for pair in pairs:

            logical_batch_no = pair["logical_batch_no"]

            pair_id = pair["pair_id"]

            try:

                print()

                print("------------------------------------------------------------")

                print(
                    "Processing Logical 2T Batch:",
                    logical_batch_no,
                )

                print(
                    "Pair ID:",
                    pair_id,
                )

                print(
                    "PB2T Batch:",
                    pair["pb_batch_no"],
                )

                print(
                    "SB2T Batch:",
                    pair["sb_batch_no"],
                )

                print(
                    "Recipe:",
                    pair["recipe_name"],
                )

                # =================================================
                # STEP 1
                # GET PB2T BRONZE
                # =================================================

                pb = self.get_pb_bronze_batch(
                    pair["pb_batch_no"],
                    pair["recipe_name"],
                )

                # =================================================
                # STEP 2
                # GET SB2T BRONZE
                # =================================================

                sb = self.get_sb_bronze_batch(
                    pair["sb_batch_no"],
                    pair["recipe_name"],
                )

                if not pb:

                    raise Exception("PB2T bronze data missing")

                if not sb:

                    raise Exception("SB2T bronze data missing")

                # =================================================
                # STEP 3
                # PROCESS PB/SB BATCH ROW
                # =================================================

                print("\n[STEP] Processing PB2T batch row...")

                pb_dict = self.process_batch_row(pb)

                print("\n[STEP] Processing SB2T batch row...")

                sb_dict = self.process_batch_row(sb)

                if not pb_dict:

                    raise Exception("PB2T batch processing failed")

                if not sb_dict:

                    raise Exception("SB2T batch processing failed")

                # =================================================
                # STEP 4
                # PROCESS SAP RECIPE
                # =================================================

                sap_dict = self.process_json_recipe(pair["recipe_name"])

                if not sap_dict:

                    sap_dict = {}

                # =================================================
                # STEP 5
                # PROPAGATE VIRTUAL BIN DETAILS
                # =================================================

                sap_dict = self.propagate_virtual_bin_details(sap_dict)

                # =================================================
                # STEP 6
                # CONSTRUCT COMBINED JSON
                # =================================================

                payload, stats = self.construct_json(
                    pair,
                    pb_dict,
                    sb_dict,
                    sap_dict,
                )

                # =================================================
                # PAYLOAD SUMMARY
                # =================================================

                print()

                print("[PAYLOAD SUMMARY]")

                print(
                    "PB2T Items        :",
                    stats["pb_item_count"],
                )

                print(
                    "SB2T Items        :",
                    stats["sb_item_count"],
                )

                print(
                    "Total Items       :",
                    stats["total_item_count"],
                )

                print(
                    "Primary Quantity  :",
                    stats["primary_quantity"],
                )

                print(
                    "Non-primary Qty   :",
                    stats["non_primary_quantity"],
                )

                print(
                    "Header Quantity   :",
                    stats["header_quantity"],
                )

                # =================================================
                # DRY RUN
                # =================================================

                if DRY_RUN:

                    print()

                    print("[DRY RUN] SAP POST SKIPPED")

                    print(
                        "[DRY RUN] Logical Batch:",
                        logical_batch_no,
                    )

                    print()

                    print(payload)

                    exit(0)

                    success_count += 1

                    continue

                # =================================================
                # ACTUAL SAP POST
                # =================================================

                result = self.post_to_sap(
                    pair,
                    payload,
                )

                if result:

                    success_count += 1

                else:

                    failed_count += 1

            except Exception as e:

                failed_count += 1

                print()

                print(
                    "[FAILED]",
                    logical_batch_no,
                    str(e),
                )

                # ------------------------------------------------
                # Only update DB status during actual posting.
                # ------------------------------------------------

                if not DRY_RUN:

                    try:

                        self.update_pair_status(
                            pair_id,
                            "SAP_ERROR",
                            str(e),
                        )

                    except Exception as status_error:

                        print(
                            "[ERROR] Could not update " "SAP_ERROR:",
                            status_error,
                        )

                email.send_email(
                    filename=curr_file_path,
                    message=(
                        "[ERROR] Combined 2T processing failed\n"
                        f"Logical Batch: {logical_batch_no}\n"
                        f"Error: {str(e)}"
                    ),
                )

        # ========================================================
        # FINAL SUMMARY
        # ========================================================

        print()

        print("============================================================")

        print("FINAL 2T SUMMARY")

        print("============================================================")

        print(
            "Total pairs           :",
            total_pairs,
        )

        print(
            "Successful/Dry-run    :",
            success_count,
        )

        print(
            "SAP/Processing errors :",
            failed_count,
        )

        print(
            "DRY_RUN               :",
            DRY_RUN,
        )

        print("============================================================")


# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":

    print("""
============================================================
        Jhika 2T Combined Reverse Posting
============================================================
""")

    obj = CombinedReversePosting2T(plant_code="N505")

    obj.process_pairs()
