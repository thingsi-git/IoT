import os
import json
import requests
import psycopg2
from psycopg2 import extras

import requests
from requests.auth import HTTPBasicAuth

from datetime import datetime

from mail import ErrorNotificationService

# ============================================================
# If your existing 2T file imports Database / ItachiDB / email
# / configuration from another module, use the same imports here.
# ============================================================

email = ErrorNotificationService()

curr_file_path = os.path.abspath(__file__)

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


class CombinedReversePosting6T:

    def __init__(self, plant_code="N505"):

        self.plant_code = plant_code
        self.line = "6t_combined"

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

                FROM public.jh_batch_pair_6t

                WHERE
                    
                    plant_code = %s

                    AND batch_type = '6T'

                    AND sap_status = 'READY'

                ORDER BY
                    logical_batch_no;

            """

            rows = db.execute_query(
                query,
                (self.plant_code,),
            )

            print(f"[INFO] READY 6T combined pairs found: " f"{len(rows)}")

            return rows

        except Exception as e:

            print(
                "[ERROR] Getting READY 6T pairs failed:",
                e,
            )

            return []

        finally:

            if db:
                db.close()

    # ========================================================
    # UPDATE PAIR STATUS
    # ========================================================

    def update_pair_status(
        self,
        pair_id,
        status,
        error_message=None,
    ):

        db = None

        try:

            db = Database()
            db.connect()

            if status == "POSTING":

                query = """

                    UPDATE public.jh_batch_pair_6t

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

            elif status == "POSTED":

                query = """

                    UPDATE public.jh_batch_pair_6t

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

            elif status == "SAP_ERROR":

                query = """

                    UPDATE public.jh_batch_pair_6t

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

        finally:

            if db:
                db.close()

    # ========================================================
    # FETCH PB6T BRONZE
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

                FROM public.jh_bz_batchqty_pb6t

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

        finally:

            if db:
                db.close()

    # ========================================================
    # FETCH SB6T BRONZE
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

                FROM public.jh_bz_batchqty_sb6t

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

        finally:

            if db:
                db.close()

    # ========================================================
    # PROCESS BATCH ROW
    #
    # Same logical step as old DynamicJsonAPI.
    #
    # For 6T the bronze queries already return dictionaries,
    # but we explicitly normalize them here so the flow remains:
    #
    # get batch
    #   ->
    # process_batch_row
    #   ->
    # process_json_recipe
    #   ->
    # propagate_virtual_bin_details
    #   ->
    # construct_json
    # ========================================================

    def process_batch_row(self, row):

        print("\n  [INFO] Processing 6T batch data...")

        if not row:
            return None

        if isinstance(row, dict):

            return dict(row)

        try:

            return dict(row)

        except Exception as e:

            print(
                "[ERROR] Could not convert batch row to dict:",
                e,
            )

            return None

    # ========================================================
    # PROCESS SAP RECIPE
    #
    # Same logical step as old process_json_recipe().
    # ========================================================

    def process_json_recipe(
        self,
        recipe_name,
    ):

        print("\n  [INFO] Processing 6T recipe data...")

        itachi = None

        try:

            itachi = ItachiDB()
            itachi.connect()

            if not recipe_name:

                print("  [WARNING] No recipe name found.")

                return None

            # ------------------------------------------------
            # First try exact recipe name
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
            # Fallback LIKE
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
            # JSON already decoded
            # ------------------------------------------------

            if isinstance(
                json_string,
                dict,
            ):

                return json_string

            # ------------------------------------------------
            # JSON string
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
                "  [ERROR] Error while processing SAP recipe:",
                e,
            )

            return None

        finally:

            if itachi:
                itachi.close()

    # ========================================================
    # PROPAGATE VIRTUAL BIN DETAILS
    #
    # This is intentionally restored.
    #
    # It follows the same concept as the old 2T implementation:
    #
    # logical recipe slot
    #       ->
    # *_virtual
    #       ->
    # virtual target slot
    #       ->
    # copy recipe metadata
    #       ->
    # target_code
    #
    # IMPORTANT:
    #
    # We DO NOT change the physical PLC bin mapping here.
    # This method only enriches sap_dict.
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

        # ====================================================
        # Generic virtual-bin propagation
        #
        # Instead of hard-coding only certain groups, process
        # every *_virtual field present in the SAP recipe.
        #
        # Example:
        #
        # p1_b10_virtual:
        #     p1_bXX-CODE
        #
        # becomes:
        #
        # p1_bXX_mat
        # p1_bXX_matname
        # p1_bXX_matname2
        # p1_bXX_code
        # etc.
        # ====================================================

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

                # ------------------------------------------------
                # Expected:
                #
                # target_key-target_code
                #
                # Use rsplit so that a target such as
                # A101-1 remains safe.
                # ------------------------------------------------

                if "-" not in entry:

                    print(f"  [WARNING] Invalid virtual-bin " f"entry '{entry}'")

                    continue

                target_key, target_code = entry.rsplit(
                    "-",
                    1,
                )

                target_key = target_key.strip()

                target_code = target_code.strip()

                if not target_key:
                    continue

                # ------------------------------------------------
                # Copy all relevant recipe metadata
                # ------------------------------------------------

                for field in fields:

                    source_field = f"{source_key}_{field}"

                    target_field = f"{target_key}_{field}"

                    source_value = data.get(source_field)

                    # Do not overwrite an explicitly
                    # defined target value.
                    if not data.get(target_field):

                        data[target_field] = source_value

                # ------------------------------------------------
                # Virtual target SAP bin/material code
                # ------------------------------------------------

                if target_code:

                    data[f"{target_key}_code"] = target_code

                print(
                    "  [INFO] Virtual mapping:",
                    source_key,
                    "->",
                    target_key,
                    "code:",
                    target_code,
                )

        print("  [INFO] Finished virtual-bin propagation.")

        return data

    # ========================================================
    # PB6T ITEMS
    #
    # IMPORTANT:
    #
    # Mapping is based on the actual PB6T bronze bin position.
    #
    # bin1 -> p1_b10
    # bin2 -> p1_b11
    # ...
    #
    # We do NOT resolve virtual bins here.
    # ========================================================

    def build_pb_items(
        self,
        pb_row,
        sap_dict,
    ):

        print("\n[STEP] Processing PB6T batch row...")

        items = []

        PB_MAPPING = {
            # ------------------------------------------------
            # P1
            # ------------------------------------------------
            1: "p1_b10",
            2: "p1_b11",
            3: "p1_b14",
            4: "p1_b15",
            5: "p1_b18",
            6: "p1_b19",
            7: "p1_b23",
            # ------------------------------------------------
            # P2
            # ------------------------------------------------
            8: "p2_b12",
            9: "p2_b13",
            10: "p2_b16",
            11: "p2_b17",
            12: "p2_b20",
            13: "p2_b21",
            14: "p2_b22",
            15: "p2_b26",
            16: "p2_b27",
            # ------------------------------------------------
            # P3
            # ------------------------------------------------
            17: "p3_b24",
            18: "p3_b25",
            19: "p3_b28",
            20: "p3_b29",
            21: "p3_b30",
            22: "p3_b31",
            # ------------------------------------------------
            # P4
            # ------------------------------------------------
            23: "p4_a101_1",
            24: "p4_a101_4",
        }

        for bin_no in range(
            1,
            25,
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

                print(f"[WARNING] Invalid PB6T quantity " f"bin{bin_no}: {qty}")

                continue

            if qty == 0:
                continue

            sap_key = PB_MAPPING.get(bin_no)

            # ------------------------------------------------
            # No SAP mapping
            # ------------------------------------------------

            if not sap_key:

                items.append(
                    {
                        "itemNo": bin_no,
                        "itemMatnr": "",
                        "itemQuantity": round(
                            qty,
                            3,
                        ),
                        "itemMeins": "KG",
                        "matname": (pb_row.get(f"bin{bin_no}_name") or ""),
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
                )

                print(
                    f"[PB ITEM] "
                    f"source_bin={bin_no} "
                    f"sap_key= "
                    f"sap_bin= "
                    f"qty={qty}"
                )

                continue

            # ------------------------------------------------
            # SAP metadata
            #
            # NOTE:
            # We deliberately use sap_key itself.
            #
            # propagate_virtual_bin_details() has already
            # populated virtual target keys where required.
            # ------------------------------------------------

            matnr = sap_dict.get(
                f"{sap_key}_mat",
                "",
            )

            matname = (
                sap_dict.get(f"{sap_key}_matname")
                or pb_row.get(f"bin{bin_no}_name")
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
            # DIR~ / recipe-driven quantity
            #
            # Same behavior as old reverse posting.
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

            items.append(
                {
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
            )

            print(
                f"[PB ITEM] "
                f"source_bin={bin_no} "
                f"sap_key={sap_key} "
                f"sap_bin={bin_code} "
                f"qty={qty}"
            )

        return items

    # ========================================================
    # SB6T ITEMS
    # ========================================================

    def build_sb_items(
        self,
        sb_row,
        sap_dict,
    ):

        print("\n[STEP] Processing SB6T batch row...")

        items = []

        SB_MAPPING = {
            # ------------------------------------------------
            # S1
            # ------------------------------------------------
            1: "s1_sm201_1",
            2: "s1_sm201_2",
            3: "s1_sm201_3",
            4: "s1_sm201_4",
            5: "s1_sm301_1",
            6: "s1_sm301_2",
            7: "s1_sm301_3",
            8: "s1_sm301_4",
            # ------------------------------------------------
            # S3
            # ------------------------------------------------
            9: "s3_m202_1",
            10: "s3_m202_2",
            11: "s3_m202_3",
            12: "s3_m202_4",
            # ------------------------------------------------
            # S4
            # ------------------------------------------------
            13: "s4_main_hopp",
            # ------------------------------------------------
            # S6
            # ------------------------------------------------
            14: "s6_a101_2",
            15: "s6_a101_3",
        }

        for bin_no in range(1, 16,):

            qty = sb_row.get(f"bin{bin_no}_lockwt")

            if qty is None:
                continue

            try:

                qty = float(qty)

            except (
                TypeError,
                ValueError,
            ):

                print(f"[WARNING] Invalid SB6T quantity " f"bin{bin_no}: {qty}")

                continue

            if qty == 0:
                continue

            sap_key = SB_MAPPING.get(bin_no)

            # ------------------------------------------------
            # No SAP mapping
            # ------------------------------------------------

            if not sap_key:

                items.append(
                    {
                        "itemNo": bin_no,
                        "itemMatnr": "",
                        "itemQuantity": round(
                            qty,
                            3,
                        ),
                        "itemMeins": "KG",
                        "matname": (sb_row.get(f"bin{bin_no}_name") or ""),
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
                )

                source_name = sb_row.get(f"bin{bin_no}_name") or ""

                print(
                    f"[SB ITEM] "
                    f"source_bin={source_name} "
                    f"sap_key={sap_key} "
                    f"sap_bin={bin_code} "
                    f"qty={qty}"
                )

                continue

            # ------------------------------------------------
            # SAP metadata
            # ------------------------------------------------

            matnr = sap_dict.get(
                f"{sap_key}_mat",
                "",
            )

            matname = (
                sap_dict.get(f"{sap_key}_matname")
                or sb_row.get(f"bin{bin_no}_name")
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
            # DIR~ / recipe-driven quantity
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

            items.append(
                {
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
            )

            print(
                f"[SB ITEM] "
                f"source_bin={sb_row.get(f'bin{bin_no}_name') or bin_no} "
                f"sap_key={sap_key} "
                f"sap_bin={bin_code} "
                f"qty={qty}"
            )

        return items
    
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

        for index, item in enumerate(
            items,
            start=1,
        ):

            item["itemNo"] = index

        return items

    # ========================================================
    # PRIMARY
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

        if "TOTAL OF PRIMARY" in matname2:
            return True

        if matname.endswith("~202"):
            return True

        if item_matnr == "6TONMAT1":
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

            if self.is_sb_primary_quantity(item):
                continue
            
            if item.get("bin1Check1") == "MANUAL":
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
    # NON PRIMARY
    # ========================================================

    def calculate_non_primary_quantity(
        self,
        items,
    ):

        total = 0.0

        for item in items:

            if self.is_sb_primary_quantity(item):
                continue
            
            if item.get("bin1Check1") == "MANUAL":
                continue

            total += item.get("itemQuantity") or 0

        return round(
            total,
            3,
        )

    # ========================================================
    # CONSTRUCT JSON
    # ========================================================

    def construct_json(
        self,
        pair,
        pb_row,
        sb_row,
        sap_dict,
    ):

        print("\n  [INFO] Constructing combined 6T JSON...")

        pb_items = self.build_pb_items(
            pb_row,
            sap_dict,
        )

        sb_items = self.build_sb_items(
            sb_row,
            sap_dict,
        )
        
        manual_items = self.manual_items(sap_dict)

        items = self.merge_items(
            pb_items,
            sb_items,
            manual_items
        )

        # ====================================================
        # VALIDATION
        # ====================================================

        print("\n[VALIDATION] Checking payload quantities...")

        pb_bronze_total = 0.0

        for bin_no in range(1, 25):

            value = pb_row.get(f"bin{bin_no}_lockwt")

            if value is None:
                continue

            try:
                pb_bronze_total += float(value)
            except (
                TypeError,
                ValueError,
            ):
                continue

        sb_bronze_total = 0.0

        for bin_no in range(1, 16):

            value = sb_row.get(f"bin{bin_no}_lockwt")

            if value is None:
                continue

            try:
                sb_bronze_total += float(value)
            except (
                TypeError,
                ValueError,
            ):
                continue

        pb_bronze_total = round(
            pb_bronze_total,
            3,
        )

        sb_bronze_total = round(
            sb_bronze_total,
            3,
        )

        bronze_total = round(
            pb_bronze_total + sb_bronze_total,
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
            pb_bronze_total,
        )

        print(
            "[VALIDATION] SB bronze total :",
            sb_bronze_total,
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

        if abs(difference) > 0.01:
            raise Exception(
                "6T payload quantity validation failed: "
                f"bronze={bronze_total}, "
                f"payload={payload_total}, "
                f"difference={difference}"
            )

        print("[VALIDATION] Quantity validation PASSED")
        
        # ====================================================
        # RECIPE DOCUMENT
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

        quantity = self.calculate_header_quantity(items)

        primary_quantity = self.calculate_primary_quantity(items)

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
            "primary_quantity": primary_quantity,
            "non_primary_quantity": non_primary_quantity,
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

            self.keep_record(
                pair,
                response.status_code,
                response.text,
                payload,
            )

            if response.status_code // 100 == 2:

                self.update_pair_status(
                    pair_id,
                    "POSTED",
                )

                print(
                    "[SUCCESS] 6T SAP Posted:",
                    logical_batch_no,
                )

                return True

            error_message = f"SAP HTTP " f"{response.status_code}: " f"{response.text}"

            self.update_pair_status(
                pair_id,
                "SAP_ERROR",
                error_message,
            )

            print(
                "[SAP ERROR]",
                logical_batch_no,
                error_message,
            )

            return False

        except Exception as e:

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

            print("[INFO] No READY 6T pairs.")

            return

        total_pairs = len(pairs)

        success_count = 0
        failed_count = 0

        print()
        print("============================================================")

        print("COMBINED 6T REVERSE POSTING")

        print(f"Plant : {self.plant_code}")

        print(f"Pairs : {total_pairs}")

        print(f"DRY_RUN : {DRY_RUN}")

        print("============================================================")

        # # Debug
        # exit(0)

        for pair in pairs:

            logical_batch_no = pair["logical_batch_no"]

            pair_id = pair["pair_id"]

            try:

                print()
                print("------------------------------------------------------------")

                print(
                    "Processing Logical 6T Batch:",
                    logical_batch_no,
                )

                print(
                    "Pair ID:",
                    pair_id,
                )

                print(
                    "PB6T Batch:",
                    pair["pb_batch_no"],
                )

                print(
                    "SB6T Batch:",
                    pair["sb_batch_no"],
                )

                print(
                    "Recipe:",
                    pair["recipe_name"],
                )

                # # Debug
                # exit(0)

                # =================================================
                # STEP 1
                # GET PB6T BRONZE
                # =================================================

                pb = self.get_pb_bronze_batch(
                    pair["pb_batch_no"],
                    pair["recipe_name"],
                )

                # =================================================
                # STEP 2
                # GET SB6T BRONZE
                # =================================================

                sb = self.get_sb_bronze_batch(
                    pair["sb_batch_no"],
                    pair["recipe_name"],
                )

                if not pb:

                    raise Exception("PB6T bronze data missing")

                if not sb:

                    raise Exception("SB6T bronze data missing")

                # =================================================
                # STEP 3
                # PROCESS PB/SB BATCH ROW
                # =================================================

                print("\n[STEP] Processing PB6T batch row...")

                pb_dict = self.process_batch_row(pb)

                print("\n[STEP] Processing SB6T batch row...")

                sb_dict = self.process_batch_row(sb)

                if not pb_dict:

                    raise Exception("PB6T batch processing failed")

                if not sb_dict:

                    raise Exception("SB6T batch processing failed")

                # # Debug
                # exit(0)

                # =================================================
                # STEP 4
                # PROCESS SAP RECIPE
                # =================================================

                sap_dict = self.process_json_recipe(pair["recipe_name"])

                if not sap_dict:

                    sap_dict = {}

                # # Debug
                # exit(0)

                # =================================================
                # STEP 5
                # PROPAGATE VIRTUAL BIN DETAILS
                # =================================================

                sap_dict = self.propagate_virtual_bin_details(sap_dict)

                # # Debug
                # exit(0)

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
                    "PB6T Items      :",
                    stats["pb_item_count"],
                )

                print(
                    "SB6T Items      :",
                    stats["sb_item_count"],
                )

                print(
                    "Total Items     :",
                    stats["total_item_count"],
                )

                print(
                    "Primary Qty     :",
                    stats["primary_quantity"],
                )

                print(
                    "Non-primary Qty :",
                    stats["non_primary_quantity"],
                )

                print(
                    "Header Qty      :",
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

                print(
                    "[FAILED]",
                    logical_batch_no,
                    str(e),
                )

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

        print()
        print("============================================================")

        print("FINAL 6T SUMMARY")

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
        Jhika 6T Combined Reverse Posting
        ============================================================
    """)

    obj = CombinedReversePosting6T(plant_code="N505")

    obj.process_pairs()
