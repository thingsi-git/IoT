import requests
from requests.auth import HTTPBasicAuth
import json
import psycopg2
from psycopg2 import extras
from datetime import datetime, timedelta
from mail import ErrorNotificationService
import os


email = ErrorNotificationService()
curr_file_path = os.path.abspath(__file__)

zplc_rev_posting_url = "http://ibgsaps4prd.abisexport.com:8001/sap/opu/odata/SAP/ZPLC_SAP_AUTOMATION_SRV/PLCReversePostingSet"

username = "IBGEFFORT"
password = "iBgPLC@cs25"

DEFAULT_DATE = "2026-01-01 00:00:00"

sender_email = 'noreply.plc@ibgroup.co.in'
receiver_email1 = 'mneehar@gmail.com'
receiver_email2 = 'naresh.dewangan@ibgroup.co.in'
receiver_email3 = 'ankit.tiwary@thingsi.in'
subject = 'Reverse Posting from Scada to SAP'
message_body = ""
password1 = 'bcl8vw$j'


TABLE_SCHEMA = {
    "jgp_bz_batchqtytable1": [
        "ts", "batch_no", "batch_count", "recipe_name", "recipe_no",
        "bin1_lockwt", "bin2_lockwt", "bin3_lockwt", "bin4_lockwt",
        "bin5_lockwt", "bin6_lockwt", "bin7_lockwt", "bin8_lockwt",
        "bin9_lockwt", "bin10_lockwt", "bin11_lockwt", "bin12_lockwt",
        "bin13_lockwt", "bin14_lockwt", "bin15_lockwt", "bin16_lockwt",
        "bin17_lockwt", "bin18_lockwt",
        "bin1_name", "bin2_name", "bin3_name", "bin4_name",
        "bin5_name", "bin6_name", "bin7_name", "bin8_name",
        "bin9_name", "bin10_name", "bin11_name", "bin12_name",
        "bin13_name", "bin14_name", "bin15_name", "bin16_name",
        "bin17_name", "bin18_name"
    ]
}


class Database:
    def __init__(self):
        self.host = "127.0.0.1"
        self.database = "ibg_jgp"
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
                port=self.port
            )
            self.cursor = self.connection.cursor(cursor_factory=extras.DictCursor)
            print("\nDatabase connection established...")
        except psycopg2.Error as e:
            print(f"Error connecting to database: {e}")
            raise

    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("Database connection closed...")

    def execute_query(self, query, params=None):
        try:
            self.cursor.execute(query, params)
            if query.strip().upper().startswith("SELECT"):
                return self.cursor.fetchall()
            else:
                self.connection.commit()
                return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"Error executing query: {e}")
            raise

    def execute_query2(self, query, params=None):
        try:
            self.cursor.execute(query, params)
            first_word = query.lstrip().split()[0].upper()
            if first_word in ("SELECT", "WITH"):
                return self.cursor.fetchall()
            else:
                self.connection.commit()
                return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"Error executing query: {e}")
            raise

    def execute_stored_procedure(self, proc_name, params=None):
        if not self.cursor or not self.connection:
            print("Database connection not established")
            return False

        try:
            placeholders = ','.join(['%s'] * len(params)) if params else ''
            call_statement = f"CALL {proc_name}({placeholders})"
            self.cursor.execute(call_statement, params)
            self.connection.commit()
            print(f"Successfully executed procedure {proc_name}")
            return True

        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"Error executing stored procedure '{proc_name}': {str(e)}")
            return False

        except Exception as e:
            self.connection.rollback()
            print(f"Unexpected error in procedure '{proc_name}': {str(e)}")
            return False

    def execute_many(self, query, params_list):
        try:
            extras.execute_batch(self.cursor, query, params_list)
            self.connection.commit()
            return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"Error executing batch query: {e}")
            return None

    def begin_transaction(self):
        if self.connection:
            self.connection.autocommit = False

    def commit_transaction(self):
        if self.connection:
            self.connection.commit()
            self.connection.autocommit = True

    def rollback_transaction(self):
        if self.connection:
            self.connection.rollback()
            self.connection.autocommit = True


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
        try:
            self.connection = psycopg2.connect(
                host=self.host,
                database=self.database,
                user=self.user,
                password=self.password,
                port=self.port
            )
            self.cursor = self.connection.cursor(cursor_factory=extras.DictCursor)
            print("\nItachi recipe database connection established...")
        except psycopg2.Error as e:
            print(f"Error connecting to Itachi recipe database: {e}")
            raise

    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("/nItachi recipe database connection closed...")

    def execute_query(self, query, params=None):
        try:
            self.cursor.execute(query, params)
            if query.strip().upper().startswith("SELECT"):
                return self.cursor.fetchall()
            else:
                self.connection.commit()
                return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"Error executing Itachi query: {e}")
            raise


class DynamicJsonAPI:
    def __init__(self):
        self.url = zplc_rev_posting_url

    def get_last_posted_batch(self, plant_name, table_name):
        dbase = None
        try:
            dbase = Database()
            dbase.connect()

            print(f"[INFO] Getting Last posted Batch for plant: {plant_name}")

            query = """
                SELECT batch_number
                FROM jgp_reverse_posting_sap
                WHERE plant_name = %s
                ORDER BY batch_number DESC
                LIMIT 1;
            """

            result = dbase.execute_query(query, (plant_name,))

            if result:
                last_batch = result[0][0]
                # latest_entrydatetime = latest_entrydatetime.strftime('%Y-%m-%d %H:%M:%S')
                print("[DEBUG] Last Posted Batch:", last_batch)
                # exit(0)
                return last_batch

            print("[DEBUG] No records found. Quitting...")
            exit(2)
            # return self.fallback_batch(plant_name, table_name)
            

        except psycopg2.Error as e:
            print(f"[DB Error] Error in get_last_posted_batch: {e}")
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Last Posted Batch Method:- \n' + str(e),
                table_name="jgp_reverse_posting_sap"
            )
            return "1970-01-01 00:00:00"

        except Exception as e:
            print("[CRITICAL] Exception in Get Last Posted Batch Method:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Last Posted Batch Method:- \n' + str(e),
                table_name="jgp_reverse_posting_sap"
            )
            return "1970-01-01 00:00:00"

        finally:
            if dbase:
                dbase.close()
    
    def fallback_batch(self, plant_name, tbl):
        dbase = None
        try:
            dbase = Database()
            dbase.connect()

            print(f"[INFO] Getting the FallBack Batch for plant: {plant_name}")
            
            current = datetime.now()
            fallback_ts = current - timedelta(hours=24)
            fallback_ts = fallback_ts.strftime("%Y-%m-%d %H:%M:%S")

            print(fallback_ts)

            query = f"""
                SELECT batch_no
                FROM {tbl}
                WHERE ts IS NOT NULL AND ts >= '{fallback_ts}'
                ORDER BY batch_no ASC
                LIMIT 1;
            """

            rows = dbase.execute_query2(query)
            print(rows)
            exit(0)

            if not rows or not rows[0] or not rows[0][0]:
                print("[FATAL] No records found in batch table. Quitting...")
                exit(2)

            fallback_batch = rows[0][0]
            print("[DEBUG] FallBack Batch:", fallback_batch)
            
            return fallback_batch

        except psycopg2.Error as e:
            print("[ERROR] Database error while fetching fallback_batch:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get FallBack Batch Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        except Exception as e:
            print("[ERROR] Error while fetching fallback_batch:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get FallBack Batch Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        finally:
            if dbase:
                dbase.close()  
                

    def get_latest_batch(self, plant_name, tbl):
        dbase = None
        try:
            dbase = Database()
            dbase.connect()

            print(f"[INFO] Getting Latest Batch Receieved for plant: {plant_name}")

            query = f"""
                SELECT batch_no
                FROM {tbl}
                WHERE ts IS NOT NULL
                ORDER BY batch_no DESC
                LIMIT 1;
            """

            rows = dbase.execute_query2(query)

            if not rows or not rows[0] or not rows[0][0]:
                print("[FATAL] No records found in batch table. Quitting...")
                exit(2)

            latest_batch = rows[0][0]
            # formatted = dt.strftime('%Y-%m-%d %H:%M:%S') if isinstance(dt, datetime) else str(dt)

            print("[DEBUG] Latest Batch:", latest_batch)
            return latest_batch

        except psycopg2.Error as e:
            print("[ERROR] Database error while fetching latest_batch:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Latest Batch Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        except Exception as e:
            print("[ERROR] Error while fetching latest_batch:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Latest Batch Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        finally:
            if dbase:
                dbase.close()

    def get_batch_data(self, last_posted_batch, tbl):
        dbase = None
        try:
            dbase = Database()
            dbase.connect()

            print(f"\n[INFO] Getting data after the batch: {last_posted_batch}")
            # exit(0)
            columns = TABLE_SCHEMA.get(tbl)

            if not columns:
                print(f"[ERROR] No schema found for table '{tbl}'.")
                return

            select_cols = ', '.join(columns)

            query = f"""
              SELECT {select_cols}
              FROM {tbl}
              WHERE batch_no > %s;
              """

            # query = f"""
            #   SELECT {select_cols}
            #   FROM {tbl}
            #   WHERE batch_no IN (195242);
            #   """

            result = dbase.execute_query(query, (last_posted_batch,))

            print(f"[INFO] Retrieved {len(result) if result else 0} batch records.")
            
            # exit(0)

            if not result:
                print("[WARNING] No batch data found for the given date and time.")
                return

            for row in result:
                
                plc_dict = self.process_batch_row(tbl, row)
                print(f"plc_dict: {plc_dict}")
                
                sap_dict = self.process_json_recipe(plc_dict)
                sap_dict = self.propagate_virtual_bin_details(sap_dict)
                print(f"sap_dict: {sap_dict}")

                # exit(0)

                if not plc_dict or not sap_dict:
                    print("\n[WARNING] PLC or SAP dict is empty. Skipping batch.")
                    # continue

                if not sap_dict:
                    print("\n[WARNING] SAP recipe not found. Skipping batch.")
                    sap_dict = {}
                    # continue

                if not sap_dict:
                    sap_dict = {}

                self.call_api(plc_dict, sap_dict)

        except Exception as e:
            print(f"[ERROR] Error occurred while getting batch data: {str(e)}")
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Batch Data Method:- \n' + str(e),
                table_name=tbl
            )

        finally:
            if dbase:
                dbase.close()

    def process_batch_row(self, tbl, row):
        print("\n[INFO] Processing batch data...")

        columns = TABLE_SCHEMA.get(tbl)
        plc_dict = {columns[i]: row[i] for i in range(len(columns))}

        return plc_dict

    def process_json_recipe(self, plc_dict):
        print("\n[INFO] Processing recipe data...")

        dbase = None

        try:
            recipe_name = plc_dict.get("recipe_name")

            if not recipe_name:
                print("[WARNING] No recipe name found in PLC data.")
                return None

            recipe_search = recipe_name + "%"

            dbase = ItachiDB()
            dbase.connect()

            query = f"SELECT recipe FROM from_sap_string_recipe WHERE recipe_name like '{recipe_name}';"
            result = dbase.execute_query(query, (recipe_search,))

            if not result:
                print(f"[WARNING] No JSON recipe found for recipe name: {recipe_search}")
                return None

            json_string = result[0][0]

            try:
                sap_dict = json.loads(json_string)
                print(f"[INFO] Converted JSON string to dictionary for recipe: {recipe_name}")
                return sap_dict

            except json.JSONDecodeError as e:
                print(f"[ERROR] Error decoding JSON for recipe '{recipe_name}': {str(e)}")
                email.send_email(
                    filename=curr_file_path,
                    message='[ERROR] In Process Json Recipe Method:- \n' + str(e)
                )
                return None

        except Exception as e:
            print(f"[ERROR] Error while processing JSON recipe: {str(e)}")
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Process Json Recipe Method:- \n' + str(e)
            )
            return None

        finally:
            if dbase:
                dbase.close()

    def call_api(self, plc_dict, sap_dict):
        ret_json = self.construct_json(plc_dict, sap_dict)
        print(f"\nPackage sent to SAP: {ret_json}")
        # exit(0)
        
        print("\n[INFO] Calling reverse posting API...")

        headers = {
            "X-Requested-With": "*",
            "Content-Type": "application/json"
        }

        is_processing_required = 0

        response = requests.post(
            zplc_rev_posting_url,
            data=ret_json,
            headers=headers,
            auth=HTTPBasicAuth(username, password)
        )

        if response.status_code // 100 == 2:
            print(f"[SUCCESS] API call successful with status code {response.status_code}")
            try:
                response_data = response.json()
                # print("Response JSON:", json.dumps(response_data, indent=4))
            except ValueError:
                print("[ERROR] Response is not valid JSON.")
                # print("[ERROR] Raw Response Text:", response.text)
        else:
            print(f"[ERROR] API call failed with status code {response.status_code}")
            is_processing_required = 1

            try:
                response_data = response.json()
                # print("Error Response JSON:", json.dumps(response_data, indent=4))
            except ValueError:
                print("Error response is not valid JSON.")
                print("Raw Response Text:", response.text)
                email.send_email(
                    filename=curr_file_path,
                    message='[ERROR] In Call Api Method:- \n' + str(response.status_code) + str(response.text)
                )

        plant_name = sap_dict.get("plant_code", "N431")
        date_time = plc_dict.get("ts", "")
        processing_required = is_processing_required
        batch_number = plc_dict.get("batch_no")
        return_code = response.status_code
        return_message = response.text
        json_string = ret_json
        api_return_code = response.status_code

        self.keep_record(
            plant_name,
            date_time,
            processing_required,
            batch_number,
            return_code,
            return_message,
            json_string,
            api_return_code
        )

        print(f"\n******************************* Book Keeping is done for Batch {batch_number} *************************************")

    def construct_json(self, plc_dict, sap_dict):
        print("\n[INFO] Constructing JSON...")

        payload = []

        datetime_value = plc_dict.get("ts", "")

        if datetime_value:
            try:
                if isinstance(datetime_value, datetime):
                    datetime_value = datetime_value.strftime("%Y-%m-%d %H:%M:%S")
                date_part, time_part = datetime_value.split(" ")
            except ValueError:
                print(f"Invalid datetime format in plc_dict: {datetime_value}")
                date_part, time_part = "", ""
        else:
            date_part, time_part = "", ""

        recipe_name = plc_dict.get("recipe_name", "")

        if recipe_name and "~" in recipe_name:
            try:
                parts = recipe_name.split("~")[-1]
                year = parts[:4]
                doc_number = parts[4:]
            except Exception:
                print(f"Invalid recipe_name format in plc_dict: {recipe_name}")
                year, doc_number = "", ""
        else:
            year, doc_number = "", ""

        # tot_quantity = self.calculate_total_quantity(plc_dict)
        total = 0

        json_record = {
            "date": date_part,
            "time": time_part,
            "plcdoc": doc_number,
            "gjahr": year,
            "plantCode": sap_dict.get("plant_code", "N431"),
            "recipeNo": sap_dict.get("recipecode", plc_dict.get("recipe_no")),
            "recipeName": plc_dict.get("recipe_name"),
            "batchNo": plc_dict.get("batch_no"),
            "batchCount": plc_dict.get("batch_count"),
            "docNo": doc_number,
            "versionNo": sap_dict.get("prod_version", None),
            "sapCodeHdr": sap_dict.get("sap_code_hdr", None),
            "sapDescHdr": sap_dict.get("sap_desc_hdr", None),
            "prodStartDt": date_part,
            "prodEndDt": date_part,
            "quantity": total,
            "sapUomHdr": sap_dict.get("sap_uom_hdr", "KG"),
            "headerflag1": sap_dict.get("headerflag1", None),
            "headerflag2": sap_dict.get("headerflag2", None),
            "headerflag3": sap_dict.get("headerflag3", None),
            "headerflag4": sap_dict.get("headerflag4", None),
            "headerflag5": sap_dict.get("headerflag5", None),
            "items": []
        }

        # GROUP A1: SS01, SS02 -> BIN1, BIN2
        for i in range(1, 3):
            bin_name = sap_dict.get(f"a1_ss0{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"a1_ss0{i}_mat")
            bin_mat_name = sap_dict.get(f"a1_ss0{i}_matname") or plc_dict.get(f"bin{i}_name")
            bin_mat_name2 = sap_dict.get(f"a1_ss0{i}_matname2")
            
            #when required change lockwt to tot
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a1_ss0{i}_lockwt")

            #if bin_mat_name2 and "DIR~" in bin_mat_name2:
               # bin_lockwt = sap_dict.get(f"a1_d0{i}_tot")

            bin_check1 = sap_dict.get(f"bin{i}_check1")
            bin_check2 = sap_dict.get(f"bin{i}_check2")
            bin_flag1 = sap_dict.get(f"bin{i}_flag1", None)
            bin_flag2 = sap_dict.get(f"bin{i}_flag2", None)
            bin_flag3 = sap_dict.get(f"bin{i}_flag3", None)
            bin_flag4 = sap_dict.get(f"bin{i}_flag4", None)
            bin_flag5 = sap_dict.get(f"bin{i}_flag5", None)

            if bin_mat_name and bin_lockwt:
                json_item = {
                    "itemNo": i,
                    "itemMatnr": bin_mat_no,
                    "itemQuantity": bin_lockwt,
                    "itemMeins": "KG",
                    "matname": bin_mat_name,
                    "matname2": bin_mat_name2,
                    "bin": bin_name,
                    "bin1Check1": bin_check1,
                    "bin1Check2": bin_check2,
                    "flag1": bin_flag1,
                    "flag2": bin_flag2,
                    "flag3": bin_flag3,
                    "flag4": bin_flag4,
                    "flag5": bin_flag5
                }
                json_record["items"].append(json_item)

        # GROUP A2: BO1-1 to BO1-5 -> BIN3 to BIN7
        for i in range(1, 6):
            item_no = i + 2
            bin_name = sap_dict.get(f"a2_b01_{i}_code")
            bin_lockwt = plc_dict.get(f"bin{item_no}_lockwt")
            bin_mat_no = sap_dict.get(f"a2_b01_{i}_mat")
            bin_mat_name = sap_dict.get(f"a2_b01_{i}_matname") or plc_dict.get(f"bin{item_no}_name")
            bin_mat_name2 = sap_dict.get(f"a2_b01_{i}_matname2")

            #when required change lockwt to tot
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a2_b01_{i}_lockwt")

            bin_check1 = sap_dict.get(f"bin{item_no}_check1")
            bin_check2 = sap_dict.get(f"bin{item_no}_check2")
            bin_flag1 = sap_dict.get(f"bin{item_no}_flag1", None)
            bin_flag2 = sap_dict.get(f"bin{item_no}_flag2", None)
            bin_flag3 = sap_dict.get(f"bin{item_no}_flag3", None)
            bin_flag4 = sap_dict.get(f"bin{item_no}_flag4", None)
            bin_flag5 = sap_dict.get(f"bin{item_no}_flag5", None)

            if bin_mat_name and bin_lockwt:
                json_item = {
                    "itemNo": item_no,
                    "itemMatnr": bin_mat_no,
                    "itemQuantity": bin_lockwt,
                    "itemMeins": "KG",
                    "matname": bin_mat_name,
                    "matname2": bin_mat_name2,
                    "bin": bin_name,
                    "bin1Check1": bin_check1,
                    "bin1Check2": bin_check2,
                    "flag1": bin_flag1,
                    "flag2": bin_flag2,
                    "flag3": bin_flag3,
                    "flag4": bin_flag4,
                    "flag5": bin_flag5
                }
                json_record["items"].append(json_item)

        # GROUP A3: BO1-6 to BO1-9 -> BIN8 to BIN11
        for i in range(6, 10):
            item_no = i + 2
            bin_name = sap_dict.get(f"a3_b01_{i}_code")
            bin_lockwt = plc_dict.get(f"bin{item_no}_lockwt")
            bin_mat_no = sap_dict.get(f"a3_b01_{i}_mat")
            bin_mat_name = sap_dict.get(f"a3_b01_{i}_matname") or plc_dict.get(f"bin{item_no}_name")
            bin_mat_name2 = sap_dict.get(f"a3_b01_{i}_matname2")
            
            #when required change lockwt to tot
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a3_b01_{i}_lockwt")

            bin_check1 = sap_dict.get(f"bin{item_no}_check1")
            bin_check2 = sap_dict.get(f"bin{item_no}_check2")
            bin_flag1 = sap_dict.get(f"bin{item_no}_flag1", None)
            bin_flag2 = sap_dict.get(f"bin{item_no}_flag2", None)
            bin_flag3 = sap_dict.get(f"bin{item_no}_flag3", None)
            bin_flag4 = sap_dict.get(f"bin{item_no}_flag4", None)
            bin_flag5 = sap_dict.get(f"bin{item_no}_flag5", None)
           
            if bin_mat_name and bin_lockwt:
                json_item = {
                    "itemNo": item_no,
                    "itemMatnr": bin_mat_no,
                    "itemQuantity": bin_lockwt,
                    "itemMeins": "KG",
                    "matname": bin_mat_name,
                    "matname2": bin_mat_name2,
                    "bin": bin_name,
                    "bin1Check1": bin_check1,
                    "bin1Check2": bin_check2,
                    "flag1": bin_flag1,
                    "flag2": bin_flag2,
                    "flag3": bin_flag3,
                    "flag4": bin_flag4,
                    "flag5": bin_flag5
                }
                json_record["items"].append(json_item)

        # GROUP A4: WT-1 -> BIN12
        bin_name = sap_dict.get("a4_wt_1_code")
        bin_lockwt = plc_dict.get("bin12_lockwt")
        bin_mat_no = sap_dict.get("a4_wt_1_mat")
        bin_mat_name = sap_dict.get("a4_wt_1_matname") or plc_dict.get("bin12_name")
        bin_mat_name2 = sap_dict.get("a4_wt_1_matname2")
       
       #when required change lockwt to tot
        if bin_mat_name2 and "DIR~" in bin_mat_name2:
            bin_lockwt = sap_dict.get(f"a4_wt_1_lockwt")

        bin_check1 = sap_dict.get("bin12_check1")
        bin_check2 = sap_dict.get("bin12_check2")
        bin_flag1 = sap_dict.get("bin12_flag1", None)
        bin_flag2 = sap_dict.get("bin12_flag2", None)
        bin_flag3 = sap_dict.get("bin12_flag3", None)
        bin_flag4 = sap_dict.get("bin12_flag4", None)
        bin_flag5 = sap_dict.get("bin12_flag5", None)

        if bin_mat_name and bin_lockwt:
            json_item = {
                "itemNo": 12,
                "itemMatnr": bin_mat_no,
                "itemQuantity": bin_lockwt,
                "itemMeins": "KG",
                "matname": bin_mat_name,
                "matname2": bin_mat_name2,
                "bin": bin_name,
                "bin1Check1": bin_check1,
                "bin1Check2": bin_check2,
                "flag1": bin_flag1,
                "flag2": bin_flag2,
                "flag3": bin_flag3,
                "flag4": bin_flag4,
                "flag5": bin_flag5
            }
            json_record["items"].append(json_item)

        # GROUP A5: OT-3, OT-4 -> BIN13, BIN14
        for i in range(3, 5):
            item_no = i + 10
            bin_name = sap_dict.get(f"a5_ot_{i}_code")
            bin_lockwt = plc_dict.get(f"bin{item_no}_lockwt")
            bin_mat_no = sap_dict.get(f"a5_ot_{i}_mat")
            bin_mat_name = sap_dict.get(f"a5_ot_{i}_matname") or plc_dict.get(f"bin{item_no}_name")
            bin_mat_name2 = sap_dict.get(f"a5_ot_{i}_matname2")

            #when required change lockwt to tot
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a5_ot_{i}_lockwt")

            bin_check1 = sap_dict.get(f"bin{item_no}_check1")
            bin_check2 = sap_dict.get(f"bin{item_no}_check2")
            bin_flag1 = sap_dict.get(f"bin{item_no}_flag1", None)
            bin_flag2 = sap_dict.get(f"bin{item_no}_flag2", None)
            bin_flag3 = sap_dict.get(f"bin{item_no}_flag3", None)
            bin_flag4 = sap_dict.get(f"bin{item_no}_flag4", None)
            bin_flag5 = sap_dict.get(f"bin{item_no}_flag5", None)

            if bin_mat_name and bin_lockwt:
                json_item = {
                    "itemNo": item_no,
                    "itemMatnr": bin_mat_no,
                    "itemQuantity": bin_lockwt,
                    "itemMeins": "KG",
                    "matname": bin_mat_name,
                    "matname2": bin_mat_name2,
                    "bin": bin_name,
                    "bin1Check1": bin_check1,
                    "bin1Check2": bin_check2,
                    "flag1": bin_flag1,
                    "flag2": bin_flag2,
                    "flag3": bin_flag3,
                    "flag4": bin_flag4,
                    "flag5": bin_flag5
                }
                json_record["items"].append(json_item)

        # GROUP A6: M03 to M06 -> BIN15 to BIN18
        for i in range(3, 7):
            item_no = i + 12
            bin_name = sap_dict.get(f"a6_m0{i}_code")
           # print(f"Inside A6 GROUP..... Mat Code {bin_name}")
            bin_lockwt = plc_dict.get(f"bin{item_no}_lockwt")
            bin_mat_no = sap_dict.get(f"a6_m0{i}_mat")
            bin_mat_name = sap_dict.get(f"a6_m0{i}_matname") or plc_dict.get(f"bin{item_no}_name")
            bin_mat_name2 = sap_dict.get(f"a6_m0{i}_matname2")

            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a6_m0{i}_tot")
               # print(f"DIRECT Material{bin_mat_name2}  Lockweight {bin_lockwt}")

            bin_check1 = sap_dict.get(f"bin{item_no}_check1")
            bin_check2 = sap_dict.get(f"bin{item_no}_check2")
            bin_flag1 = sap_dict.get(f"bin{item_no}_flag1", None)
            bin_flag2 = sap_dict.get(f"bin{item_no}_flag2", None)
            bin_flag3 = sap_dict.get(f"bin{item_no}_flag3", None)
            bin_flag4 = sap_dict.get(f"bin{item_no}_flag4", None)
            bin_flag5 = sap_dict.get(f"bin{item_no}_flag5", None)

            if bin_mat_name and bin_lockwt:
                json_item = {
                    "itemNo": item_no,
                    "itemMatnr": bin_mat_no,
                    "itemQuantity": bin_lockwt,
                    "itemMeins": "KG",
                    "matname": bin_mat_name,
                    "matname2": bin_mat_name2,
                    "bin": bin_name,
                    "bin1Check1": bin_check1,
                    "bin1Check2": bin_check2,
                    "flag1": bin_flag1,
                    "flag2": bin_flag2,
                    "flag3": bin_flag3,
                    "flag4": bin_flag4,
                    "flag5": bin_flag5
                }
                json_record["items"].append(json_item)

        # GROUP A7: SS05 to SS06 -> BIN19 to BIN20
        for i in range(5, 7):
            item_no = i + 14
            bin_name = sap_dict.get(f"a7_ss0{i}_code")
           # print(f"Inside A7 GROUP..... Mat Code {bin_name}")
            bin_lockwt = plc_dict.get(f"bin{item_no}_lockwt")
            bin_mat_no = sap_dict.get(f"a7_ss0{i}_mat")
            bin_mat_name = sap_dict.get(f"a7_ss0{i}_matname") or plc_dict.get(f"bin{item_no}_name")
            bin_mat_name2 = sap_dict.get(f"a7_ss0{i}_matname2")

            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a7_ss0{i}_tot")
               # print(f"DIRECT Material{bin_mat_name2}  Lockweight {bin_lockwt}")

            bin_check1 = sap_dict.get(f"bin{item_no}_check1")
            bin_check2 = sap_dict.get(f"bin{item_no}_check2")
            bin_flag1 = sap_dict.get(f"bin{item_no}_flag1", None)
            bin_flag2 = sap_dict.get(f"bin{item_no}_flag2", None)
            bin_flag3 = sap_dict.get(f"bin{item_no}_flag3", None)
            bin_flag4 = sap_dict.get(f"bin{item_no}_flag4", None)
            bin_flag5 = sap_dict.get(f"bin{item_no}_flag5", None)

            if bin_mat_name and bin_lockwt:
                json_item = {
                    "itemNo": item_no,
                    "itemMatnr": bin_mat_no,
                    "itemQuantity": bin_lockwt,
                    "itemMeins": "KG",
                    "matname": bin_mat_name,
                    "matname2": bin_mat_name2,
                    "bin": bin_name,
                    "bin1Check1": bin_check1,
                    "bin1Check2": bin_check2,
                    "flag1": bin_flag1,
                    "flag2": bin_flag2,
                    "flag3": bin_flag3,
                    "flag4": bin_flag4,
                    "flag5": bin_flag5
                }
                json_record["items"].append(json_item)


        for k in range(1, 9):
            man_cf = sap_dict.get(f"man{k}_cf")
            man_ff = sap_dict.get(f"man{k}_ff")
            man_tot = sap_dict.get(f"man{k}_tot")
            man_seq = sap_dict.get(f"man{k}_seq")
            man_mat = sap_dict.get(f"man{k}_mat")
            man_matname = sap_dict.get(f"man{k}_matname")
            man_matname2= sap_dict.get(f"man{k}_matname2")
            man_group = sap_dict.get(f"man{k}_group",None)
            man_check1 = sap_dict.get(f"man{k}_check1",None)
            man_check2 = sap_dict.get(f"man{k}_check2",None)
            man_code = sap_dict.get(f"man{k}_code",None)
            
            if man_code and man_tot:
                json_item = {
                    "itemNo": 24+k,
                    "itemMatnr": man_mat,  # Creating a unique material number
                    "itemQuantity": man_tot,
                    "itemMeins": "KG",
                    "matname": man_matname,
                    "matname2":man_matname2,
                    "bin": man_code,
                    "bin1Check1":man_check1 ,
                    "bin1Check2": man_check2
                    
                }
                json_record["items"].append(json_item)

        print("[INFO] Getting batch quantity...")
        for item in json_record.get("items", []):
            print("inside items")
            if item.get("bin") != 'WA01' and item.get("bin1Check1") !='MANUAL':
                total += item.get("itemQuantity") or 0
            
        print("[INFO] Updating header quantity...")
        json_record["quantity"] = round(total,3)

        print("[INFO] Preparing JSON ...")
        payload.append(json_record)

        formatted_payload = json.dumps(payload, separators=(',', ':'))

        final_json = {
            "data": formatted_payload
        }

        return json.dumps(final_json, indent=4)

    def calculate_total_quantity(self, plc_dict):
        print("\n[INFO] Calculating batch weight...")

        total_quantity = 0

        for key, value in plc_dict.items():
            if key.startswith("bin") and key.endswith("_lockwt") and key != "bin12_lockwt":
                try:
                    if value is not None and value != "":
                        total_quantity += float(value)
                except (TypeError, ValueError):
                    print(f"[ERROR] Invalid quantity for {key}: {value}")

        return total_quantity


    def propagate_virtual_bin_details(self, data: dict) -> dict:
        if not isinstance(data, dict):
            print("[ERROR]: 'data' is not a dictionary or is None. Skipping propagation.")
            return data

        # print("Inside the propagating the virtual bin")
        fields = ["mat", "matname", "matname2", "group", "check1", "check2"]

        # A1 Group Bin Propagation [SS01, SS02]
        for i in range(1, 3):
            virtual_key = f"a1_ss0{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"a1_ss0{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # A2 Group Bin Propagation [B01_1, B01_2, B01_3, B01_4, B01_5]
        for i in range(1, 6):
            virtual_key = f"a2_b01_{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"a2_b01_{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # A3 Group Bin Propagation [B01_6, B01_7, B01_8, B01_9]
        for i in range(6, 10):
            virtual_key = f"a3_b01_{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"a3_b01_{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # A4 Group Bin Propagation [WT_1]
        virtual_key = f"a4_wt_1_virtual"
        print(f"Processing {virtual_key}: {data.get(virtual_key)}")
        entries = str(data.get(virtual_key, "")).split("~")
        for entry in entries:
            if "-" in entry:
                try:
                    virtual_bin, code = entry.strip().split("-")
                    virtual_bin = virtual_bin.strip()
                    code = code.strip()
                    
                    for field in fields:
                        src_key = f"a4_wt_1_{field}"
                        dest_key = f"{virtual_bin}_{field}"
                        data[dest_key] = data.get(src_key, "")
                    data[f"{virtual_bin}_code"] = code
                except ValueError:
                    print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")
        
        # A5 Group Bin Propagation [OT_3, OT_4]
        for i in range(3, 5):
            virtual_key = f"a5_ot_{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"a5_ot_{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")

        # A6 Group Bin Propagation [M03, M04, M05, M06]
        for i in range(3, 7):
            virtual_key = f"a6_m0{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"a6_m0{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")

        # A7 Group Bin Propagation [SS05, SS06]
        for i in range(5, 7):
            virtual_key = f"a7_ss0{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"a7_ss0{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")

        return data


    def keep_record(
        self,
        plant_name,
        date_time,
        processing_required,
        batch_number,
        return_code,
        return_message,
        json_string,
        api_return_code
    ):
        print("\n[INFO] Book Keeping...")

        dbase = None

        try:
            dbase = Database()
            dbase.connect()

            query = """
                INSERT INTO public.jgp_reverse_posting_sap(
                    plant_name,
                    date_time,
                    processing_required,
                    batch_number,
                    return_code,
                    return_message,
                    json_string,
                    api_return_code
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
            """

            data = (
                plant_name,
                date_time,
                processing_required,
                batch_number,
                return_code,
                return_message,
                json_string,
                api_return_code
            )

            dbase.cursor.execute(query, data)
            dbase.connection.commit()

            print("[INFO] Data inserted successfully into jgp_reverse_posting_sap.")

        except Exception as e:
            print(f"[ERROR] Error inserting reverse posting record: {e}")
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Keep Record Method:- \n' + str(e)
            )

        finally:
            if dbase:
                dbase.close()

    def execute_poultry_feed(self):
        plant_name = "N431"
        table_name = "jgp_bz_batchqtytable1"

        last_posted_batch = self.get_last_posted_batch(plant_name, table_name)

        if last_posted_batch == "1970-01-01 00:00:00":
            print(f"[ERROR] {plant_name} might be getting exception. No Batch returned.")
            return 0

        # latest_batch = self.get_latest_batch(plant_name, tbl=table_name)
        
        # print(last_posted_batch)

        self.get_batch_data(
            last_posted_batch,
            tbl=table_name
        )

        print("\nNothing to Do. Reverse Posting is Completed.")

    def get_records_to_process(self):
        ret = self.execute_poultry_feed()
        return ret


def main():
    api = DynamicJsonAPI()
    print("\n***************************************** Initiating JAGDISHPUR - N431 Reverse Posting... *******************************************")
    api.get_records_to_process()


if __name__ == "__main__":
    main()
