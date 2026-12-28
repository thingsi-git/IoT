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

PLANT_NAME = "N378"
BZ_TBL = "sikar_bz_batchqtytable1"

TABLE_SCHEMA = {
    "sikar_bz_batchqtytable1": [
        "ts", "batch_no", "batch_count", "recipe_name", "recipe_no",
        "bin1_lockwt", "bin2_lockwt", "bin3_lockwt", "bin4_lockwt",
        "bin5_lockwt", "bin6_lockwt", "bin7_lockwt", "bin8_lockwt",
        "bin9_lockwt", "bin10_lockwt", "bin11_lockwt", "bin12_lockwt",
        "bin13_lockwt", "bin14_lockwt", "bin15_lockwt", "bin16_lockwt",
        "bin17_lockwt", "bin18_lockwt", "bin19_lockwt", "bin20_lockwt",
        "bin21_lockwt", "bin22_lockwt", "bin23_lockwt", "bin24_lockwt",
        "bin1_name", "bin2_name", "bin3_name", "bin4_name",
        "bin5_name", "bin6_name", "bin7_name", "bin8_name",
        "bin9_name", "bin10_name", "bin11_name", "bin12_name",
        "bin13_name", "bin14_name", "bin15_name", "bin16_name",
        "bin17_name", "bin18_name", "bin19_name", "bin20_name",
        "bin21_name", "bin22_name", "bin23_name", "bin24_name"
    ]
}

class SikarDB:
    def __init__(self):
        self.host = "127.0.0.1"
        self.database = "ibg_sikar"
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
            print(f"Error connecting to Sikar database: {e}")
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
        """Execute a stored procedure with optional parameters"""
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
        """Execute a batch of commands with different parameters"""
        try:
            extras.execute_batch(self.cursor, query, params_list)
            self.connection.commit()
            return self.cursor.rowcount

        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"Error executing batch query: {e}")
            return None


    def begin_transaction(self):
        """Explicitly begin a transaction"""
        if self.connection:
            self.connection.autocommit = False

    def commit_transaction(self):
        """Commit the current transaction"""
        if self.connection:
            self.connection.commit()
            self.connection.autocommit = True

    def rollback_transaction(self):
        """Rollback the current transaction"""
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
        print("Itachi recipe database connection closed...")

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
            print("\n***************************************** Initiating SIKAR - N378 Reverse Posting... *******************************************")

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
                dbase = SikarDB()
                dbase.connect()
    
                query = """
                    INSERT INTO public.sikar_reverse_posting_sap(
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
    
                print("[INFO] Data inserted successfully into sikar_reverse_posting_sap.")
    
            except Exception as e:
                print(f"[ERROR] Error inserting reverse posting record: {e}")
                email.send_email(
                    filename=curr_file_path,
                    message='[ERROR] In Keep Record Method:- \n' + str(e)
                )
    
            finally:
                if dbase:
                    dbase.close()
    

    def change_flag(self, batch_no, ts):
            print("\n[INFO] Changing Flag...")
            try:
                dbase = SikarDB()
                dbase.connect()
                cursor = dbase.cursor
                # Define the SQL query
                sql = f"""
                UPDATE {BZ_TBL}
                SET r_flag = 1
                WHERE batch_no = %s AND ts = %s;
                """
                # Prepare data
                data = (batch_no, ts)
                # Execute the query
                cursor.execute(sql, data)
                dbase.connection.commit()
                print(f"  [INFO] Flag changed successfully for batch_no: {batch_no} and ts: {ts}")
            except Exception as e:
                print(f"  [ERROR] Error changing flag: {e}")
                email.send_email(filename=curr_file_path, message='[ERROR] In Change Flag Method:- \n' + str(e))
            finally:
                # Close the cursor and connection
                dbase.close()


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
                    print(f"[WARNING] Invalid datetime format: {datetime_value}")
                    date_part, time_part = "", ""
            else:
                date_part, time_part = "", ""
    
            recipe_name = plc_dict.get("recipe_name", "")
    
            if len(recipe_name) >= 8 and "~" in recipe_name:
                try:
                    parts = recipe_name.split("~")[-1]
                    year = parts[:4]
                    doc_number = parts[4:]
                except Exception:
                    print(f"Invalid recipe_name format: {recipe_name}")
                    year, doc_number = "", ""
            else:
                year, doc_number = "", ""
    
            total = 0
    
            json_record = {
                "date": date_part,
                "time": time_part,
                "plcdoc": doc_number,
                "gjahr": year,
                "plantCode": sap_dict.get("plant_code","N378"),
                "recipeNo": sap_dict.get("recipecode"),
                "recipeName": sap_dict.get("recipe_name"),
                "batchNo": plc_dict.get("batch_no"),
                "batchCount": plc_dict.get("batch_count"),
                "docNo": doc_number,
                "versionNo": sap_dict.get("prod_version",None),
                "sapCodeHdr": sap_dict.get("sap_code_hdr",None),
                "sapDescHdr": sap_dict.get("sap_desc_hdr",None),
                "prodStartDt": date_part,
                "prodEndDt": date_part,
                "quantity": total,
                "sapUomHdr": sap_dict.get("sap_uom_hdr","KG"),
                "headerflag1": sap_dict.get("headerflag1",None),
                "headerflag2": sap_dict.get("headerflag2",None),
                "headerflag3": sap_dict.get("headerflag3",None),
                "headerflag4": sap_dict.get("headerflag4",None),
                "headerflag5": sap_dict.get("headerflag5",None),
                "items": []
            }
    
    
            # Add GROUP A1 BIN-1 & BIN-2 items to the "items" list [BIN1, BIN2]
            for i in range(1, 3):
                bin_name = sap_dict.get(f"a1_ss0{i}_code")
                bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
                bin_mat_no = sap_dict.get(f"a1_ss0{i}_mat")
                bin_mat_name = sap_dict.get(f"a1_ss0{i}_matname") or plc_dict.get(f"bin{i}_name")
                bin_mat_name2 = sap_dict.get(f"a1_ss0{i}_matname2")
    
                if bin_mat_name2 and "DIR~" in bin_mat_name2:
                    bin_lockwt = sap_dict.get(f"a1_ss0{i}_tot")
    
                bin_check1 = sap_dict.get(f"bin{i}_check1")
                bin_check2 = sap_dict.get(f"bin{i}_check2")
                bin_flag1 = sap_dict.get(f"bin{i}_flag1",None)
                bin_flag2 = sap_dict.get(f"bin{i}_flag2",None)
                bin_flag3 = sap_dict.get(f"bin{i}_flag3",None)
                bin_flag4 = sap_dict.get(f"bin{i}_flag4",None)
                bin_flag5 = sap_dict.get(f"bin{i}_flag5",None)
    
                if bin_mat_name and bin_lockwt:
                    json_item = {
                        "itemNo": i,
                        "itemMatnr": bin_mat_no,  # Creating a unique material number
                        "itemQuantity": bin_lockwt,
                        "itemMeins": "KG",
                        "matname": bin_mat_name,
                        "matname2":bin_mat_name2,
                        "bin": bin_name,
                        "bin1Check1":bin_check1 ,
                        "bin1Check2": bin_check2,
                        "flag1": bin_flag1,
                        "flag2": bin_flag2,
                        "flag3": bin_flag3,
                        "flag4": bin_flag4,
                        "flag5": bin_flag5
                    }
                    json_record["items"].append(json_item)
    
        # Add GROUP A1 BIN-4 items to the "items" list [BIN4]
            bin_name = sap_dict.get(f"a1_ss04_code")
            bin_lockwt = plc_dict.get(f"bin4_lockwt")
            bin_mat_no = sap_dict.get(f"a1_ss04_mat")
            bin_mat_name = sap_dict.get(f"a1_ss04_matname") or plc_dict.get(f"bin4_name")
            bin_mat_name2 = sap_dict.get(f"a1_ss04_matname2")
    
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                    bin_lockwt = sap_dict.get(f"a1_ss04_tot")
    
            bin_check1 = sap_dict.get(f"bin4_check1")
            bin_check2 = sap_dict.get(f"bin4_check2")
            bin_flag1 = sap_dict.get(f"bin4_flag1",None)
            bin_flag2 = sap_dict.get(f"bin4_flag2",None)
            bin_flag3 = sap_dict.get(f"bin4_flag3",None)
            bin_flag4 = sap_dict.get(f"bin4_flag4",None)
            bin_flag5 = sap_dict.get(f"bin4_flag5",None)
    
            if bin_mat_name and bin_lockwt:
                json_item = {
                    "itemNo": 4,
                    "itemMatnr": bin_mat_no,  # Creating a unique material number
                    "itemQuantity": bin_lockwt,
                    "itemMeins": "KG",
                    "matname": bin_mat_name,
                    "matname2":bin_mat_name2,
                    "bin": bin_name,
                    "bin1Check1":bin_check1 ,
                    "bin1Check2": bin_check2,
                    "flag1": bin_flag1,
                    "flag2": bin_flag2,
                    "flag3": bin_flag3,
                    "flag4": bin_flag4,
                    "flag5": bin_flag5
                }
                json_record["items"].append(json_item)
    
        # Add GROUP A2 BIN-3 items to the "items" list [BIN3]
            bin_name = sap_dict.get(f"a2_ss03_code")
            bin_lockwt = plc_dict.get(f"bin3_lockwt")
            bin_mat_no = sap_dict.get(f"a2_ss03_mat")
            bin_mat_name = sap_dict.get(f"a2_ss03_matname") or plc_dict.get(f"bin3_name")
            bin_mat_name2 = sap_dict.get(f"a2_ss03_matname2")
    
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                 bin_lockwt = sap_dict.get(f"a2_ss03_tot")
    
            bin_check1 = sap_dict.get(f"bin3_check1")
            bin_check2 = sap_dict.get(f"bin3_check2")
            bin_flag1 = sap_dict.get(f"bin3_flag1",None)
            bin_flag2 = sap_dict.get(f"bin3_flag2",None)
            bin_flag3 = sap_dict.get(f"bin3_flag3",None)
            bin_flag4 = sap_dict.get(f"bin3_flag4",None)
            bin_flag5 = sap_dict.get(f"bin3_flag5",None)
            print(f"[DEBUG] GROUP 2 Processing BIN3: name={bin_mat_name}, lockwt={bin_lockwt}, bin = {bin_name}")
    
            if bin_mat_name and bin_lockwt:
                json_item = {
                    "itemNo": 3,
                    "itemMatnr": bin_mat_no,  # Creating a unique material number
                    "itemQuantity": bin_lockwt,
                    "itemMeins": "KG",
                    "matname": bin_mat_name,
                    "matname2":bin_mat_name2,
                    "bin": bin_name,
                    "bin1Check1":bin_check1 ,
                    "bin1Check2": bin_check2,
                    "flag1": bin_flag1,
                    "flag2": bin_flag2,
                    "flag3": bin_flag3,
                    "flag4": bin_flag4,
                    "flag5": bin_flag5
                }
                json_record["items"].append(json_item)
    
             # Add GROUP A2 BIN-5 & BIN-6 items to the "items" list [BIN5, BIN6]
            for i in range(5, 7):
                bin_name = sap_dict.get(f"a2_ss0{i}_code")
                bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
                bin_mat_no = sap_dict.get(f"a2_ss0{i}_mat")
                bin_mat_name = sap_dict.get(f"a2_ss0{i}_matname") or plc_dict.get(f"bin{i}_name")
                bin_mat_name2 = sap_dict.get(f"a2_ss0{i}_matname2")
    
                if bin_mat_name2 and "DIR~" in bin_mat_name2:
                    bin_lockwt = sap_dict.get(f"a2_ss0{i}_tot")
    
                bin_check1 = sap_dict.get(f"bin{i}_check1")
                bin_check2 = sap_dict.get(f"bin{i}_check2")
                bin_flag1 = sap_dict.get(f"bin{i}_flag1",None)
                bin_flag2 = sap_dict.get(f"bin{i}_flag2",None)
                bin_flag3 = sap_dict.get(f"bin{i}_flag3",None)
                bin_flag4 = sap_dict.get(f"bin{i}_flag4",None)
                bin_flag5 = sap_dict.get(f"bin{i}_flag5",None)
                print(f"[DEBUG] GROUP 2 Processing BIN{i} IN LOOP: name={bin_mat_name2}, lockwt={bin_name}")
    
                if bin_mat_name and bin_lockwt:
                    print(f"[DEBUG] GROUP 2 Processing BIN{i} IN LOOP: name={bin_mat_name2}, lockwt={bin_name}")
                    json_item = {
                        "itemNo": i,
                        "itemMatnr": bin_mat_no,  # Creating a unique material number
                        "itemQuantity": bin_lockwt,
                        "itemMeins": "KG",
                        "matname": bin_mat_name,
                        "matname2":bin_mat_name2,
                        "bin": bin_name,
                        "bin1Check1":bin_check1 ,
                        "bin1Check2": bin_check2,
                        "flag1": bin_flag1,
                        "flag2": bin_flag2,
                        "flag3": bin_flag3,
                        "flag4": bin_flag4,
                        "flag5": bin_flag5
                    }
                    json_record["items"].append(json_item)
    
    
            # Add GROUP A3 items to the "items" list [BIN7, BIN8, BIN9, BIN10, BIN11]
            for i in range(1, 6):
                bin_name = sap_dict.get(f"a3_b01_{i}_code")
                bin_lockwt = plc_dict.get(f"bin{i+6}_lockwt")
                bin_mat_no = sap_dict.get(f"a3_b01_{i}_mat")
                bin_mat_name = sap_dict.get(f"a3_b01_{i}_matname") or plc_dict.get(f"bin{i+6}_name")
                bin_mat_name2 = sap_dict.get(f"a3_b01_{i}_matname2")
    
                if bin_mat_name2 and "DIR~" in bin_mat_name2:
                    bin_lockwt = sap_dict.get(f"a3_b01_{i}_tot")
    
                bin_check1 = sap_dict.get(f"bin{i+6}_check1")
                bin_check2 = sap_dict.get(f"bin{i+6}_check2")
                bin_flag1 = sap_dict.get(f"bin{i+6}_flag1",None)
                bin_flag2 = sap_dict.get(f"bin{i+6}_flag2",None)
                bin_flag3 = sap_dict.get(f"bin{i+6}_flag3",None)
                bin_flag4 = sap_dict.get(f"bin{i+6}_flag4",None)
                bin_flag5 = sap_dict.get(f"bin{i+6}_flag5",None)
    
                if bin_mat_name and bin_lockwt:
                    json_item = {
                        "itemNo": i+6,
                        "itemMatnr": bin_mat_no,  # Creating a unique material number
                        "itemQuantity": bin_lockwt,
                        "itemMeins": "KG",
                        "matname": bin_mat_name,
                        "matname2":bin_mat_name2,
                        "bin": bin_name,
                        "bin1Check1":bin_check1 ,
                        "bin1Check2": bin_check2,
                        "flag1": bin_flag1,
                        "flag2": bin_flag2,
                        "flag3": bin_flag3,
                        "flag4": bin_flag4,
                        "flag5": bin_flag5
                    }
                    json_record["items"].append(json_item)
    
    
            # Add GROUP A4 items to the "items" list  [BIN12, BIN13, BIN14, BIN15]
            for i in range(6, 10):
                bin_name = sap_dict.get(f"a4_b01_{i}_code")
                bin_lockwt = plc_dict.get(f"bin{i+6}_lockwt")
                bin_mat_no = sap_dict.get(f"a4_b01_{i}_mat")
                bin_mat_name = sap_dict.get(f"a4_b01_{i}_matname") or plc_dict.get(f"bin{i+6}_name")
                bin_mat_name2 = sap_dict.get(f"a4_b01_{i}_matname2")
                # print(f"**********************************************************************  {bin_mat_name2}")
    
                if bin_mat_name2 and "DIR~" in bin_mat_name2:
                    bin_lockwt = sap_dict.get(f"a4_b01_{i}_tot")
    
                bin_check1 = sap_dict.get(f"bin{i+6}_check1")
                bin_check2 = sap_dict.get(f"bin{i+6}_check2")
                bin_flag1 = sap_dict.get(f"bin{i+6}_flag1",None)
                bin_flag2 = sap_dict.get(f"bin{i+6}_flag2",None)
                bin_flag3 = sap_dict.get(f"bin{i+6}_flag3",None)
                bin_flag4 = sap_dict.get(f"bin{i+6}_flag4",None)
                bin_flag5 = sap_dict.get(f"bin{i+6}_flag5",None)
    
                if bin_mat_name and bin_lockwt:
                    json_item = {
                        "itemNo": i+6,
                        "itemMatnr": bin_mat_no,  # Creating a unique material number
                        "itemQuantity": bin_lockwt,
                        "itemMeins": "KG",
                        "matname": bin_mat_name,
                        "matname2":bin_mat_name2,
                        "bin": bin_name,
                        "bin1Check1":bin_check1 ,
                        "bin1Check2": bin_check2,
                        "flag1": bin_flag1,
                        "flag2": bin_flag2,
                        "flag3": bin_flag3,
                        "flag4": bin_flag4,
                        "flag5": bin_flag5
                    }
                    json_record["items"].append(json_item)
    
    
        # Add GROUP A5 - WATER to the "items" list  [BIN16]
            bin_name = sap_dict.get(f"a5_wt_1_code")
            bin_lockwt = plc_dict.get(f"bin16_lockwt")
            bin_mat_no = sap_dict.get(f"a5_wt_1_mat")
            bin_mat_name = sap_dict.get(f"a5_wt_1_matname") or plc_dict.get(f"bin16_name")
            bin_mat_name2 = sap_dict.get(f"a5_wt_1_matname2")
    
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a5_wt_1_tot")
    
            bin_check1 = sap_dict.get(f"bin16_check1")
            bin_check2 = sap_dict.get(f"bin16_check2")
            bin_flag1 = sap_dict.get(f"bin16_flag1",None)
            bin_flag2 = sap_dict.get(f"bin16_flag2",None)
            bin_flag3 = sap_dict.get(f"bin16_flag3",None)
            bin_flag4 = sap_dict.get(f"bin16_flag4",None)
            bin_flag5 = sap_dict.get(f"bin16_flag5",None)
    
            if bin_mat_name and bin_lockwt:
                json_item = {
                    "itemNo": 16,
                    "itemMatnr": bin_mat_no,  # Creating a unique material number
                    "itemQuantity": bin_lockwt,
                    "itemMeins": "KG",
                    "matname": bin_mat_name,
                    "matname2":bin_mat_name2,
                    "bin": bin_name,
                    "bin1Check1":bin_check1 ,
                    "bin1Check2": bin_check2,
                    "flag1": bin_flag1,
                    "flag2": bin_flag2,
                    "flag3": bin_flag3,
                    "flag4": bin_flag4,
                    "flag5": bin_flag5
                }
                json_record["items"].append(json_item)
    
    
             # Add GROUP A6 - OIL to the "items" list   [BIN17, BIN18]
            for i in range(5, 7):
                bin_name = sap_dict.get(f"a6_ot_{i}_code")
                bin_lockwt = plc_dict.get(f"bin{i+12}_lockwt")
                bin_mat_no = sap_dict.get(f"a6_ot_{i}_mat")
                bin_mat_name = sap_dict.get(f"a6_ot_{i}_matname") or plc_dict.get(f"bin{i+12}_name")
                bin_mat_name2 = sap_dict.get(f"a6_ot_{i}_matname2")
    
                if bin_mat_name2 and "DIR~" in bin_mat_name2:
                    bin_lockwt = sap_dict.get(f"a6_ot_{i}_tot")
    
                bin_check1 = sap_dict.get(f"bin{i+12}_check1")
                bin_check2 = sap_dict.get(f"bin{i+12}_check2")
                bin_flag1 = sap_dict.get(f"bin{i+12}_flag1",None)
                bin_flag2 = sap_dict.get(f"bin{i+12}_flag2",None)
                bin_flag3 = sap_dict.get(f"bin{i+12}_flag3",None)
                bin_flag4 = sap_dict.get(f"bin{i+12}_flag4",None)
                bin_flag5 = sap_dict.get(f"bin{i+12}_flag5",None)
    
                if bin_mat_name and bin_lockwt:
                    json_item = {
                        "itemNo": i+12,
                        "itemMatnr": bin_mat_no,  # Creating a unique material number
                        "itemQuantity": bin_lockwt,
                        "itemMeins": "KG",
                        "matname": bin_mat_name,
                        "matname2":bin_mat_name2,
                        "bin": bin_name,
                        "bin1Check1":bin_check1 ,
                        "bin1Check2": bin_check2,
                        "flag1": bin_flag1,
                        "flag2": bin_flag2,
                        "flag3": bin_flag3,
                        "flag4": bin_flag4,
                        "flag5": bin_flag5
                    }
                    json_record["items"].append(json_item)
    
    
            # Add GROUP A7 M03 to M06 items to the "items" list   [BIN19, BIN20, BIN21, BIN22]
            for i in range(3, 7):
                bin_name = sap_dict.get(f"a7_m0{i}_code")
                bin_lockwt = plc_dict.get(f"bin{i+16}_lockwt")
                bin_mat_no = sap_dict.get(f"a7_m0{i}_mat")
                bin_mat_name = sap_dict.get(f"a7_m0{i}_matname") or plc_dict.get(f"bin{i+16}_name")
                bin_mat_name2 = sap_dict.get(f"a7_m0{i}_matname2")
    
                if bin_mat_name2 and "DIR~" in bin_mat_name2:
                    bin_lockwt = sap_dict.get(f"a7_m0{i}_tot")
    
                bin_check1 = sap_dict.get(f"bin{i+16}_check1")
                bin_check2 = sap_dict.get(f"bin{i+16}_check2")
                bin_flag1 = sap_dict.get(f"bin{i+16}_flag1",None)
                bin_flag2 = sap_dict.get(f"bin{i+16}_flag2",None)
                bin_flag3 = sap_dict.get(f"bin{i+16}_flag3",None)
                bin_flag4 = sap_dict.get(f"bin{i+16}_flag4",None)
                bin_flag5 = sap_dict.get(f"bin{i+16}_flag5",None)
    
                if bin_mat_name and bin_lockwt:
                    json_item = {
                        "itemNo": i+16,
                        "itemMatnr": bin_mat_no,  # Creating a unique material number
                        "itemQuantity": bin_lockwt,
                        "itemMeins": "KG",
                        "matname": bin_mat_name,
                        "matname2":bin_mat_name2,
                        "bin": bin_name,
                        "bin1Check1":bin_check1 ,
                        "bin1Check2": bin_check2,
                        "flag1": bin_flag1,
                        "flag2": bin_flag2,
                        "flag3": bin_flag3,
                        "flag4": bin_flag4,
                        "flag5": bin_flag5
                    }
                    json_record["items"].append(json_item)
    
            # Add GROUP A8 Y01 & Y02 items to the "items" list   [ BIN23, BIN24 ]
            for i in range(1, 3):
                bin_name = sap_dict.get(f"a8_y0{i}_code")
                bin_lockwt = plc_dict.get(f"bin{i+22}_lockwt")
                bin_mat_no = sap_dict.get(f"a8_y0{i}_mat")
                bin_mat_name = sap_dict.get(f"a8_y0{i}_matname") or plc_dict.get(f"bin{i+22}_name")
                bin_mat_name2 = sap_dict.get(f"a8_y0{i}_matname2")
    
                if bin_mat_name2 and "DIR~" in bin_mat_name2:
                    bin_lockwt = sap_dict.get(f"a8_y0{i}_tot")
    
                bin_check1 = sap_dict.get(f"bin{i+22}_check1")
                bin_check2 = sap_dict.get(f"bin{i+22}_check2")
                bin_flag1 = sap_dict.get(f"bin{i+22}_flag1",None)
                bin_flag2 = sap_dict.get(f"bin{i+22}_flag2",None)
                bin_flag3 = sap_dict.get(f"bin{i+22}_flag3",None)
                bin_flag4 = sap_dict.get(f"bin{i+22}_flag4",None)
                bin_flag5 = sap_dict.get(f"bin{i+22}_flag5",None)
    
                if bin_mat_name and bin_lockwt:
                    json_item = {
                        "itemNo": i+22,
                        "itemMatnr": bin_mat_no,  # Creating a unique material number
                        "itemQuantity": bin_lockwt,
                        "itemMeins": "KG",
                        "matname": bin_mat_name,
                        "matname2":bin_mat_name2,
                        "bin": bin_name,
                        "bin1Check1":bin_check1 ,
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
    
    
            print("  [INFO] Getting batch quantity...")
            for item in json_record.get("items", []):
                # print("inside items")
                if item.get("bin") != "WA01" and item.get("bin1Check1") != "MANUAL":
                    total += item.get("itemQuantity") or 0
    
            print("  [INFO] Updating header quantity...")
            json_record["quantity"] = round(total, 3)
    
            print("  [INFO] Preparing JSON ...")
            payload.append(json_record)
    
            formatted_payload = json.dumps(payload, separators=(",", ":"))
    
            final_json = {"data": formatted_payload}
    
            return json.dumps(final_json, indent=4)


    def call_api(self, plc_dict, sap_dict):
            ret_json = self.construct_json(plc_dict, sap_dict)
            print(f"  [INFO] Package sent to SAP: {ret_json}")
    
            headers = {"X-Requested-With": "*", "Content-Type": "application/json"}
            
            is_processing_required = 0
            
            response = requests.post(
                zplc_rev_posting_url,
                data=ret_json,
                headers=headers,
                auth=HTTPBasicAuth(username, password),
            )
    
            if response.status_code // 100 == 2:
                print(
                    f"  [SUCCESS] API call successful with status code {response.status_code}"
                )
                self.change_flag(plc_dict.get("batch_no"), plc_dict.get("ts"))
                try:
                    response_data = response.json()

                except ValueError:
                    print("  [ERROR] Response is not valid JSON.")
                    
            else:
                print(f"  [ERROR] API call failed with status code {response.status_code}")
                is_processing_required = 1
    
                try:
                    response_data = response.json()
                    print("Error Response JSON:", json.dumps(response_data, indent=4))
                except ValueError:
                    print("  [ERROR] Error response is not valid JSON.")
                    print("  [ERROR] Raw Response Text:", response.text)
                    email.send_email(
                        filename=curr_file_path,
                        message="[ERROR] In Call Api Method:- \n"
                        + str(response.status_code)
                        + str(response.text),
                    )
    
            plant_name = sap_dict.get("plant_code", "N378")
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
    
            print("################################################  Book Keeping is done for batch number: ", batch_number, " ################################################")
    

    def propagate_virtual_bin_details(self, data: dict) -> dict:
        if not isinstance(data, dict):
            print("[Error]: 'data' is not a dictionary or is None. Skipping propagation.")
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


        # A1 Group Bin Propagation [SS04]
        virtual_key = f"a1_ss04_virtual"
        print(f"Processing {virtual_key}: {data.get(virtual_key)}")
        entries = str(data.get(virtual_key, "")).split("~")
        for entry in entries:
            if "-" in entry:
                try:
                    virtual_bin, code = entry.strip().split("-")
                    virtual_bin = virtual_bin.strip()
                    code = code.strip()

                    for field in fields:
                        src_key = f"a1_ss04_{field}"
                        dest_key = f"{virtual_bin}_{field}"
                        data[dest_key] = data.get(src_key, "")
                    data[f"{virtual_bin}_code"] = code
                except ValueError:
                    print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # A2 Group Bin Propagation [SS03]
        virtual_key = f"a2_ss03_virtual"
        print(f"Processing {virtual_key}: {data.get(virtual_key)}")
        entries = str(data.get(virtual_key, "")).split("~")
        for entry in entries:
            if "-" in entry:
                try:
                    virtual_bin, code = entry.strip().split("-")
                    virtual_bin = virtual_bin.strip()
                    code = code.strip()

                    for field in fields:
                        src_key = f"a2_ss03_{field}"
                        dest_key = f"{virtual_bin}_{field}"
                        data[dest_key] = data.get(src_key, "")
                    data[f"{virtual_bin}_code"] = code
                except ValueError:
                    print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # A2 Group Bin Propagation [SS05, SS06]
        for i in range(5,7):
            virtual_key = f"a2_ss0{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            # print(f"Entries for {virtual_key}: {entries}")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()
                        # print(f"Virtual Bin: {virtual_bin}, Code: {code}")

                        for field in fields:
                            src_key = f"a2_ss0{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # A3 Group Bin Propagation [B01_1, B01_2, B01_3, B01_4, B01_5]
        for i in range(1, 6):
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


        # A4 Group Bin Propagation [B01_6, B01_7, B01_8, B01_9]
        for i in range(6, 10):
            virtual_key = f"a4_b01_{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"a4_b01_{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")



        # # A5 Group Bin Propagation [WT_1]
        # virtual_key = f"bin{i}_virtual"
        # print(f"Processing {virtual_key}: {data.get(virtual_key)}")
        # entries = str(data.get(virtual_key, "")).split("~")
        # for entry in entries:
        #     if "-" in entry:
        #         try:
        #             virtual_bin, code = entry.strip().split("-")
        #             virtual_bin = virtual_bin.strip()
        #             code = code.strip()

        #             for field in fields:
        #                 src_key = f"bin{i}_{field}"
        #                 dest_key = f"{virtual_bin}_{field}"
        #                 data[dest_key] = data.get(src_key, "")
        #             data[f"{virtual_bin}_code"] = code
        #         except ValueError:
        #             print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # A6 Group Bin Propagation [OT_5, OT_6]
        for i in range(5, 7):
            virtual_key = f"a6_ot_{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"a6_ot_{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # # A7 Group Bin Propagation [M03, M04, M05, M06]
        # for i in range(1, 22):
        #     virtual_key = f"bin{i}_virtual"
        #     print(f"Processing {virtual_key}: {data.get(virtual_key)}")
        #     entries = str(data.get(virtual_key, "")).split("~")
        #     for entry in entries:
        #         if "-" in entry:
        #             try:
        #                 virtual_bin, code = entry.strip().split("-")
        #                 virtual_bin = virtual_bin.strip()
        #                 code = code.strip()

        #                 for field in fields:
        #                     src_key = f"bin{i}_{field}"
        #                     dest_key = f"{virtual_bin}_{field}"
        #                     data[dest_key] = data.get(src_key, "")
        #                 data[f"{virtual_bin}_code"] = code
        #             except ValueError:
        #                 print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # # A8 Group Bin Propagation [Y01, Y02]
        # for i in range(1, 22):
        #     virtual_key = f"bin{i}_virtual"
        #     print(f"Processing {virtual_key}: {data.get(virtual_key)}")
        #     entries = str(data.get(virtual_key, "")).split("~")
        #     for entry in entries:
        #         if "-" in entry:
        #             try:
        #                 virtual_bin, code = entry.strip().split("-")
        #                 virtual_bin = virtual_bin.strip()
        #                 code = code.strip()

        #                 for field in fields:
        #                     src_key = f"bin{i}_{field}"
        #                     dest_key = f"{virtual_bin}_{field}"
        #                     data[dest_key] = data.get(src_key, "")
        #                 data[f"{virtual_bin}_code"] = code
        #             except ValueError:
        #                 print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")

        return data


    def process_json_recipe(self, plc_dict):
        print("\n[INFO] Processing recipe JSON...")

        dbase = None

        try:
            recipe_name = plc_dict.get("recipe_name")

            if not recipe_name:
                print("[WARNING] No recipe_name found in PLC data.")
                return None

            recipe_search = recipe_name + "%"

            dbase = ItachiDB()
            dbase.connect()

            query = f"SELECT recipe FROM from_sap_string_recipe WHERE recipe_name like '{recipe_name}';"
            # print(f" [DEBUG] Executing query: {query}")
            result = dbase.execute_query(query)

            if result:
                json_string = result[0][0]
                print(f"[INFO]: Retrieved JSON string for recipe '{recipe_name}'")
                # Convert JSON string to dictionary
                try:
                    sap_dict = json.loads(json_string)
                    print(f"[INFO]: Converted JSON string to dictionary for recipe")
                    return sap_dict

                except json.JSONDecodeError as e:
                    print(f"[ERROR]: Error decoding JSON for recipe '{recipe_name}': {str(e)}")
                    email.send_email(filename=curr_file_path, message='[ERROR] In Process Json Recipe Method:- \n' + str(e))
                    return None
            else:
                print(f"[WARNING]: No JSON recipe found for recipe name: {recipe_name}, returning empty dict")
                return None

        except Exception as e:
            print(f"[ERROR]: Error while processing JSON recipe for recipe name '{recipe_name}': {str(e)}")
            email.send_email(filename=curr_file_path, message='[ERROR] In Process Json Recipe Method:- \n' + str(e))
            return None
        finally:
                dbase.close()


    def process_batch_row(self, tbl, row):
        print("\n[INFO] Processing batch row...")

        columns = TABLE_SCHEMA.get(tbl)


        plc_dict = {columns[i]: row[i] for i in range(len(columns))}
        return plc_dict


    def get_batch_data(self):
        dbase = None
        print(f"\n[INFO] Getting Batch Data Where r_flag = 0 for the table:- {BZ_TBL}")
        try:
            dbase = SikarDB()
            dbase.connect()

            columns = TABLE_SCHEMA.get(BZ_TBL)

            if not columns:
                print(f"  [ERROR] No schema found for table '{BZ_TBL}'.")
                return

            select_cols = ", ".join(columns)

            query = f"""
                SELECT {select_cols}
                FROM {BZ_TBL}
                WHERE r_flag = 0
                ORDER BY batch_no;
            """

            result = dbase.execute_query(query)

            print(f"  [INFO] Retrieved {len(result) if result else 0} batch records.")

            # exit(0)

            if not result:
                print("  [WARNING] No batch data found for the given date and time.")
                return

            for row in result:

                plc_dict = self.process_batch_row(BZ_TBL, row)
                print(f"  [DEBUG] PLC Dict: {plc_dict}")
                
                sap_dict = self.process_json_recipe(plc_dict)
                print(f"  [DEBUG] SAP Dict: {sap_dict}")
                
                if not plc_dict or not sap_dict:
                    print("  [WARNING] PLC or SAP dict is empty. Skipping batch.")
                    continue
                
                sap_dict = self.propagate_virtual_bin_details(sap_dict)

                if not sap_dict:
                    print("  [WARNING] SAP recipe not found. Sending empty Sap dict.")
                    sap_dict = {}

                self.call_api(plc_dict, sap_dict)

        except Exception as e:
            print(f"[ERROR] Error occurred while getting batch data: {str(e)}")
            email.send_email(
                filename=curr_file_path,
                message="[ERROR] In Get Batch Data Method:- \n" + str(e),
                table_name=BZ_TBL,
            )

        finally:
            if dbase:
                dbase.close()



def n378_reverse_posting():
    api = DynamicJsonAPI()
    api.get_batch_data()


if __name__ == "__main__":
    n378_reverse_posting()
