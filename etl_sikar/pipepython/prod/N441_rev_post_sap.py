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
        self.url = zplc_rev_posting_url
        headers = {
            "X-Requested-With": "*",  # Use * as requested
            "Content-Type": "application/json"
        }

    def get_last_posted_batch(self, plant_name, tbl):
        dbase = None
        try:
            dbase = SikarDB()
            dbase.connect()

            print(f"[INFO] Getting last posted batch for plant: {plant_name}")

            query =f"""
                SELECT batch_number
                FROM {tbl}
                WHERE plant_name = %s
                ORDER BY batch_number DESC
                LIMIT 1;
            """

            result = dbase.execute_query(query, (plant_name,))

            if result:
                last_batch = result[0][0]
                # latest_entrydatetime = latest_en/trydatetime.strftime('%Y-%m-%d %H:%M:%S')
                print("[DEBUG] Last Posted Batch:", last_batch)
                # exit(0)
                return last_batch
            else:
                print("[DEBUG] No previous record found in the reverse post table. Exiting...")
                # fb_batch = self.fallback_batch(plant_name, tbl)
                # return fb_batch
                exit(0)

        except psycopg2.Error as e:
            print(f"[DB Error] Error in get_last_posted_batch: {e}")
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Last Posted Batch Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        except Exception as e:
            print("[CRITICAL] Exception in get_last_posted_batch:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Last Posted Batch Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        finally:
            # if dbase:
            dbase.close()


    def fallback_batch(self, plant_name, tbl):
        dbase = None
        try:
            dbase = SikarDB()
            dbase.connect()

            print(f"[INFO] Getting fallback batch for plant: {plant_name}")

            current = datetime.now()
            fallback_ts = current - timedelta(hours=24)
            fallback_ts = fallback_ts.strftime("%Y-%m-%d %H:%M:%S")

            query = f"""
                SELECT batch_no
                FROM {tbl}
                WHERE ts >= {fallback_ts}
                ORDER BY batch_no ASC
                LIMIT 1;
            """

            rows = dbase.execute_query2(query)

            if not rows or not rows[0] or not rows[0][0]:
                print("[FATAL] No records found in batch table. Quitting...")
                exit(2)

            fallback_batch = rows[0][0]

            # if isinstance(dt, datetime):
            #     formatted = dt.strftime('%Y-%m-%d %H:%M:%S')
            # else:
            #     formatted = str(dt)

            print("[DEBUG] Fallback Batch:", fallback_batch)
            return fallback_batch

        except psycopg2.Error as e:
            print("[ERROR] Database error while fetching fallback batch:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Fallback Batch Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        except Exception as e:
            print("[ERROR] Error while fetching fallback batch:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get fallback batch:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        finally:
            # if dbase:
            dbase.close()      

    def get_latest_batch(self, plant_name, tbl):
        dbase = None
        try:
            dbase = SikarDB()
            dbase.connect()

            print(f"[INFO] Getting latest batch for plant: {plant_name}")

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

            # if isinstance(dt, datetime):
            #     formatted = dt.strftime('%Y-%m-%d %H:%M:%S')
            # else:
            #     formatted = str(dt)

            print("[DEBUG] Latest Batch:", latest_batch)
            return latest_batch

        except psycopg2.Error as e:
            print("[ERROR] Database error while fetching latest batch:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Latest Batch Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        except Exception as e:
            print("[ERROR] Error while fetching latest batch:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Latest Batch Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        finally:
            # if dbase:
            dbase.close()         


    def get_max_timestamp(self, plant_name, tbl):
        dbase = None
        try:
            dbase = SikarDB()
            dbase.connect()

            print(f"[INFO] Getting max timestamp for plant: {plant_name}")

            query = f"""
                SELECT ts
                FROM {tbl}
                WHERE ts IS NOT NULL
                ORDER BY ts DESC
                LIMIT 1;
            """

            rows = dbase.execute_query2(query)

            if not rows or not rows[0] or not rows[0][0]:
                print("[FATAL] No records found in batch table. Quitting...")
                exit(2)

            dt = rows[0][0]

            if isinstance(dt, datetime):
                formatted = dt.strftime('%Y-%m-%d %H:%M:%S')
            else:
                formatted = str(dt)

            print("[DEBUG] Max Timestamp:", formatted)
            return formatted

        except psycopg2.Error as e:
            print("[ERROR] Database error while fetching max timestamp:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Max TimeStamp Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        except Exception as e:
            print("[ERROR] Error while fetching max timestamp:", e)
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Max TimeStamp Method:- \n' + str(e),
                table_name=tbl
            )
            return "1970-01-01 00:00:00"

        finally:
            # if dbase:
            dbase.close()

    def get_batch_data(self, last_posted_batch, tbl):
        dbase = None
        regex = "~[0-9]{4}([0-9]{3})"
        try:
            dbase = SikarDB()
            dbase.connect()

            print(f"\n[INFO] Getting batch data after batch: {last_posted_batch}")
        #    exit(0)
            columns = TABLE_SCHEMA.get(tbl)

            if not columns:
                print(f"[ERROR] No schema found for table: {tbl}")
                return

            select_cols = ', '.join(columns)

            query = f"""
                SELECT {select_cols}
                    FROM {tbl}
                WHERE batch_no > '{last_posted_batch}'
                    AND SUBSTRING(recipe_name FROM '{regex}') = '441';
            """

            # query = f"""
            #         SELECT {select_cols}
            #         FROM {tbl}
            #         WHERE batch_no = 45352
            #         AND SUBSTRING(recipe_name FROM '{regex}') = '441';
            # """
            
            # print(f"[DEBUG] Executing query: {query}")

            result = dbase.execute_query(query)

            print(f"[INFO] Retrieved {len(result) if result else 0} batch records.Sending for Processing...")
            dbase.close()

            # exit(0)

            if result:
                for row in result:
                    
                    plc_dict = self.process_batch_row(tbl, row)
                    # print(f"[DICT INFO] PLC Dict: {plc_dict}")
                    
                    sap_dict = self.process_json_recipe(plc_dict)
                    # print(f"[DICT INFO] SAP Dict: {sap_dict}")
                    
                    # exit(0)
                    
                    if not plc_dict or not sap_dict:
                        print("[WARNING] Either plc_dict or sap_dict is empty. Skipping reverse posting...")
                    if not sap_dict:
                        sap_dict = {}
                    
                    sap_dict = self.propagate_virtual_bin_details(sap_dict)

                    self.call_api(plc_dict, sap_dict)
            else:
                print("[WARNING] No batch data found for the given date and time...")

        except Exception as e:
            print(f"[ERROR] Error in get_batch_data: {str(e)}")
            email.send_email(
                filename=curr_file_path,
                message='[ERROR] In Get Batch Data Method:- \n' + str(e),
                table_name=tbl
            )

        # finally:
        #     if dbase:
        #         dbase.close()

    def process_batch_row(self, tbl, row):
        print("\n[INFO] Processing batch row...")

        columns = TABLE_SCHEMA.get(tbl)


        plc_dict = {columns[i]: row[i] for i in range(len(columns))}
        return plc_dict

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

    def call_api(self, plc_dict, sap_dict):
        ret_json = self.construct_json(plc_dict, sap_dict)

        # print(f"\nConstructed JSON for SAP: {ret_json}")
        #for test
        # print("\n[TEST MODE] Stopping before SAP API call.")
        
        # exit(0)
        
        print("\nCalling reverse posting API...")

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
            print(f"API call successful with status code {response.status_code}")
            try:
                response_data = response.json()
                print("Response JSON:", json.dumps(response_data, indent=4))
            except ValueError:
                print("Response is not a valid JSON")
        else:
            print(f"API call failed with status code {response.status_code}")
            is_processing_required = 1

            try:
                response_data = response.json()
                print("Error Response JSON:", json.dumps(response_data, indent=4))
            except ValueError:
                print("Error response is not a valid JSON")
                print("Raw Response Text:", response.text)
                email.send_email(
                    filename=curr_file_path,
                    message='[ERROR] In Call Api Method:- \n' + str(response.status_code) + str(response.text)
                )

        plant_name = sap_dict.get("plant_code", "N441")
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






    # def call_api(self, plc_dict, sap_dict):
    #     ret_json = self.construct_json(plc_dict, sap_dict)

    #     print(f"\nConstructed JSON for SAP: {ret_json}")
    #     print("\nCalling reverse posting API...")

    #     headers = {
    #         "X-Requested-With": "*",
    #         "Content-Type": "application/json"
    #     }

    #     is_processing_required = 0

    #     response = requests.post(zplc_rev_posting_url, data=ret_json, headers=headers,auth=HTTPBasicAuth(username, password))
    #     if response.status_code // 100 == 2:
    #         print(f"API call successful with status code {response.status_code}")
    #         try:
    #             response_data = response.json()  # Get the response as JSON
    #             print("Response JSON:", json.dumps(response_data, indent=4))
    #         except ValueError:
                
    #             print("Response is not a valid JSON")
    #             # print("Raw Response Text:", response.text)
    #     else:
    #         print(f"API call failed with status code {response.status_code}")
    #         is_processing_required = 1
    #         try:
    #             response_data = response.json()  # Attempt to get the error response as JSON
    #             print("Error Response JSON:", json.dumps(response_data, indent=4))
    #         except ValueError:
    #             print("Error response is not a valid JSON")
    #             print("Raw Response Text:", response.text)
    #             email.send_email(filename=curr_file_path, message='[ERROR] In Call Api Method:- \n' + str(response.status_code) + str(response.text))
    #             return response.status_code, response.text

    #         plant_name = sap_dict.get("plant_code", "N441")
    #         date_time = plc_dict.get("ts", "")
    #         processing_required = is_processing_required
    #         batch_number = plc_dict.get("batch_no")
    #         return_code = response.status_code
    #         return_message = response.text
    #         json_string = ret_json
    #         api_return_code = response.status_code

    #         self.keep_record(
    #             plant_name,
    #             date_time,
    #             processing_required,
    #             batch_number,
    #             return_code,
    #             return_message,
    #             json_string,
    #             api_return_code
    #         )

    #         print("Book Keeping is done...")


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

        tot_quantity = self.calculate_total_quantity(plc_dict)

        json_record = {
            "date": date_part,
            "time": time_part,
            "plcdoc": doc_number,
            "gjahr": year,
            "plantCode": sap_dict.get("plant_code","N441"),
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
            "quantity": tot_quantity,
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


        payload.append(json_record)
        formatted_payload = json.dumps(payload, separators=(',', ':'))
        final_json = {
            "data": formatted_payload
        }
        return json.dumps(final_json, indent=4)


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
  
    def calculate_total_quantity(self, plc_dict):
        print("\n[INFO] Calculating batch weight...")

        total_quantity = 0

        for key, value in plc_dict.items():
            if key.startswith("bin") and key.endswith("_lockwt") and key != "bin16_lockwt":  # Exclude bin16_lockwt as it's for water
                try:
                    if value is not None and value != "":
                        total_quantity += float(value)
                except (TypeError, ValueError):
                    print(f"[ERROR] Invalid quantity for {key}: {value}")

        return total_quantity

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

    def execute_poultry_feed(self):
        plant_name = "N441"
        rev_post_tbl='sikar_reverse_posting_sap'
        batch_tbl = "sikar_bz_batchqtytable1"

        lst_pstd_batch = self.get_last_posted_batch(plant_name, rev_post_tbl)

        if lst_pstd_batch == "1970-01-01 00:00:00":
            print(f"[ERROR] {plant_name} might be getting exception. No timestamp returned.")
            return 0

        # ltst_batch = self.get_latest_batch(plant_name, table_name)

        print(lst_pstd_batch, batch_tbl)

        self.get_batch_data(
            lst_pstd_batch,
            batch_tbl
        )

        print("\nNothing to Do. Reverse Posting is Completed.")

    def get_records_to_process(self):
        ret = self.execute_poultry_feed()
        return ret


def n441_reverse_posting():
    api = DynamicJsonAPI()
    print("\n***************************************************** Initiating SIKAR - N441 Reverse Posting... *****************************************************")
    api.get_records_to_process()


if __name__ == "__main__":
    n441_reverse_posting()




























# '''
# 1. get the batch data from the tables of all plants where the reverse posting is not done 
# 2. If the reverse posting is not done, Pick the recipe Number from the batch_data and find the correspoding json
# 3. create a temporary structure for hollding all the data 
# 4. Map to the json formatted here
# 5. send it to sap

# '''

# import requests
# from requests.auth import HTTPBasicAuth
# import json
# import psycopg2
# from psycopg2 import sql, extras
# from datetime import datetime , timedelta
# import time
# import calendar
# import smtplib
# from email.mime.text import MIMEText
# from email.mime.multipart import MIMEMultipart
# from mail import ErrorNotificationService
# import os


# email = ErrorNotificationService()
# curr_file_path = os.path.abspath(__file__)


# #zplc_rev_posting_url = "https://ibg-bi-subaccount-cf-dev-com-plt-bi-farms-manager.cfapps.ap11.hana.ondemand.com/Plc_Automation/PLCReversePostingSet"
# zplc_rev_posting_url = "http://ibgsaps4prd.abisexport.com:8001/sap/opu/odata/SAP/ZPLC_SAP_AUTOMATION_SRV/PLCReversePostingSet"

# username = "IBGEFFORT"
# password = "iBgPLC@cs25"
# DEFAULT_DATE = "2026-01-01 00:00:00"

# sender_email = 'noreply.plc@ibgroup.co.in'
# receiver_email1 = 'mneehar@gmail.com'
# receiver_email2 = 'naresh.dewangan@ibgroup.co.in'
# receiver_email3 = 'ankit.tiwary@thingsi.in'
# subject = 'Reverse Posting from Scada to SAP'
# message_body = ""
# password1 = 'bcl8vw$j'

# TABLE_SCHEMA = {
#     "sikar_bz_batchqtytable1": [
#         "ts", "batch_no", "batch_count", "recipe_name", "recipe_no", "bin1_lockwt", "bin2_lockwt", "bin3_lockwt",
#         "bin4_lockwt", "bin5_lockwt", "bin6_lockwt", "bin7_lockwt", "bin8_lockwt", "bin9_lockwt", "bin10_lockwt",
#         "bin11_lockwt", "bin12_lockwt", "bin13_lockwt", "bin14_lockwt", "bin15_lockwt", "bin16_lockwt", "bin17_lockwt",
#         "bin18_lockwt", "bin19_lockwt", "bin20_lockwt", "bin21_lockwt", "bin22_lockwt", "bin23_lockwt", "bin24_lockwt",
#         "bin1_name", "bin2_name", "bin3_name", "bin4_name", "bin5_name", "bin6_name", "bin7_name", "bin8_name", "bin9_name", 
#         "bin10_name", "bin11_name", "bin12_name", "bin13_name", "bin14_name", "bin15_name", "bin16_name", "bin17_name", "bin18_name", 
#         "bin19_name", "bin20_name", "bin21_name", "bin22_name", "bin23_name", "bin24_name"
#     ]
# }


# class Database:
#     def __init__(self):
#         self.host = "127.0.0.1"
#         self.database = "ibg_sikar"
#         self.user = "postgres"
#         self.password = "Nmnv@12021976"
#         self.port = 5432
#         self.connection = None
#         self.cursor = None
        

#     def connect(self):
#         try:
#             self.connection = psycopg2.connect(
#                 host=self.host,
#                 database=self.database,
#                 user=self.user,
#                 password=self.password,
#                 port=self.port
#             )
#             self.cursor = self.connection.cursor(cursor_factory=extras.DictCursor)
#             print("Database connection established.")
#         except psycopg2.Error as e:
#             print(f"Error connecting to database: {e}")


#     def close(self):
#         if self.cursor:
#             self.cursor.close()
#         if self.connection:
#             self.connection.close()
#         print("Database connection closed.")


#     def execute_query(self, query, params=None):
#         """Execute a query (SELECT, INSERT, UPDATE, DELETE)"""
#         try:
#             self.cursor.execute(query, params)
#             if query.strip().upper().startswith("SELECT"):
#                 return self.cursor.fetchall()  # Return results for SELECT
#             else:
#                 self.connection.commit()  # Commit for INSERT, UPDATE, DELETE
#                 return self.cursor.rowcount  # Return affected rows count
#         except psycopg2.Error as e:
#             self.connection.rollback()
#             print(f"Error executing query: {e}")
#             raise
        

#     def execute_query2(self, query, params=None):
#         """Execute a query and return results for SELECT or CTEs, else commit."""
#         try:
#             self.cursor.execute(query, params)
#             first_word = query.lstrip().split()[0].upper()
#             if first_word in ("SELECT", "WITH"):
#                 return self.cursor.fetchall()
#             else:
#                 self.connection.commit()
#                 return self.cursor.rowcount
#         except psycopg2.Error as e:
#             self.connection.rollback()
#             print(f"Error executing query: {e}")
#             raise
        

#     def execute_stored_procedure(self, proc_name, params=None):
#         """Execute a stored procedure with optional parameters"""
#         if not self.cursor or not self.connection:
#             print("Database connection not established")
#             return False
#         try:
#             # Construct the CALL statement with the appropriate number of parameters
#             placeholders = ','.join(['%s'] * len(params)) if params else ''
#             call_statement = f"CALL {proc_name}({placeholders})"
            
#             # Execute the procedure using execute() instead of callproc()
#             self.cursor.execute(call_statement, params)
#             self.connection.commit()
#             print(f"Successfully executed procedure {proc_name}")
#             return True
                
#         except psycopg2.Error as e:
#             self.connection.rollback()
#             print(f"Error executing stored procedure '{proc_name}': {str(e)}")
#             return False
            
#         except Exception as e:
#             self.connection.rollback()
#             print(f"Unexpected error in procedure '{proc_name}': {str(e)}")
#             return False
       

#     def execute_many(self, query, params_list):
#         """Execute a batch of commands with different parameters"""
#         try:
#             extras.execute_batch(self.cursor, query, params_list)
#             self.connection.commit()
#             return self.cursor.rowcount
#         except psycopg2.Error as e:
#             self.connection.rollback()
#             print(f"Error executing batch query: {e}")
#             return None


#     def begin_transaction(self):
#         """Explicitly begin a transaction"""
#         if self.connection:
#             self.connection.autocommit = False


#     def commit_transaction(self):
#         """Commit the current transaction"""
#         if self.connection:
#             self.connection.commit()
#             self.connection.autocommit = True


#     def rollback_transaction(self):
#         """Rollback the current transaction"""
#         if self.connection:
#             self.connection.rollback()
#             self.connection.autocommit = True



# class DynamicJsonAPI:
#     def __init__(self):
#         self.url = zplc_rev_posting_url
#         headers = {
#             "X-Requested-With": "*",  # Use * as requested
#             "Content-Type": "application/json"
#         }


#     def get_min_timestamp(self,plant_name):
#         # datetime of the lastest entry in reverse posting table is the minimum timestamp
#         print(f"[INFO] Getting the min timestamp for the Plant:- '{plant_name}'")
#         try:
#             dbase = Database()
#             dbase.connect()            
#             query = f"select date_time from sikar_reverse_posting_sap where plant_name = %s order by date_time desc limit 1;"
#             result = dbase.execute_query(query, (plant_name,))
#             if result:
#                 latest_entrydatetime = result[0][0]                
#                 latest_entrydatetime = latest_entrydatetime.strftime('%Y-%m-%d %H:%M:%S')  # Format as 'YYYYMMDDHHMMSS'                
#                 # print(" [DEBUG] Min datetime:", latest_entrydatetime )
                
#                 return latest_entrydatetime
#             else:
#                 print(" [DEBUG] No records found in the table. Returning the DEFAULT_DATE:" , DEFAULT_DATE)
#                 return DEFAULT_DATE            
            
#         except psycopg2.Error as e:
#             print(f"[DB Error] General DB error: {e}")
#             return "1970-01-01 00:00:00"
        
#         except Exception as e:
#             print("[CRITICAL] Exception while getting the minimum timestamp:", e)
#             return "1970-01-01 00:00:00"

#         finally:
#             dbase.close()
#             # print("Database connection closed in min datetime function...")


#     def get_max_timestamp(self, plant_name, tbl):
#         print("\n [INFO] Getting the max timestamp for the plant:", plant_name)
#         try:
#             dbase = Database()
#             dbase.connect()
#             query = f"""
#                 SELECT ts FROM {tbl}
#                 WHERE ts IS NOT NULL
#                 ORDER BY ts DESC LIMIT 1;
#             """
#             rows = dbase.execute_query2(query)
#             if not rows or not rows[0] or not rows[0][0]:
#                 print("[FATAL] No records found in the batch table. Quiting......")
#                 exit(2)

#             dt = rows[0][0]
#             if isinstance(dt, datetime):
#                 formatted = dt.strftime('%Y-%m-%d %H:%M:%S')
#             else:
#                 formatted = str(dt)

#             # print(" [DEBUG] Max timestamp:", formatted)
#             return formatted

#         except psycopg2.Error as e:
#             print("[ERROR] Database error while fetching max datetime:", e)
#             email.send_email(filename=curr_file_path, message='[ERROR] In Get Max TimeStamp Method:- \n' + str(e), table_name=tbl)
#             return "1970-01-01 00:00:00"
        
#         except Exception as e:
#             print("[ERROR] Error fetching max datetime:", e)
#             email.send_email(filename=curr_file_path, message='[ERROR] In Get Max TimeStamp Method:- \n' + str(e), table_name=tbl)
#             return "1970-01-01 00:00:00"
        
#         finally:
#             dbase.close()


#     def get_batch_data(self, min_timestamp, max_timestamp, tbl):
#         print(f"\n[INFO] Getting batch data for the date-time range: {min_timestamp} to {max_timestamp}")
#         try:
#             dbase = Database()
#             dbase.connect()
            
#             # --- Build columns and query dynamically from schema ---
#             columns = TABLE_SCHEMA.get(tbl)
#             # print(f"\n[COL] {columns}")
            
#             if not columns:
#                 print(f"[ERROR] No schema found for table '{tbl}'.")
#                 return

#             select_cols = ', '.join(columns)
#             # print(f"\n[SELECTED COL] {select_cols}\n")
            
#             query = f"""
#             SELECT {select_cols}
#             FROM {tbl}
#             WHERE ts > '{min_timestamp}' AND ts <= '{max_timestamp}';
#             """

#             # query = f"""
#             # SELECT {select_cols}
#             # FROM {tbl}
#             # WHERE batch_no = '27034';
#             # """

#             result = dbase.execute_query(query)
#             print(f"[INFO] Retrieved {len(result) if result else 0} batch records.")
            
#             if result:
#                 for row in result:
                    
#                     plc_dict = self.process_batch_row(tbl, row)
#                     # print(f"[DICT INFO] PLC Dict: {plc_dict}")
                    
#                     sap_dict = self.process_json_recipe(plc_dict)
#                     # print(f"[DICT INFO] SAP Dict: {sap_dict}")
                    
#                     if not plc_dict or not sap_dict:
#                         print("[WARNING] Either plc_dict or sap_dict is empty. Skipping reverse posting...")
                    
#                     if not sap_dict:
#                         sap_dict = {}
                    
#                     self.call_api(plc_dict, sap_dict)
#             else:
#                 print("[WARNING] No batch data found for the given date and time...")

#         except Exception as e:
#             print(f"[ERROR] Error occurred while getting batch data: {str(e)}")
#             email.send_email(filename=curr_file_path, message='[ERROR] In Get Batch Data Method:- \n' + str(e), table_name=tbl)
#         finally:
#             dbase.close()


#     def process_batch_row(self, tbl, row):
#         print("\n[INFO] Processing batch data...")
#         columns = TABLE_SCHEMA.get(tbl)

#         # Creating a dictionary by mapping column names to their corresponding values
#         plc_dict = {columns[i]: row[i] for i in range(len(columns))}

#         print(" [DEBUG] Processed Row Data:")
#         for key, value in plc_dict.items():
#             print(f"   {key}: {value}")

#         return plc_dict


#     def process_json_recipe(self, plc_dict):
#         print("\n[INFO]: Processing recipe data...")
#         try:
#             # Extract the recipe_name from the input dictionary
#             recipe_name = plc_dict.get("recipe_name")
#             if not recipe_name:
#                 print("[WARNING] No recipe name found in the input dictionary...")
#                 return None
#             # line = BATCH_LINE.get(tbl)
#             recipe_name = recipe_name+"%"
            
#             dbase = Database()
#             dbase.connect()
#             # Construct the query dynamically
#             query = f"SELECT recipe FROM sikar_from_sap_string_recipe WHERE recipe_name like '{recipe_name}';"
#             print(f" [DEBUG] Executing query: {query}")
#             result = dbase.execute_query(query)
#             if result:
#                 json_string = result[0][0]
#                 print(f"[INFO]: Retrieved JSON string for recipe '{recipe_name}': {json_string}")
#                 # Convert JSON string to dictionary
#                 try:
#                     sap_dict = json.loads(json_string)
#                     print(f"[INFO]: Converted JSON string to dictionary for recipe '{recipe_name}'")
#                     return sap_dict
                
#                 except json.JSONDecodeError as e:
#                     print(f"[ERROR]: Error decoding JSON for recipe '{recipe_name}': {str(e)}")
#                     email.send_email(filename=curr_file_path, message='[ERROR] In Process Json Recipe' + str(e))
#                     return None
#             else:
#                 print(f"[WARNING]: No JSON recipe found for recipe name: {recipe_name}, returning empty dict")
#                 return None
                
#         except Exception as e:
#             print(f"[ERROR]: Error while processing JSON recipe for recipe name '{recipe_name}': {str(e)}")
#             email.send_email(filename=curr_file_path, message='[ERROR] In Process Json Recipe' + str(e))
#             return None
#         finally:
#                 dbase.close()
                


#     def call_api(self, plc_dict, sap_dict):
#         print("Calling reverse posting api...")        

#         ret_json = self.construct_json(plc_dict, sap_dict)
#         print (f"Package sent to SAP: {ret_json}")
        
#         headers = {
#             "X-Requested-With": "*",  # Use * as requested
#             "Content-Type": "application/json"
#         }
#         is_processing_required = 0
#         response = requests.post(zplc_rev_posting_url, data=ret_json, headers=headers,auth=HTTPBasicAuth(username, password))
#         if response.status_code // 100 == 2:
#             print(f"API call successful with status code {response.status_code}")
#             try:
#                 response_data = response.json()  # Get the response as JSON
#                 print("Response JSON:", json.dumps(response_data, indent=4))
#             except ValueError:
                
#                 print("Response is not a valid JSON")
#                 print("Raw Response Text:", response.text)
#         else:
#             print(f"API call failed with status code {response.status_code}")
#             is_processing_required = 1
#             try:
#                 response_data = response.json()  # Attempt to get the error response as JSON
#                 print("Error Response JSON:", json.dumps(response_data, indent=4))
#             except ValueError:
#                 print("Error response is not a valid JSON")
#                 print("Raw Response Text:", response.text)
#                 email.send_email(filename=curr_file_path, message='[ERROR] In Call Api Method:- \n' + str(response.status_code) + str(response.text))
#                 return response.status_code, response.text
#         # Now we will have to call an api to keep the record in reverse_posting_sap
        
#         plant_name = sap_dict.get("plant_code", "N441")
#         date_time = plc_dict.get("ts", "")
#         processing_required = is_processing_required
#         batch_number =plc_dict.get("batch_no")
#         return_code = response.status_code
#         return_message = response.text
#         json_string = ret_json        
#         api_return_code =response.status_code
#         self.keep_record(plant_name,date_time,processing_required,batch_number,return_code,return_message,json_string,api_return_code)
#         print("Book Keeping is done")

    
#     def construct_json(self, plc_dict, sap_dict):
#         print("\n[INFO] Constructing JSON ...")
#         payload = []
#         # Extract datetime and split it into date and time
#         datetime_value = plc_dict.get("ts", "")
#         if datetime_value:
#             try:
#                 if isinstance(datetime_value, datetime):
#                     datetime_value = datetime_value.strftime("%Y-%m-%d %H:%M:%S")
#                 date_part, time_part = datetime_value.split(" ")
#             except ValueError:
#                 print(f"Invalid datetime format in plc_dict: {datetime_value}")
#                 date_part, time_part = "", ""
#         else:
#             date_part, time_part = "", ""
        
#         recipe_name = plc_dict.get("recipe_name", "")
#         # if recipe_name:
#         #     try:
#         #         # parts = recipe_name.split("~")
#         #         # year = parts[1][:4]   # First 4 characters after the tilde
#         #         # doc_number = parts[1][4:]
#         #         parts = recipe_name.split("~")[-1]
#         #         year = parts[:4]
#         #         doc_number = parts[4:]

#         #     except IndexError:
#         #         print(f"Invalid recipe_name format in plc_dict: {recipe_name}")
#         #         year, doc_number = "", ""
#         # else:
#         #     year, doc_number = "", ""

#         # [28-01-2026 13:11] sending hardcoded year & doc number for now:
#         year, doc_number = "", ""
#         tot_quantity = self.calculate_total_quantity(plc_dict)

#         # Create the main JSON record
#         json_record = {
#             "date": date_part,
#             "time": time_part,
#             "plcdoc": doc_number,
#             "gjahr": year,
#             "plantCode": sap_dict.get("plant_code","N441"),
#             "recipeNo": plc_dict.get("recipe_no"),
#             "recipeName": plc_dict.get("recipe_name"),
#             "batchNo": plc_dict.get("batch_no"),
#             "batchCount": plc_dict.get("batch_count"),
#             "docNo": doc_number,
#             "versionNo": sap_dict.get("prod_version",None),
#             "sapCodeHdr": sap_dict.get("sap_code_hdr",None),
#             "sapDescHdr": sap_dict.get("sap_desc_hdr",None),
#             "prodStartDt": date_part,
#             "prodEndDt": date_part,
#             "quantity": tot_quantity,
#             "sapUomHdr": sap_dict.get("sap_uom_hdr","KG"),
#             "headerflag1": sap_dict.get("headerflag1",None),
#             "headerflag2": sap_dict.get("headerflag2",None),
#             "headerflag3": sap_dict.get("headerflag3",None),
#             "headerflag4": sap_dict.get("headerflag4",None),
#             "headerflag5": sap_dict.get("headerflag5",None),
#             "items": []
#         }

#         # Add 24 bin items to the "items" list
#         for i in range(1, 25):
#             bin_name = sap_dict.get(f"bin{i}_code")
#             bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
#             bin_mat_no = sap_dict.get(f"bin{i}_mat")
#             bin_mat_name = sap_dict.get(f"bin{i}_matname",plc_dict.get(f"bin{i}_name"))
#             bin_mat_name2 = sap_dict.get(f"bin{i}_matname2")
#             bin_check1 = sap_dict.get(f"bin{i}_check1")
#             bin_check2 = sap_dict.get(f"bin{i}_check2")
#             bin_flag1 = sap_dict.get(f"bin{i}_flag1",None)
#             bin_flag2 = sap_dict.get(f"bin{i}_flag2",None)
#             bin_flag3 = sap_dict.get(f"bin{i}_flag3",None)
#             bin_flag4 = sap_dict.get(f"bin{i}_flag4",None)
#             bin_flag5 = sap_dict.get(f"bin{i}_flag5",None)
            
#             #if bin_name and bin_lockwt:
#             json_item = {
#                 "itemNo": i,
#                 "itemMatnr": bin_mat_no,  # Creating a unique material number
#                 "itemQuantity": bin_lockwt,
#                 "itemMeins": "KG",
#                 "matname": bin_mat_name,
#                 "matname2":bin_mat_name2,
#                 "bin": bin_name,
#                 "bin1Check1":bin_check1 ,
#                 "bin1Check2": bin_check2,
#                 "flag1": bin_flag1,
#                 "flag2": bin_flag2,
#                 "flag3": bin_flag3,
#                 "flag4": bin_flag4,
#                 "flag5": bin_flag5
#             }
#             json_record["items"].append(json_item)

#         # Add 3 oil bin items to the "items" list
#         # for j in range(1, 4):
#         #     oil_name = sap_dict.get(f"oil_{j}_bin_code")
#         #     oil_lockwt = plc_dict.get(f"oil{j}_lockwt")
#         #     oil_mat_no = sap_dict.get(f"oil_{j}_mat")
#         #     oil_mat_name = sap_dict.get(f"oil_{j}_matname",plc_dict.get(f"oil{j}_name"))
#         #     oil_mat_name2 = sap_dict.get(f"oil_{j}_matname2")
#         #     oil_check1 = sap_dict.get(f"oil_{j}_check1")
#         #     oil_check2 = sap_dict.get(f"oil_{j}_check2")
#         #     oil_flag1 = sap_dict.get(f"oil_{j}_flag1",None)
#         #     oil_flag2 = sap_dict.get(f"oil_{j}_flag2",None)
#         #     oil_flag3 = sap_dict.get(f"oil_{j}_flag3",None)
#         #     oil_flag4 = sap_dict.get(f"oil_{j}_flag4",None)
#         #     oil_flag5 = sap_dict.get(f"oil_{j}_flag5",None)
            
#             #if oil_name and oil_lockwt:
#             # json_item = {
#             #     "itemNo": 15+j,
#             #     "itemMatnr": oil_mat_no,  # Creating a unique material number
#             #     "itemQuantity": oil_lockwt,
#             #     "itemMeins": "KG",
#             #     "matname": oil_mat_name,
#             #     "matname2":oil_mat_name2,
#             #     "bin": oil_name,
#             #     "bin1Check1":oil_check1 ,
#             #     "bin1Check2": oil_check2,
#             #     "flag1": oil_flag1,
#             #     "flag2": oil_flag2,
#             #     "flag3": oil_flag3,
#             #     "flag4": oil_flag4,
#             #     "flag5": oil_flag5
#             # }
#             # json_record["items"].append(json_item)
        
#         # for k in range(1, 9):
#         #     man_cf = sap_dict.get(f"man{k}_cf")
#         #     man_ff = sap_dict.get(f"man{k}_ff")
#         #     man_tot = sap_dict.get(f"man{k}_tot")
#         #     man_seq = sap_dict.get(f"man{k}_seq")
#         #     man_mat = sap_dict.get(f"man{k}_mat")
#         #     man_matname = sap_dict.get(f"man{k}_matname")
#         #     man_matname2= sap_dict.get(f"man{k}_matname2")
#         #     man_group = sap_dict.get(f"man{k}_group",None)
#         #     man_check1 = sap_dict.get(f"man{k}_check1",None)
#         #     man_check2 = sap_dict.get(f"man{k}_check2",None)
#         #     man_code = sap_dict.get(f"man{k}_code",None)
            
#             #if oil_name and oil_lockwt:
#             # json_item = {
#             #     "itemNo": 18+k,
#             #     "itemMatnr": man_mat,  # Creating a unique material number
#             #     "itemQuantity": man_tot,
#             #     "itemMeins": "KG",
#             #     "matname": man_matname,
#             #     "matname2":man_matname2,
#             #     "bin": man_code,
#             #     "bin1Check1":man_check1 ,
#             #     "bin1Check2": man_check2  
#             # }
#             # json_record["items"].append(json_item)
            
#         payload.append(json_record)
#         formatted_payload = json.dumps(payload, separators=(',', ':'))
#         final_json = {
#             "data": formatted_payload
#         }
#         return json.dumps(final_json, indent=4)


#      #helper to calculate batch weight
#     def calculate_total_quantity(self,plc_dict):
#         print("\n[INFO] Calculating batch weight...")
#         total_quantity = 0
#         for key, value in plc_dict.items():
#             # Check if the key matches the pattern
#             if key.startswith("bin") and key.endswith("_lockwt"):
#                 try:
#                     total_quantity += float(value)  # Convert the value to float and add to total
#                 except (TypeError, ValueError):
#                     print(f"[ERROR] Invalid quantity for {key}: {value}")
#         return total_quantity


#     def keep_record(self,plant_name,date_time,processing_required,batch_number,return_code,return_message,json_string,api_return_code):
#         print("\n[INFO] Write to reverse posting table...")        
#         try:
#             dbase = Database()
#             dbase.connect()  
#             cursor = dbase.cursor
#             # Define the SQL query
#             sql = """
#             INSERT INTO public.sikar_reverse_posting_sap(
#                 plant_name, date_time, processing_required, batch_number, 
#                 return_code, return_message, json_string, api_return_code)
#                 VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
#             """
#             # Prepare data
#             data = (
#                 plant_name,
#                 date_time,
#                 processing_required,
#                 batch_number,
#                 return_code,
#                 return_message,
#                 json_string,
#                 api_return_code
#             )
#             # Execute the query
#             cursor.execute(sql, data)
#             dbase.connection.commit()
#             print("[INFO] Data inserted successfully into the table reverse_posting_sap...")
#         except Exception as e:
#             print(f"[ERROR] Error inserting data: {e}")
#             email.send_email(filename=curr_file_path, message='[ERROR] In Keep Record Method:- \n' + str(e))
#         finally:
#             # Close the cursor and connection
#             if cursor:
#                 cursor.close()
#             if  dbase.connection:
#                  dbase.connection.close()
#             print("   Database connection closed successfully.")

            
#     def execute_poultry_feed(self):
#         # print("Executing reverse posting...")
#         plant_name = "N441"
#         min_timestamp = self.get_min_timestamp(plant_name)
#         print(f"[TIME] Min Time Stamp:- {min_timestamp}")
        
#         if min_timestamp == "1970-01-01 00:00:00":
#             print(f"[ERROR] {plant_name} might be getting exception, no timestamp returned ")
#             email.send_email(filename=curr_file_path, message='[ERROR] In Get Min TimeStamp Method:- \n')
#             return 0

#         max_timestamp = self.get_max_timestamp(plant_name, tbl = 'sikar_bz_batchqtytable1')
#         print(f"[TIME] Max Time Stamp:- {max_timestamp}")
        
#         self.get_batch_data(min_timestamp, max_timestamp, tbl ='sikar_bz_batchqtytable1')
        
#         print("\nNothing to Do Rev Post is Completed ")
        
     
#     # first get the latest time entry for fish feed from the table 
#     def get_records_to_process(self):
#         ret = self.execute_poultry_feed()
#         return ret



# # orchestration function
# def main():
#     api = DynamicJsonAPI()
#     print("\n ***************************************************** Initiating SIKAR - N441 Reverse Posting... *****************************************************")
#     api.get_records_to_process()
   

# if __name__ == "__main__":
#     main()
