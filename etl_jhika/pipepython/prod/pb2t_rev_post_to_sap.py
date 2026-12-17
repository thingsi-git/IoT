'''
1. get the batch data from the tables of all plants where the reverse posting is not done 
2. If the reverse posting is not done, Pick the recipe Number from the batch_data and find the correspoding json
3. create a temporary structure for hollding all the data 
4. Map to the json formatted here
5. send it to sap

'''

import requests
from requests.auth import HTTPBasicAuth
import json
import psycopg2
from psycopg2 import sql, extras
from datetime import datetime , timedelta
import time
import calendar
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from mail import ErrorNotificationService
import os


email = ErrorNotificationService()
curr_file_path = os.path.abspath(__file__)


#zplc_rev_posting_url = "https://ibg-bi-subaccount-cf-dev-com-plt-bi-farms-manager.cfapps.ap11.hana.ondemand.com/Plc_Automation/PLCReversePostingSet"
zplc_rev_posting_url = "http://ibgsaps4prd.abisexport.com:8001/sap/opu/odata/SAP/ZPLC_SAP_AUTOMATION_SRV/PLCReversePostingSet"

username = "IBGEFFORT"
password = "iBgPLC@cs25"
DEFAULT_DATE = "2026-01-01 00:00:00"

sender_email = 'noreply.plc@ibgroup.co.in'
receiver_email1 = 'mneehar@gmail.com'
receiver_email2 = 'naresh.dewangan@ibgroup.co.in'
receiver_email3 = 'ankit.tiwary@thingsi.in'
receiver_email3 = 'abhishek.sahoo@thingsi.ai'
subject = 'Reverse Posting from Scada to SAP'
message_body = ""
password1 = 'bcl8vw$j'

TABLE_SCHEMA = {
    "jh_bz_batchqty_pb2t": [
        "ts", "batch_no", "batch_count", "recipe_name", "recipe_no", "bin1_lockwt", "bin2_lockwt", "bin3_lockwt",
        "bin4_lockwt", "bin5_lockwt", "bin6_lockwt", "bin7_lockwt", "bin8_lockwt", "bin9_lockwt", "bin10_lockwt",
        "bin11_lockwt", "bin12_lockwt", "bin13_lockwt", "bin14_lockwt", "bin15_lockwt", "bin16_lockwt", "bin17_lockwt",
        "bin18_lockwt", "bin19_lockwt", "bin1_name", "bin2_name", "bin3_name", "bin4_name", "bin5_name", "bin6_name",
        "bin7_name", "bin8_name", "bin9_name", "bin10_name", "bin11_name", "bin12_name", "bin13_name", "bin14_name", 
        "bin15_name", "bin16_name", "bin17_name", "bin18_name", "bin19_name"
    ]
}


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
                port=self.port
            )
            self.cursor = self.connection.cursor(cursor_factory=extras.DictCursor)
            print("[DB-INFO] Database connection established.")
        except psycopg2.Error as e:
            print(f"[DB-ERROR] Error connecting to database: {e}")


    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("[DB-INFO] Database connection closed.")


    def execute_query(self, query, params=None):
        """Execute a query (SELECT, INSERT, UPDATE, DELETE)"""
        try:
            self.cursor.execute(query, params)
            if query.strip().upper().startswith("SELECT"):
                return self.cursor.fetchall()  # Return results for SELECT
            else:
                self.connection.commit()  # Commit for INSERT, UPDATE, DELETE
                return self.cursor.rowcount  # Return affected rows count
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"[DB-ERROR] Error executing query: {e}")
            raise
        

    def execute_query2(self, query, params=None):
        """Execute a query and return results for SELECT or CTEs, else commit."""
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
            print(f"[DB-ERROR] Error executing query: {e}")
            raise
        

    def execute_stored_procedure(self, proc_name, params=None):
        """Execute a stored procedure with optional parameters"""
        if not self.cursor or not self.connection:
            print("[DB-ERROR] Database connection not established")
            return False
        try:
            # Construct the CALL statement with the appropriate number of parameters
            placeholders = ','.join(['%s'] * len(params)) if params else ''
            call_statement = f"CALL {proc_name}({placeholders})"
            
            # Execute the procedure using execute() instead of callproc()
            self.cursor.execute(call_statement, params)
            self.connection.commit()
            print(f"[DB-INFO] Successfully executed procedure {proc_name}")
            return True
                
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"[DB-ERROR] Error executing stored procedure '{proc_name}': {str(e)}")
            return False
            
        except Exception as e:
            self.connection.rollback()
            print(f"[DB-ERROR] Unexpected error in procedure '{proc_name}': {str(e)}")
            return False
       

    def execute_many(self, query, params_list):
        """Execute a batch of commands with different parameters"""
        try:
            extras.execute_batch(self.cursor, query, params_list)
            self.connection.commit()
            return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"[DB-ERROR] Error executing batch query: {e}")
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
            print("[DB-INFO] Recipe Database connection established.")
        except psycopg2.Error as e:
            print(f"  [DB-ERROR] Error connecting to Recipe Database: {e}")


    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("[DB-INFO] Recipe Database connection closed.")


    def execute_query(self, query, params=None):
        """Execute a query (SELECT, INSERT, UPDATE, DELETE)"""
        try:
            self.cursor.execute(query, params)
            if query.strip().upper().startswith("SELECT"):
                return self.cursor.fetchall()  # Return results for SELECT
            else:
                self.connection.commit()  # Commit for INSERT, UPDATE, DELETE
                return self.cursor.rowcount  # Return affected rows count
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"  [DB-ERROR] Error executing query: {e}")
            raise


class DynamicJsonAPI:
    def __init__(self):
        self.url = zplc_rev_posting_url
        headers = {
            "X-Requested-With": "*",  # Use * as requested
            "Content-Type": "application/json"
        }

    def get_last_posted_batch(self, plant_name, rev_post_tbl, line):
        
        try:
            print(f"[INFO] Getting the Last Batch for the Plant & Line:- '{plant_name}', '{line}'")
            
            dbase = Database()
            dbase.connect()   
            
            query = f"SELECT batch_number FROM {rev_post_tbl} WHERE plant_name ='{plant_name}' AND line = '{line}' ORDER BY batch_number DESC LIMIT 1;"
            result = dbase.execute_query(query)
            
            if result:
                last_batch = result[0][0]               
                print(f"  [INFO] Latest Posted BatchNo:- {last_batch}")
                return last_batch
            
            else:
                print("  [DEBUG] No records found in the reverse post table. Quiting...")
                exit(2)
                fallback_batch = fallback_batch(plant_name, tbl)
                return fallback_batch  
        
        except Exception as e:
            print("[CRITICAL] Exception while getting the last posted batch:", e)
            email.send_email(filename=curr_file_path, message='[ERROR] In Last Posted Batch Method:- \n' + str(e), table_name="jh_reverse_posting_sap")
            return "1970-01-01 00:00:00"

        finally:
            dbase.close()

    def fallback_batch(self, plant_name, tbl):
        try:
            dbase = Database()
            dbase.connect()
            print(f"[INFO] Getting the fallback batch for the plant :- {plant_name}")

            current= datetime.now()
            fallback_ts = current.strftime('%Y-%m-%d %H:%M:%S') - timedelta(hours = 24)

            query = f"""
                SELECT batch_no FROM {tbl}
                WHERE ts >= {fallback_ts}
                ORDER BY batch_no ASC LIMIT 1;
            """
            rows = dbase.execute_query2(query)
            if not rows or not rows[0] or not rows[0][0]:
                print("\n[FATAL] No records found in the batch table. Quiting......")
                exit(2)

            fallback_batch = rows[0][0]
            print("\n [DEBUG] Fallback batch:", fallback_batch)
            return fallback_batch

        except psycopg2.Error as e:
            print("[ERROR] Database error while fetching fallback batch:", e)
            email.send_email(filename=curr_file_path, message='[ERROR] In Get fallback Method:- \n' + str(e), table_name=tbl)
            return "1970-01-01 00:00:00"
        
        except Exception as e:
            print("[ERROR] Error fetching fallback batch:", e)
            email.send_email(filename=curr_file_path, message='[ERROR] In Get fallback Method:- \n' + str(e), table_name=tbl)
            return "1970-01-01 00:00:00"
        
        finally:
                dbase.close()

    def get_batch_data(self, last_posted_batch, tbl):
        
        try:
            print(f"\n  [INFO] Getting batch data after the batch: {last_posted_batch}")
            
            dbase = Database()
            dbase.connect()

            # --- Build columns and query dynamically from schema ---
            columns = TABLE_SCHEMA.get(tbl)
            if not columns:
                print(f"  [ERROR] No schema found for table '{tbl}'.")
                return

            select_cols = ', '.join(columns)
            
            query = f"""
                SELECT {select_cols}
                FROM {tbl}
                WHERE batch_no > '{last_posted_batch}'
                ORDER BY batch_no 
            """
            
            # query = f"""
            #     SELECT {select_cols}
            #     FROM {tbl}
            #     WHERE batch_no = 50489
            # """

            result = dbase.execute_query(query)
            print(f"  [INFO] Retrieved {len(result) if result else 0} batch records. Sending for processing...")
            
            # exit(0)
            
            if result:
                for row in result:
                    plc_dict = self.process_batch_row(tbl, row)
                    # print(f"  [INFO] PLC DICT:- {plc_dict}")

                    sap_dict = self.process_json_recipe(plc_dict)
                    # print(f"  [INFO] SAP Dict: {sap_dict}")
                    
                    # exit(0)

                    if not plc_dict or not sap_dict:
                        print("  [WARNING] Either plc_dict or sap_dict is empty. Skipping reverse posting...")
                    
                    if not sap_dict:
                        sap_dict = {}
                    
                    sap_dict = self.propagate_virtual_bin_details(sap_dict)
                    
                    self.call_api(plc_dict, sap_dict)
            else:
                print("  [WARNING] No batch data found for the given date and time...")

        except Exception as e:
            print(f"  [ERROR] Error occurred while getting batch data: {str(e)}")
            email.send_email(filename=curr_file_path, message='[ERROR] In Get Batch Data Method:- \n' + str(e), table_name=tbl)

        finally:
            dbase.close()

    def process_batch_row(self, tbl, row):
        print("\n  [INFO] Processing batch data...")
        columns = TABLE_SCHEMA.get(tbl)
        
        # Creating a dictionary by mapping column names to their corresponding values
        plc_dict = {columns[i]: row[i] for i in range(len(columns))}
        # print(" [DEBUG] Processed Row Data:")
        # for key, value in plc_dict.items():
        #     print(f"   {key}: {value}")

        return plc_dict

    def process_json_recipe(self, plc_dict):
        print("\n  [INFO]: Processing recipe data...")
        
        try:
            itachi_dbase = ItachiDB()
            itachi_dbase.connect()
            
            # Extract the recipe_name from the input dictionary
            recipe_name = plc_dict.get("recipe_name")
            
            if not recipe_name:
                print("  [WARNING] No recipe name found in the input dictionary...")
                return None
            
            # line = BATCH_LINE.get(tbl)
            recipe_name = recipe_name + "%"
            
            # Construct the query dynamically
            query = f"SELECT recipe FROM from_sap_string_recipe WHERE recipe_name LIKE '{recipe_name}';"
            print(f"  [INFO] Executing query: {query}")
            result = itachi_dbase.execute_query(query)
            
            if result:
                json_string = result[0][0]
                # print(f"  [INFO]: Retrieved JSON string for recipe '{recipe_name}': {json_string}")
                
                # Convert JSON string to dictionary
                try:
                    sap_dict = json.loads(json_string)
                    # print(f"  [INFO]: Converted JSON string to dictionary for recipe '{recipe_name}'")
                    return sap_dict
                
                except json.JSONDecodeError as e:
                    print(f"  [ERROR]: Error decoding JSON for recipe '{recipe_name}': {str(e)}")
                    email.send_email(filename=curr_file_path, message='[ERROR] In Process Json Recipe Method:- \n' + str(e))
                    return None
            else:
                print(f"  [WARNING]: No JSON recipe found for recipe name: {recipe_name}, returning empty dict")
                return None
                
        except Exception as e:
            print(f"  [ERROR]: Error while processing JSON recipe for recipe name '{recipe_name}': {str(e)}")
            email.send_email(filename=curr_file_path, message='[ERROR] In Process Json Recipe Method:- \n' + str(e))
            return None
        
        finally:
            itachi_dbase.close()
               
    def propagate_virtual_bin_details(self, data: dict) -> dict:
        if not isinstance(data, dict):
            print("  [INFO] Error: 'data' is not a dictionary or is None. Skipping propagation.")
            return data

        print("  [INFO] Inside the propagating the virtual bin")
        fields = ["mat", "matname", "matname2", "group", "check1", "check2"]

        # P1 Group Bin Propagation [B01, B02, B03, B04]
        for i in range(1, 5):
            virtual_key = f"p1_b0{i}_virtual"
            print(f"  [INFO] Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"p1_b0{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        
                        data[f"{virtual_bin}_code"] = code
                    
                    except ValueError:
                        print(f"  [WARNING] Invalid entry '{entry}' in {virtual_key}. Skipping.")
        
        # P2 Group Bin Propagation [B05, B06]
        for i in range(5, 7):
            virtual_key = f"p2_b0{i}_virtual"
            print(f"  [INFO] Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"p2_b0{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        
                        data[f"{virtual_bin}_code"] = code
                    
                    except ValueError:
                        print(f"  [WARNING] Invalid entry '{entry}' in {virtual_key}. Skipping.")
        
        # P2 Group Bin Propagation [B10, B11, B14, B15]
        for i in range(10, 16):
            
            if i in [12, 13]:  # Skip B12 and B13 as they are not part of the P2 group
                continue  # Skip these numbers as they are not part of the P2 group
            
            virtual_key = f"p2_b{i}_virtual"
            print(f"  [INFO] Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"p2_b{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        
                        data[f"{virtual_bin}_code"] = code
                    
                    except ValueError:
                        print(f"  [WARNING] Invalid entry '{entry}' in {virtual_key}. Skipping.")
        
        # P3 Group Bin Propagation [B07, B08, B09]
        for i in range(7, 10):
            virtual_key = f"p3_b0{i}_virtual"
            print(f"  [INFO] Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"p3_b0{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        
                        data[f"{virtual_bin}_code"] = code
                    
                    except ValueError:
                        print(f"  [WARNING] Invalid entry '{entry}' in {virtual_key}. Skipping.")
                
        # P3 Group Bin Propagation [B12, B13, B16, B17]
        for i in range(12, 18):
            
            if i in [14, 15]:  # Skip B14 and B15 as they are not part of the P3 group
                continue  # Skip these numbers as they are not part of the P3 group
            
            virtual_key = f"p3_b{i}_virtual"
            print(f"  [INFO] Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"p3_b{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        
                        data[f"{virtual_bin}_code"] = code
                    
                    except ValueError:
                        print(f"  [WARNING] Invalid entry '{entry}' in {virtual_key}. Skipping.")
  
        # P4 Group Bin Propagation [A101-1, A101-4]
        for i in range(1, 5):
            
            if i in [2, 3]:  # Skip A101-2 and A101-3 as they are not part of the P4 group
                continue  # Skip these numbers as they are not part of the P4 group
            
            virtual_key = f"p4_a101_{i}_virtual"
            print(f"  [INFO] Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"p4_a101_{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        
                        data[f"{virtual_bin}_code"] = code
                    
                    except ValueError:
                        print(f"  [WARNING] Invalid entry '{entry}' in {virtual_key}. Skipping.")
        
        print("  [INFO] Finished bin propagation")
        
        return data

    def call_api(self, plc_dict, sap_dict):
        
        print("  [INFO] Calling reverse posting api...")        

        ret_json = self.construct_json(plc_dict,sap_dict)
        print (f"Package sent to SAP: {ret_json}")
        
        # exit(0)
        
        headers = {
            "X-Requested-With": "*",  # Use * as requested
            "Content-Type": "application/json"
        }
        is_processing_required = 0
        response = requests.post(zplc_rev_posting_url, data=ret_json, headers=headers,auth=HTTPBasicAuth(username, password))
        
        if response.status_code // 100 == 2:
            print(f"  [INFO] API call successful with status code {response.status_code}")
            
            try:
                response_data = response.json()  # Get the response as JSON
                print("  [INFO] Response JSON:", json.dumps(response_data, indent=4))
            
            except ValueError:    
                print("  [ERROR] Response is not a valid JSON")
                print("  [ERROR] Raw Response Text:", response.text)
        
        else:
            print(f"  [ERROR] API call failed with status code {response.status_code}")
            is_processing_required = 1
            
            try:
                response_data = response.json()  # Attempt to get the error response as JSON
                print("  [INFO] Error Response JSON:", json.dumps(response_data, indent=4))
            
            except ValueError:
                print("  [ERROR] Error response is not a valid JSON")
                print("  [ERROR] Raw Response Text:", response.text)
                email.send_email(filename=curr_file_path, message='[ERROR] In Call Api Method:- \n' + str(response.status_code) + str(response.text))
                return response.status_code, response.text
        
        # Now we will have to call an api to keep the record in reverse_posting_sap
        plant_name = sap_dict.get("plant_code","N505")
        date_time = plc_dict.get("ts", "")
        processing_required = is_processing_required
        batch_number =plc_dict.get("batch_no")
        return_code = response.status_code
        return_message = response.text
        json_string = ret_json        
        api_return_code =response.status_code
        line = 'pb2t'
        self.keep_record(plant_name,date_time,processing_required,batch_number,return_code,return_message,json_string,api_return_code, line)
        print("  [INFO] Book Keeping is done")

    def construct_json(self, plc_dict, sap_dict):
        print("  \n[INFO] Constructing JSON ...")
        
        payload = []
        # Extract datetime and split it into date and time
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
        if len(recipe_name) >= 8 and "~" in recipe_name:
            try:
                recipe_number = recipe_name.split("~")[-1]

                year = recipe_number[:4]
                doc_number = recipe_number[4:]

                print(f"Year: {year}")
                print(f"Doc Number: {doc_number}")

            except Exception as e:
                print(f"Error: {e}")
        else:
            year, doc_number = "", ""
        
        # tot_quantity = self.calculate_total_quantity(plc_dict)
        total = 0

        # Create the main JSON record
        json_record = {
            "date": date_part,
            "time": time_part,
            "plcdoc": doc_number,
            "gjahr": year,
            "plantCode": sap_dict.get("plant_code","N505"),
            # "recipeNo": plc_dict.get("recipe_no"),
            "recipeNo": sap_dict.get("recipecode"),
            "recipeName": plc_dict.get("recipe_name"),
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

        # Add GROUP P1 BIN-1 & BIN-2 & BIN-3 & BIN-4 items to the "items" list [BIN1, BIN2, BIN3, BIN4]
        for i in range(1, 5):
            bin_name = sap_dict.get(f"p1_b0{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"p1_b0{i}_mat")
            bin_mat_name = sap_dict.get(f"p1_b0{i}_matname") or plc_dict.get(f"bin{i}_name")
            bin_mat_name2 = sap_dict.get(f"p1_b0{i}_matname2")
            
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"p1_b0{i}_tot")
            
            bin_check1 = sap_dict.get(f"p1_b0{i}_check1")
            bin_check2 = sap_dict.get(f"p1_b0{i}_check2")
            bin_flag1 = sap_dict.get(f"p1_b0{i}_flag1",None)
            bin_flag2 = sap_dict.get(f"p1_b0{i}_flag2",None)
            bin_flag3 = sap_dict.get(f"p1_b0{i}_flag3",None)
            bin_flag4 = sap_dict.get(f"p1_b0{i}_flag4",None)
            bin_flag5 = sap_dict.get(f"p1_b0{i}_flag5",None)
            
            #if bin_name and bin_lockwt:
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



        # Add GROUP P2 BIN-5 & BIN-6 items to the "items" list [BIN5, BIN6]
        for i in range(5, 7):
            bin_name = sap_dict.get(f"p2_b0{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"p2_b0{i}_mat")
            bin_mat_name = sap_dict.get(f"p2_b0{i}_matname") or plc_dict.get(f"bin{i}_name")
            bin_mat_name2 = sap_dict.get(f"p2_b0{i}_matname2")
            
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"p2_b0{i}_tot")
            
            bin_check1 = sap_dict.get(f"p2_b0{i}_check1")
            bin_check2 = sap_dict.get(f"p2_b0{i}_check2")
            bin_flag1 = sap_dict.get(f"p2_b0{i}_flag1",None)
            bin_flag2 = sap_dict.get(f"p2_b0{i}_flag2",None)
            bin_flag3 = sap_dict.get(f"p2_b0{i}_flag3",None)
            bin_flag4 = sap_dict.get(f"p2_b0{i}_flag4",None)
            bin_flag5 = sap_dict.get(f"p2_b0{i}_flag5",None)
            
            #if bin_name and bin_lockwt:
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



        # Add GROUP P2 BIN-10 & BIN-11 items to the "items" list [BIN10, BIN11]
        for i in range(10, 12):
            bin_name = sap_dict.get(f"p2_b{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i-3}_lockwt")
            bin_mat_no = sap_dict.get(f"p2_b{i}_mat")
            bin_mat_name = sap_dict.get(f"p2_b{i}_matname") or plc_dict.get(f"bin{i-3}_name")
            bin_mat_name2 = sap_dict.get(f"p2_b{i}_matname2")
            
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"p2_b{i}_tot")
            
            bin_check1 = sap_dict.get(f"p2_b{i}_check1")
            bin_check2 = sap_dict.get(f"p2_b{i}_check2")
            bin_flag1 = sap_dict.get(f"p2_b{i}_flag1",None)
            bin_flag2 = sap_dict.get(f"p2_b{i}_flag2",None)
            bin_flag3 = sap_dict.get(f"p2_b{i}_flag3",None)
            bin_flag4 = sap_dict.get(f"p2_b{i}_flag4",None)
            bin_flag5 = sap_dict.get(f"p2_b{i}_flag5",None)
            
            #if bin_name and bin_lockwt:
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


        # Add GROUP P2 BIN-14 & BIN-15 items to the "items" list [BIN14, BIN15]
        for i in range(14, 16):
            bin_name = sap_dict.get(f"p2_b{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i-5}_lockwt")
            bin_mat_no = sap_dict.get(f"p2_b{i}_mat")
            bin_mat_name = sap_dict.get(f"p2_b{i}_matname") or plc_dict.get(f"bin{i-5}_name")
            bin_mat_name2 = sap_dict.get(f"p2_b{i}_matname2")
            
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"p2_b{i}_tot")
            
            bin_check1 = sap_dict.get(f"p2_b{i}_check1")
            bin_check2 = sap_dict.get(f"p2_b{i}_check2")
            bin_flag1 = sap_dict.get(f"p2_b{i}_flag1",None)
            bin_flag2 = sap_dict.get(f"p2_b{i}_flag2",None)
            bin_flag3 = sap_dict.get(f"p2_b{i}_flag3",None)
            bin_flag4 = sap_dict.get(f"p2_b{i}_flag4",None)
            bin_flag5 = sap_dict.get(f"p2_b{i}_flag5",None)
            
            #if bin_name and bin_lockwt:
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



        # Add GROUP P3 BIN-7 & BIN-8 & BIN-9 items to the "items" list [BIN7, BIN8, BIN9]
        for i in range(7, 10):
            bin_name = sap_dict.get(f"p3_b0{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i+4}_lockwt")
            bin_mat_no = sap_dict.get(f"p3_b0{i}_mat")
            bin_mat_name = sap_dict.get(f"p3_b0{i}_matname") or plc_dict.get(f"bin{i+4}_name")
            bin_mat_name2 = sap_dict.get(f"p3_b0{i}_matname2")
            
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"p3_b0{i}_tot")
            
            bin_check1 = sap_dict.get(f"p3_b0{i}_check1")
            bin_check2 = sap_dict.get(f"p3_b0{i}_check2")
            bin_flag1 = sap_dict.get(f"p3_b0{i}_flag1",None)
            bin_flag2 = sap_dict.get(f"p3_b0{i}_flag2",None)
            bin_flag3 = sap_dict.get(f"p3_b0{i}_flag3",None)
            bin_flag4 = sap_dict.get(f"p3_b0{i}_flag4",None)
            bin_flag5 = sap_dict.get(f"p3_b0{i}_flag5",None)
            
            #if bin_name and bin_lockwt:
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


        # Add GROUP P3 BIN-12 & BIN-13  items to the "items" list [BIN12, BIN13]
        for i in range(12, 14):
            bin_name = sap_dict.get(f"p3_b{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i+2}_lockwt")
            bin_mat_no = sap_dict.get(f"p3_b{i}_mat")
            bin_mat_name = sap_dict.get(f"p3_b{i}_matname") or plc_dict.get(f"bin{i+2}_name")
            bin_mat_name2 = sap_dict.get(f"p3_b{i}_matname2")
            
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"p3_b{i}_tot")
            
            bin_check1 = sap_dict.get(f"p3_b{i}_check1")
            bin_check2 = sap_dict.get(f"p3_b{i}_check2")
            bin_flag1 = sap_dict.get(f"p3_b{i}_flag1",None)
            bin_flag2 = sap_dict.get(f"p3_b{i}_flag2",None)
            bin_flag3 = sap_dict.get(f"p3_b{i}_flag3",None)
            bin_flag4 = sap_dict.get(f"p3_b{i}_flag4",None)
            bin_flag5 = sap_dict.get(f"p3_b{i}_flag5",None)
            
            #if bin_name and bin_lockwt:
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


        # Add GROUP P3 BIN-16 & BIN-17  items to the "items" list [BIN16, BIN17]
        for i in range(16, 18):
            bin_name = sap_dict.get(f"p3_b{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"p3_b{i}_mat")
            bin_mat_name = sap_dict.get(f"p3_b{i}_matname") or plc_dict.get(f"bin{i}_name")
            bin_mat_name2 = sap_dict.get(f"p3_b{i}_matname2")
            
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"p3_b{i}_tot")
            
            bin_check1 = sap_dict.get(f"p3_b{i}_check1")
            bin_check2 = sap_dict.get(f"p3_b{i}_check2")
            bin_flag1 = sap_dict.get(f"p3_b{i}_flag1",None)
            bin_flag2 = sap_dict.get(f"p3_b{i}_flag2",None)
            bin_flag3 = sap_dict.get(f"p3_b{i}_flag3",None)
            bin_flag4 = sap_dict.get(f"p3_b{i}_flag4",None)
            bin_flag5 = sap_dict.get(f"p3_b{i}_flag5",None)
            
            #if bin_name and bin_lockwt:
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


        # Add GROUP P4 -   [BIN18]
        bin_name = sap_dict.get(f"p4_a101_1_code")
        bin_lockwt = plc_dict.get(f"bin18_lockwt")
        bin_mat_no = sap_dict.get(f"p4_a101_1_mat")
        bin_mat_name = sap_dict.get(f"p4_a101_1_matname") or plc_dict.get(f"bin18_name")
        bin_mat_name2 = sap_dict.get(f"p4_a101_1_matname2")
        
        if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"p4_a101_1_tot")
        
        bin_check1 = sap_dict.get(f"p4_a101_1_check1")
        bin_check2 = sap_dict.get(f"p4_a101_1_check2")
        bin_flag1 = sap_dict.get(f"p4_a101_1_flag1",None)
        bin_flag2 = sap_dict.get(f"p4_a101_1_flag2",None)
        bin_flag3 = sap_dict.get(f"p4_a101_1_flag3",None)
        bin_flag4 = sap_dict.get(f"p4_a101_1_flag4",None)
        bin_flag5 = sap_dict.get(f"p4_a101_1_flag5",None)
        
        #if bin_name and bin_lockwt:
        if bin_mat_name and bin_lockwt:
            json_item = {
                "itemNo": 18,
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


        # Add GROUP P4 -   [BIN19]
        bin_name = sap_dict.get(f"p4_a101_4_code")
        bin_lockwt = plc_dict.get(f"bin19_lockwt")
        bin_mat_no = sap_dict.get(f"p4_a101_4_mat")
        bin_mat_name = sap_dict.get(f"p4_a101_4_matname") or plc_dict.get(f"bin19_name")
        bin_mat_name2 = sap_dict.get(f"p4_a101_4_matname2")
        
        if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"p4_a101_4_tot")
        
        bin_check1 = sap_dict.get(f"p4_a101_4_check1")
        bin_check2 = sap_dict.get(f"p4_a101_4_check2")
        bin_flag1 = sap_dict.get(f"p4_a101_4_flag1",None)
        bin_flag2 = sap_dict.get(f"p4_a101_4_flag2",None)
        bin_flag3 = sap_dict.get(f"p4_a101_4_flag3",None)
        bin_flag4 = sap_dict.get(f"p4_a101_4_flag4",None)
        bin_flag5 = sap_dict.get(f"p4_a101_4_flag5",None)
        
        #if bin_name and bin_lockwt:
        if bin_mat_name and bin_lockwt:
            json_item = {
                "itemNo": 19,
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

        
        for item in json_record.get("items", []):
            # print("inside items")
            # if item.get("bin") != 'WD10' and item.get("bin1Check1") !='MANUAL':
            total += item.get("itemQuantity") or 0
        
        json_record["quantity"] = round(total,3)
        
        payload.append(json_record)
        formatted_payload = json.dumps(payload, separators=(',', ':'))
        final_json = {
            "data": formatted_payload
        }
        return json.dumps(final_json, indent=4)

    # helper to calculate batch weight
    def calculate_total_quantity(self,plc_dict):
        print("\n[INFO] Calculating batch weight...")
        total_quantity = 0
        for key, value in plc_dict.items():
            # Check if the key matches the pattern
            if key.startswith("bin") and key.endswith("_lockwt"):
                try:
                    total_quantity += float(value)  # Convert the value to float and add to total
                except (TypeError, ValueError):
                    print(f"[ERROR] Invalid quantity for {key}: {value}")
        return total_quantity

    def keep_record(self,plant_name,date_time,processing_required,batch_number,return_code,return_message,json_string,api_return_code, line):
        
        print("\n[INFO] Write to reverse posting table...")        
        
        try:
            dbase = Database()
            dbase.connect()  
            cursor = dbase.cursor
            # Define the SQL query
            sql = """
            INSERT INTO public.jh_reverse_posting_sap(
                plant_name, date_time, processing_required, batch_number, 
                return_code, return_message, json_string, api_return_code, line)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
            """
            # Prepare data
            data = (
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
            # Execute the query
            cursor.execute(sql, data)
            dbase.connection.commit()
            print("[INFO] Data inserted successfully into the table reverse_posting_sap...")
        
        except Exception as e:
            print(f"[ERROR] Error inserting data: {e}")
            email.send_email(filename=curr_file_path, message='[ERROR] In Keep Record Method:- \n' + str(e), table_name="jh_reverse_posting_sap")
        
        finally:
            # Close the cursor and connection
            if cursor:
                cursor.close()
            
            if  dbase.connection:
                dbase.connection.close()
            print("   Database connection closed successfully.")
        
    def execute_fish_feed(self):

        plant_name = "N505"
        rev_post_tbl = 'jh_reverse_posting_sap'
        line = "pb2t"
        batch_tbl = 'jh_bz_batchqty_pb2t'
        
        lst_pstd_batch = self.get_last_posted_batch(plant_name, rev_post_tbl, line)
        
        if lst_pstd_batch == "1970-01-01 00:00:00":
            print(f"  [ERROR] {plant_name} might be getting exception, no batchno returned ")
            return 0
        
        self.get_batch_data(lst_pstd_batch, batch_tbl)
        print("\n  [INFO] Nothing to Do Rev Post is Completed.\n")
     
    # first get the latest time entry for fish feed from the table 
    def get_records_to_process(self):
        ret = self.execute_fish_feed()
        return ret

# orchestration function
def main():
    api = DynamicJsonAPI()
    print(
        "\n***********************************************"
        "Initiating Jhika Fish Feed-N505 reverse posting..."
        "**************************************************")
    api.get_records_to_process()


if __name__ == "__main__":
    main()
