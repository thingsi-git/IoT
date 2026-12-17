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
subject = 'Reverse Posting from Scada to SAP'
message_body = ""
password1 = 'bcl8vw$j'

TABLE_SCHEMA = {
    "rjp_bz_batchqtytable1": [
        "ts", "batch_no", "batch_count", "recipe_name", "recipe_no", "bin1_lockwt", "bin2_lockwt", "bin3_lockwt",
        "bin4_lockwt", "bin5_lockwt", "bin6_lockwt", "bin7_lockwt", "bin8_lockwt", "bin9_lockwt", "bin10_lockwt",
        "bin11_lockwt", "bin12_lockwt", "bin13_lockwt", "bin14_lockwt", "bin15_lockwt", "bin16_lockwt", "bin17_lockwt",
        "bin1_name", "bin2_name", "bin3_name", "bin4_name", "bin5_name", "bin6_name", "bin7_name", "bin8_name", "bin9_name", 
        "bin10_name", "bin11_name", "bin12_name", "bin13_name", "bin14_name", "bin15_name", "bin16_name", "bin17_name"
    ]
}


class RjpDB:
    def __init__(self):
        self.host = "127.0.0.1"
        self.database = "ibg_rajpura"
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


    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("Database connection closed...")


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
            print(f"Error executing query: {e}")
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
            print(f"Error executing query: {e}")
            raise
        

    def execute_stored_procedure(self, proc_name, params=None):
        """Execute a stored procedure with optional parameters"""
        if not self.cursor or not self.connection:
            print("Database connection not established")
            return False
        try:
            # Construct the CALL statement with the appropriate number of parameters
            placeholders = ','.join(['%s'] * len(params)) if params else ''
            call_statement = f"CALL {proc_name}({placeholders})"
            
            # Execute the procedure using execute() instead of callproc()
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
            print("\nDatabase connection established...")
        except psycopg2.Error as e:
            print(f"Error connecting to Recipe Database: {e}")


    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("Database connection closed...")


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
            print(f"Error executing query: {e}")
            raise


class DynamicJsonAPI:
    def __init__(self):
        self.url = zplc_rev_posting_url
        headers = {
            "X-Requested-With": "*",  # Use * as requested
            "Content-Type": "application/json"
        }


    def get_last_posted_batch(self,plant_name,tbl):
        # datetime of the lastest entry in reverse posting table is the minimum timestamp
        try:
            dbase = RjpDB()
            dbase.connect()
            print(f"[INFO] Getting the last posted batch for the Plant:- {plant_name}")          
            query = f"SELECT batch_number FROM {tbl} WHERE plant_name = %s ORDER BY batch_number DESC LIMIT 1;"
            result = dbase.execute_query(query, (plant_name,))
            if result:
                last_batch = result[0][0]                
                # latest_entrydatetime = latest_entrydatetime.strftime('%Y-%m-%d %H:%M:%S')  # Format as 'YYYYMMDDHHMMSS'                
                print("[DEBUG] Last Posted Batch:", last_batch)
                 
                return last_batch
            else:
                print("[DEBUG] No records found in the table. Quiting......")
                exit(2)
                fb_batch = self.fallback_batch(plant_name, tbl)
                return fb_batch
          
        except psycopg2.Error as e:
            print(f"[DB Error] General DB error: {e}")
            email.send_email(filename=curr_file_path, message='[ERROR] In Get Last Posted Batch Method:- \n' + str(e), table_name=tbl)
            return "1970-01-01 00:00:00"
        
        except Exception as e:
            print("[CRITICAL] Exception while getting the last posted batch:", e)
            email.send_email(filename=curr_file_path, message='[ERROR] In Get Last Posted Batch Method:- \n' + str(e), table_name=tbl)
            return "1970-01-01 00:00:00"

        finally:
            dbase.close()
            # print("Database connection closed in min datetime function...")


    def fallback_batch(self, plant_name, tbl):
        try:
            dbase = RjpDB()
            dbase.connect()
            print(f"[INFO] Getting the fallback batch for the plant:- {plant_name}")
            
            current = datetime.now()
            fallback_ts = current.strftime('%Y-%m-%d %H:%M:%S') - timedelta(hours = 24)

            query = f"""
                SELECT batch_no FROM {tbl}
                WHERE ts >= {fallback_ts} 
                ORDER BY batch_no ASC LIMIT 1;
            """
            rows = dbase.execute_query2(query)
            if not rows or not rows[0] or not rows[0][0]:
                print("[FATAL] No records found in the batch table. Quiting......")
                exit(2)

            fallback_batch = rows[0][0]

            print("[DEBUG] Fallback Batch:", fallback_batch)
            return fallback_batch

        except psycopg2.Error as e:
            print("[ERROR] Database error while fetching fallback batch:", e)
            email.send_email(filename=curr_file_path, message='[ERROR] In Get Fallback Batch Method:- \n' + str(e), table_name=tbl)
            return "1970-01-01 00:00:00"
        
        except Exception as e:
            print("[ERROR] Error fetching fallback batch:", e)
            email.send_email(filename=curr_file_path, message='[ERROR] In Get Fallback Batch Method:- \n' + str(e), table_name=tbl)
            return "1970-01-01 00:00:00"
        
        finally:
            dbase.close()


    def get_latest_batch(self, plant_name, tbl):
        try:
            dbase = RjpDB()
            dbase.connect()
            print(f"[INFO] Getting the latest batch received for the plant:- {plant_name}")
            query = f"""
                SELECT batch_no FROM {tbl}
                WHERE ts IS NOT NULL
                ORDER BY batch_no DESC LIMIT 1;
            """
            rows = dbase.execute_query2(query)
            if not rows or not rows[0] or not rows[0][0]:
                print("[FATAL] No records found in the batch table. Quiting......")
                # to be posted manually
                exit(2)

            latest_batch = rows[0][0]
            # if isinstance(dt, datetime):
            #     formatted = dt.strftime('%Y-%m-%d %H:%M:%S')
            # else:
            #     formatted = str(dt)

            print("[DEBUG] Latest Batch:", latest_batch)
            # exit(0)
            return latest_batch

        except psycopg2.Error as e:
            print("[ERROR] Database error while fetching latest batch:", e)
            email.send_email(filename=curr_file_path, message='[ERROR] In Get Latest Batch Method:- \n' + str(e), table_name=tbl)
            return "1970-01-01 00:00:00"
        
        except Exception as e:
            print("[ERROR] Error fetching latest batch:", e)
            email.send_email(filename=curr_file_path, message='[ERROR] In Get Latest Batch Method:- \n' + str(e), table_name=tbl)
            return "1970-01-01 00:00:00"
        
        finally:
            dbase.close()


    def get_batch_data(self, last_posted_batch, tbl):
        try:
            dbase = RjpDB()
            dbase.connect()

            print(f"\n[INFO] Getting data after batch: {last_posted_batch}")
            # --- Build columns and query dynamically from schema ---
            # exit(0)
            columns = TABLE_SCHEMA.get(tbl)
            # print(f"\n[COL] {columns}")


            if not columns:
                print(f"[ERROR] No schema found for table '{tbl}'.")
                return

            select_cols = ', '.join(columns)
            # print(f"\n[SELECTED COL] {select_cols}\n")
            
            # Get all the batches where s_flag = 0

            query = f"""
             SELECT {select_cols}
             FROM {tbl}
             WHERE batch_no > %s;
             """

            # query = f"""
            # SELECT {select_cols}
            # FROM {tbl}
            # WHERE batch_no IN (484200,484424,484396); 
            # """
            # >= '478282' AND batch_no <= '478320'   484425,484397
            # --AND batch_no <= '475123' '477898','477899';
            
            # print(f"{query}")

            # exit(0)

            result = dbase.execute_query(query, (last_posted_batch,))
            print(f"[INFO] Retrieved {len(result) if result else 0} batch records. Sending for processing...")
            dbase.close()
            
            # exit(0)

            if result:
                for row in result:
                    
                    plc_dict = self.process_batch_row(tbl, row)
                    # print(f"[DICT INFO] PLC Dict: {plc_dict}")
                    
                    sap_dict = self.process_json_recipe(plc_dict)
                    # print(f"[DICT INFO] SAP Dict: {sap_dict}")
                    
                    if not plc_dict or not sap_dict:
                        print("[WARNING] Either plc_dict or sap_dict is empty. Skipping reverse posting...")
                    if not sap_dict:
                        sap_dict = {}

                    sap_dict = self.propagate_virtual_bin_details(sap_dict)
        
                    self.call_api(plc_dict, sap_dict)
            else:
                print("[WARNING] No batch data found for the given date and time...")

        except Exception as e:
            print(f"[ERROR] Error occurred while getting batch data: {str(e)}")
            email.send_email(filename=curr_file_path, message='[ERROR] In Get Batch Data Method:- \n' + str(e), table_name=tbl)


    def process_batch_row(self, tbl, row):
        print("\n[INFO] Processing plc data...")
        columns = TABLE_SCHEMA.get(tbl)

        # Creating a dictionary by mapping column names to their corresponding values
        plc_dict = {columns[i]: row[i] for i in range(len(columns))}
        print("")

        # print(" [DEBUG] Processed Row Data:")
        # for key, value in plc_dict.items():
        #     print(f"   {key}: {value}")

        return plc_dict


    def process_json_recipe(self, plc_dict):
        print("\n[INFO]: Processing Recipe data...")
        try:
            # Extract the recipe_name from the input dictionary
            recipe_name = plc_dict.get("recipe_name")
            if not recipe_name:
                print("[WARNING] No recipe name found in the input dictionary...")
                return None
            # line = BATCH_LINE.get(tbl)
            recipe_name = recipe_name+"%"
            
            dbase = ItachiDB()
            dbase.connect()
            # Construct the query dynamically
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
        # print(f"DATA TYPE of ret_json {type(ret_json)}")
        # print(f"\nConstructed JSON for SAP: {ret_json}")
        #header_qty = self.sum_item_quantity(ret_json)
        # print(f"\nHeader Quantity: {header_qty}")
        # ret_json = self.update_header_qty(ret_json)
        # print (f"\nUpdated JSON for SAP: {ret_json}")
        # exit(1) 
        print (f"[INFO] Constructed JSON for SAP...")
        print("\n[INFO] Calling reverse posting api...") 
        
        headers = {
            "X-Requested-With": "*",  # Use * as requested
            "Content-Type": "application/json"
        }
        is_processing_required = 0
        
        response = requests.post(zplc_rev_posting_url, data=ret_json, headers=headers,auth=HTTPBasicAuth(username, password))
        if response.status_code // 100 == 2:
            print(f"API call successful with status code {response.status_code}")
            try:
                response_data = response.json()  # Get the response as JSON
                #call a function to set s_flag to 1
                # print("Response JSON:", json.dumps(response_data, indent=4))
            except ValueError:
                
                print("\n[API] Response is not a valid JSON")
                # print("Raw Response Text:", response.text)
        else:
            print(f"\n[ERROR] API call failed with status code {response.status_code}")
            is_processing_required = 1
            try:
                response_data = response.json()  # Attempt to get the error response as JSON
                print("\n[ERROR] Error Response JSON:", json.dumps(response_data, indent=4))
            except ValueError:
                print("\n[ERROR] Error response is not a valid JSON")
                print("\n[DEBUG] Raw Response Text:", response.text)
                email.send_email(filename=curr_file_path, message='[ERROR] In Call Api Method:- \n' + str(response.status_code) + str(response.text))
                return response.status_code, response.text
        # Now we will have to call an api to keep the record in reverse_posting_sap
        
        plant_name = sap_dict.get("plant_code", "N411")
        date_time = plc_dict.get("ts", "")
        processing_required = is_processing_required
        batch_number =plc_dict.get("batch_no")
        return_code = response.status_code
        return_message = response.text
        json_string = ret_json        
        api_return_code =response.status_code
        self.keep_record(plant_name,date_time,processing_required,batch_number,return_code,return_message,json_string,api_return_code)
        print(f"\n[INFO] ********************** Book Keeping is done for the batch: {batch_number} *****************************")

    
    def construct_json(self, plc_dict, sap_dict):
        print("\n[INFO] Constructing JSON ...")
        payload = []
        # Extract datetime and split it into date and time
        # print(f"\n[DEBUG] Original datetime value from plc_dict: {plc_dict}")
        # print(f"\n SAP Dict for JSON construction: {sap_dict}")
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
        # print(f"Length of recipe_name: {len(recipe_name)}")
        
        if len(recipe_name) >= 8 and "~" in recipe_name:
            try:
                parts = recipe_name.split("~")[-1]
                year = parts[:4]
                doc_number = parts[4:]

            except IndexError:
                print(f"Invalid recipe_name format in plc_dict: {recipe_name}")
                year, doc_number = "", ""
        else:
            year, doc_number = "", ""

        #tot_quantity = self.calculate_total_quantity(plc_dict, sap_dict)
        total = 0 

        # print(f" *********** [DEBUG] Total quantity calculated: {tot_quantity}")

        # Create the main JSON record
        json_record = {
            "date": date_part,
            "time": time_part,
            "plcdoc": doc_number,
            "gjahr": year,
            "plantCode": sap_dict.get("plant_code","N411"),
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

        # Add GROUP A1 bin items to the "items" list
        # If required value from sap_dict matname2 contains DIR~ ; eg: "a5_m01_matname2": "DIR~BLENDED OIL INHOUSE"
        for i in range(1, 6):
            bin_name = sap_dict.get(f"a1_d0{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"a1_d0{i}_mat")
            bin_mat_name = sap_dict.get(f"a1_d0{i}_matname") or plc_dict.get(f"bin{i}_name")
            bin_mat_name2 = sap_dict.get(f"a1_d0{i}_matname2")
            
            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a1_d0{i}_tot")
            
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
                    "itemMatnr": bin_mat_no,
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


        # Add GROUP A2 items to the "items" list
        for i in range(6, 10):
            bin_name = sap_dict.get(f"a2_d0{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"a2_d0{i}_mat")
            bin_mat_name = sap_dict.get(f"a2_d0{i}_matname") or plc_dict.get(f"bin{i}_name")
            bin_mat_name2 = sap_dict.get(f"a2_d0{i}_matname2")

            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a2_d0{i}_tot")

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
                    "itemMatnr": bin_mat_no,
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


        # Add GROUP A3 items to the "items" list
        for i in range(10, 12):
            bin_name = sap_dict.get(f"a3_d{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"a3_d{i}_mat")
            bin_mat_name = sap_dict.get(f"a3_d{i}_matname") or plc_dict.get(f"bin{i}_name")
            bin_mat_name2 = sap_dict.get(f"a3_d{i}_matname2")

            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a3_d{i}_tot")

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
                    "itemMatnr": bin_mat_no,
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


        # Add GROUP A4 items to the "items" list
        for i in range(12, 14):
            bin_name = sap_dict.get(f"a4_d{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"a4_d{i}_mat")
            bin_mat_name = sap_dict.get(f"a4_d{i}_matname") or plc_dict.get(f"bin{i}_name")
            bin_mat_name2 = sap_dict.get(f"a4_d{i}_matname2")

            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a4_d{i}_tot")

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
                    "itemMatnr": bin_mat_no,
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


        # Add GROUP A5 items to the "items" list
        for i in range(1, 5):
            bin_name = sap_dict.get(f"a5_m0{i}_code")
            # print(f"[DEBUG] Processing A5 bin {i}: bin_name={bin_name}")
            bin_lockwt = plc_dict.get(f"bin{i+13}_lockwt")
            # print(f"[DEBUG] Processing A5 bin {i}: bin_lockwt={bin_lockwt}")
            bin_mat_no = sap_dict.get(f"a5_m0{i}_mat")
            bin_mat_name = sap_dict.get(f"a5_m0{i}_matname") or plc_dict.get(f"bin{i+13}_name")
            # print(f"[DEBUG] Processing A5 bin {i}: bin_mat_name={bin_mat_name}")
            bin_mat_name2 = sap_dict.get(f"a5_m0{i}_matname2")
            # print(f"[DEBUG] Processing A5 bin {i}: bin_mat_name2={bin_mat_name2}")

            if bin_mat_name2 and "DIR~" in bin_mat_name2:
                bin_lockwt = sap_dict.get(f"a5_m0{i}_tot")

            bin_check1 = sap_dict.get(f"bin{i+13}_check1")
            bin_check2 = sap_dict.get(f"bin{i+13}_check2")
            bin_flag1 = sap_dict.get(f"bin{i+13}_flag1",None)
            bin_flag2 = sap_dict.get(f"bin{i+13}_flag2",None)
            bin_flag3 = sap_dict.get(f"bin{i+13}_flag3",None)
            bin_flag4 = sap_dict.get(f"bin{i+13}_flag4",None)
            bin_flag5 = sap_dict.get(f"bin{i+13}_flag5",None)
            
            if bin_mat_name2 and bin_lockwt:
                json_item = {
                    "itemNo": i+13,
                    "itemMatnr": bin_mat_no,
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
                # print(f"[DEBUG] Added A5 bin {i} to JSON items: {json_item}")

        for k in range(1, 10):
            man_tot = sap_dict.get(f"man{k}_tot")
            man_mat = sap_dict.get(f"man{k}_mat")
            man_matname = sap_dict.get(f"man{k}_matname")
            man_matname2= sap_dict.get(f"man{k}_matname2")
            man_check1 = sap_dict.get(f"man{k}_check1",None)
            man_check2 = sap_dict.get(f"man{k}_check2",None)
            man_code = sap_dict.get(f"man{k}_code",None)
            
            if man_code and man_tot:
                json_item = {
                    "itemNo": 18+k,
                    "itemMatnr": man_mat,
                    "itemQuantity": man_tot,
                    "itemMeins": "KG",
                    "matname": man_matname,
                    "matname2":man_matname2,
                    "bin": man_code,
                    "bin1Check1":man_check1 ,
                    "bin1Check2": man_check2  
                }
                json_record["items"].append(json_item)
            
        # payload.append(json_record)

        #print(json_record)


        # for key in json_record:
        #     print("inside json_record")
        for item in json_record.get("items", []):
            print("inside items")
            if item.get("bin") != 'WD10' and item.get("bin1Check1") !='MANUAL':
                total += item.get("itemQuantity") or 0
            
        json_record["quantity"] = round(total,3)

        payload.append(json_record)

        formatted_payload = json.dumps(payload, separators=(',', ':'))
        final_json = {
            "data": formatted_payload
        }
        return json.dumps(final_json, indent=4)


    def update_header_qty(self, payload):
        total = 0
        if isinstance(payload, str):
            payload = json.loads(payload)

        if isinstance(payload.get("data"), str):
            payload["data"] = json.loads(payload["data"])
        
        print("Geting sum of items quantity")
        for key in payload.get("data", []):
            for item in key.get("items", []):
                if item.get("bin") != 'WD10':
                    total += item.get("itemQuantity") or 0

        print("Updating header quantity")
        for record in payload["data"]:
            record["quantity"] = round(total,3)

        payload = json.loads(payload)

        formatted_payload = json.dumps(payload, separators=(',', ':'))
        final_json = {
            "data": formatted_payload
        }
        # return json.dumps(payload, indent=4)

        return final_json


    def propagate_virtual_bin_details(self, data: dict) -> dict:
        if not isinstance(data, dict):
            print("[Error]: 'data' is not a dictionary or is None. Skipping propagation.")
            return data

        # print("Inside the propagating the virtual bin")
        fields = ["mat", "matname", "matname2", "group", "check1", "check2"]

        # A1 Group Bin Propagation [D01, D02, D03, D04, D05]
        for i in range(1, 6):
            virtual_key = f"a1_d0{i}_virtual"
            print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"a1_d0{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")

        # A2 Group Bin Propagation [D06, D07, D08, D09]
        for i in range(6,10):
            virtual_key = f"a2_d0{i}_virtual"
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
                            src_key = f"a2_d0{i}_{field}"
                            dest_key = f"{virtual_bin}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_bin}_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # # A3 Group Bin Propagation [D10, D11]
        # for i in range(10, 12):
        #     virtual_key = f"a3_d{i}_virtual"
        #     print(f"Processing {virtual_key}: {data.get(virtual_key)}")
        #     entries = str(data.get(virtual_key, "")).split("~")
        #     for entry in entries:
        #         if "-" in entry:
        #             try:
        #                 virtual_bin, code = entry.strip().split("-")
        #                 virtual_bin = virtual_bin.strip()
        #                 code = code.strip()

        #                 for field in fields:
        #                     src_key = f"a3_d{i}_{field}"
        #                     dest_key = f"{virtual_bin}_{field}"
        #                     data[dest_key] = data.get(src_key, "")
        #                 data[f"{virtual_bin}_code"] = code
        #             except ValueError:
        #                 print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")


        # # A4 Group Bin Propagation [D12, D13]
        # for i in range(12, 14):
        #     virtual_key = f"a4_d{i}_virtual"
        #     print(f"Processing {virtual_key}: {data.get(virtual_key)}")
        #     entries = str(data.get(virtual_key, "")).split("~")
        #     for entry in entries:
        #         if "-" in entry:
        #             try:
        #                 virtual_bin, code = entry.strip().split("-")
        #                 virtual_bin = virtual_bin.strip()
        #                 code = code.strip()

        #                 for field in fields:
        #                     src_key = f"a4_d{i}_{field}"
        #                     dest_key = f"{virtual_bin}_{field}"
        #                     data[dest_key] = data.get(src_key, "")
        #                 data[f"{virtual_bin}_code"] = code
        #             except ValueError:
        #                 print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")

        return data


    # def update_header_qty(self, payload, qty):
    #     print("Updating header quantity")
    #     for record in payload["data"]:
    #         record["quantity"] = qty

    #     return payload



     #helper to calculate batch weight
    def calculate_total_quantity(self,plc_dict, sap_dict):
        # print("\n[INFO] Calculating batch weight...")
        print(f"\n[DEBUG] SAP Dict for total quantity calculation: {sap_dict}")
        print(f"\n[DEBUG] PLC Dict for total quantity calculation: {plc_dict}")
        total_quantity = 0
        for key, value in plc_dict.items():
            # Check if the key matches the pattern
            if key.startswith("bin") and key.endswith("_lockwt") and key != "bin10_lockwt":
                # print(f"[DEBUG] Processing {key} with value {value} for total quantity calculation")
                try:
                    total_quantity += float(value)  # Convert the value to float and add to total
                except (TypeError, ValueError):
                    continue
                    # print(f"[ERROR] Invalid quantity for {key}: {value}")
        return total_quantity


    def keep_record(self,plant_name,date_time,processing_required,batch_number,return_code,return_message,json_string,api_return_code):
        print("\n[INFO] Book Keeping...")        
        try:
            dbase = RjpDB()
            dbase.connect()  
            cursor = dbase.cursor
            # Define the SQL query
            sql = """
            INSERT INTO public.rjp_reverse_posting_sap(
                plant_name, date_time, processing_required, batch_number, 
                return_code, return_message, json_string, api_return_code)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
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
                api_return_code
            )
            # Execute the query
            cursor.execute(sql, data)
            dbase.connection.commit()
            print("[INFO] Data inserted successfully into the table reverse_posting_sap...")
        except Exception as e:
            print(f"[ERROR] Error inserting data: {e}")
            email.send_email(filename=curr_file_path, message='[ERROR] In Keep Record Method:- \n' + str(e))
        finally:
            # Close the cursor and connection
            dbase.close()
           

            
    def execute_poultry_feed(self):
        # print("Executing reverse posting...")
        plant_name = "N411"
        rev_post_tbl='rjp_reverse_posting_sap'
        batch_tbl='rjp_bz_batchqtytable1'
        lst_pstd_batch = self.get_last_posted_batch(plant_name, rev_post_tbl)
        # print(f"[TIME] Min Time Stamp:- {min_timestamp}")
        
        if lst_pstd_batch == "1970-01-01 00:00:00":
            print(f"[ERROR] {plant_name} might be getting exception, no batch returned ")
            return 0

        # ltst_batch = self.get_latest_batch(plant_name, batch_tbl)
        # print(f"[TIME] Max Time Stamp:- {max_timestamp}")
        # exit(0)
        self.get_batch_data(lst_pstd_batch, batch_tbl)
        
        print("\nNothing to Do Rev Post is Completed ")
        
     
    # first get the latest time entry for fish feed from the table 
    def get_records_to_process(self):
        ret = self.execute_poultry_feed()
        return ret



# orchestration function
def main():
    api = DynamicJsonAPI()
    print("\n ***************************************************** Initiating Rajpura - N411 Reverse Posting... *****************************************************")
    api.get_records_to_process()
   

if __name__ == "__main__":
    main()
