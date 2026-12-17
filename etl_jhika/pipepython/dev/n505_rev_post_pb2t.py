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
from n505_rev_post_static import TABLE_SCHEMA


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


class Database:
    DB_CONFIGS = {
        "primary": {
            "host": "127.0.0.1",
            "database": "ibg_jhika",
            "user": "postgres",
            "password": "Nmnv@12021976",
            "port": 5432,
        },
        "recipe_db": {
            "host": "127.0.0.1",
            "database": "ibg_itachi",
            "user": "postgres",
            "password": "Nmnv@12021976",
            "port": 5432,
        },
    }

    def __init__(self, config_name="primary"):
        if config_name not in self.DB_CONFIGS:
            raise ValueError(f"Unknown database config: {config_name}")

        self.config_name = config_name
        self.config = self.DB_CONFIGS[config_name].copy()
        self.connection = None
        self.cursor = None

    def connect(self):
        try:
            self.connection = psycopg2.connect(**self.config)
            self.cursor = self.connection.cursor(cursor_factory=extras.DictCursor)
            print(
                f"Database connection established for '{self.config_name}' "
                f"({self.config['database']} @ {self.config['host']}:{self.config['port']})."
            )
        except psycopg2.Error as e:
            print(f"Error connecting to database '{self.config_name}': {e}")
            raise

    def close(self):
        if self.cursor:
            self.cursor.close()
            self.cursor = None
        if self.connection:
            self.connection.close()
            self.connection = None
        print(f"Database connection closed for '{self.config_name}'.")

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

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
            print(f"Error executing query on '{self.config_name}': {e}")
            return None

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
            print(f"Error executing query on '{self.config_name}': {e}")
            return None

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
            print(f"Successfully executed procedure {proc_name} on '{self.config_name}'")
            return True
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"Error executing stored procedure '{proc_name}' on '{self.config_name}': {str(e)}")
            return False
        except Exception as e:
            self.connection.rollback()
            print(f"Unexpected error in procedure '{proc_name}' on '{self.config_name}': {str(e)}")
            return False

    def execute_many(self, query, params_list):
        """Execute a batch of commands with different parameters"""
        try:
            extras.execute_batch(self.cursor, query, params_list)
            self.connection.commit()
            return self.cursor.rowcount
        except psycopg2.Error as e:
            self.connection.rollback()
            print(f"Error executing batch query on '{self.config_name}': {e}")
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

class DynamicJsonAPI:
    def __init__(self):
        self.url = zplc_rev_posting_url
        headers = {
            "X-Requested-With": "*",  # Use * as requested
            "Content-Type": "application/json"
        }


    def get_min_timestamp(self,plant_name, line):
        # datetime of the lastest entry in reverse posting table is the minimum timestamp
        print("[INFO] Getting the min timestamp for the plant:",plant_name)
        try:
            dbase = Database("primary")
            dbase.connect()            
            query = f"select date_time from jh_reverse_posting_sap where plant_name ='{plant_name}' AND line = '{line}' order by date_time desc limit 1;"
            result = dbase.execute_query(query)
            if result:
                latest_entrydatetime = result[0][0]                
                latest_entrydatetime = latest_entrydatetime.strftime('%Y-%m-%d %H:%M:%S')  # Format as 'YYYYMMDDHHMMSS'                
                print(" [DEBUG] Min datetime:", latest_entrydatetime )
                
                return latest_entrydatetime
            else:
                print(" [DEBUG] No records found in the table. Returning the DEFAULT_DATE:" , DEFAULT_DATE)
                return DEFAULT_DATE            
            
        except psycopg2.Error as e:
            print(f"[DB Error] General DB error: {e}")
            return "1970-01-01 00:00:00"
        
        except Exception as e:
            print("[CRITICAL] Exception while getting the minimum timestamp:", e)
            return "1970-01-01 00:00:00"

        finally:
            dbase.close()
            # print("Database connection closed in min datetime function...")


    def get_max_timestamp(self, plant_name, tbl):
        print("\n [INFO] Getting the max timestamp for the plant:", plant_name)
        try:
            dbase = Database("primary")
            dbase.connect()
            query = f"""
                SELECT ts FROM {tbl}
                WHERE ts IS NOT NULL
                ORDER BY ts DESC LIMIT 1;
            """
            rows = dbase.execute_query2(query)
            if not rows or not rows[0] or not rows[0][0]:
                print("[FATAL] No records found in the batch table. Quiting......")
                exit(2)

            dt = rows[0][0]
            if isinstance(dt, datetime):
                formatted = dt.strftime('%Y-%m-%d %H:%M:%S')
            else:
                formatted = str(dt)

            print(" [DEBUG] Max timestamp:", formatted)
            return formatted

        except psycopg2.Error as e:
            print("[ERROR] Database error while fetching max datetime:", e)
            return "1970-01-01 00:00:00"
        
        except Exception as e:
            print("[ERROR] Error fetching max datetime:", e)
            return "1970-01-01 00:00:00"
        
        finally:
            dbase.close()


    def get_batch_data(self, min_timestamp, max_timestamp, tbl):
        print(f"\n[INFO] Getting batch data for the date-time range: {min_timestamp} to {max_timestamp}")
        try:
            dbase = Database("primary")
            dbase.connect()
            
            # --- Build columns and query dynamically from schema ---
            columns = TABLE_SCHEMA.get(tbl)
            if not columns:
                print(f"[ERROR] No schema found for table '{tbl}'.")
                return

            select_cols = ', '.join(columns)
            
            # query = f"""
            # SELECT {select_cols}
            # FROM {tbl}
            # WHERE ts > '{min_timestamp}' AND ts <= '{max_timestamp}';
            # """

            query = f"""
            SELECT {select_cols}
            FROM {tbl}
            WHERE batch_no = '42228';
            """

            result = dbase.execute_query(query)
            print(f"[INFO] Retrieved {len(result) if result else 0} batch records.")
            if result:
                for row in result:
                    plc_dict = self.process_batch_row(tbl, row)
                    sap_dict = self.process_json_recipe(plc_dict)
                    # print(f"\n [DEBUG] Pre-processed SAP Dictionary: {sap_dict}")
                    sap_dict = self.propagate_virtual_bin_details(sap_dict)
                    # print(f"\n [DEBUG] Processed SAP Dictionary: {sap_dict}")
                    if not plc_dict or not sap_dict:
                        print("[WARNING] Either plc_dict or sap_dict is empty. Skipping reverse posting...")
                    if not sap_dict:
                        sap_dict = {}
                    # print("Found some match")
                    # print(plc_dict)
                    # print(sap_dict)
                    # exit(1)
                    self.call_api(plc_dict, sap_dict)
            else:
                print("[WARNING] No batch data found for the given date and time...")

        except Exception as e:
            print(f"[ERROR] Error occurred while getting batch data: {str(e)}")
        finally:
            dbase.close()


    def process_batch_row(self, tbl, row):
        print("\n[INFO] Processing batch data...")
        columns = TABLE_SCHEMA.get(tbl)

        # Creating a dictionary by mapping column names to their corresponding values
        plc_dict = {columns[i]: row[i] for i in range(len(columns))}

        print(f"\n [DEBUG] Processed PLC Dictionary PLC DICT: {plc_dict}")

        # print(" [DEBUG] Processed Row Data:")
        # for key, value in plc_dict.items():
        #     print(f"   {key}: {value}")

        return plc_dict


    ## create a disctionary for the json recipe by fetching the json string from the recipe table and converting it to dict
    def process_json_recipe(self, plc_dict):
        print("\n[INFO]: Processing recipe data...")
        try:
            # Extract the recipe_name from the input dictionary
            # recipe_name = plc_dict.get("recipe_name")
            # if not recipe_name:
            #     print("[WARNING] No recipe name found in the input dictionary...")
            #     return None
            # line = BATCH_LINE.get(tbl)
            # recipe_name = recipe_name+"%"
            recipe_name = "FISH-28/3~FISH-28-~20265050000006"
            
            dbase = Database("recipe_db")
            dbase.connect()
            # Construct the query dynamically
            query = f"SELECT recipe FROM from_sap_string_recipe WHERE recipe_name like '%{recipe_name}%';" 
            # print(f" [DEBUG] Executing query: {query}")
            result = dbase.execute_query(query)
            if result:
                json_string = result[0][0]
                # print(f"[INFO]: Retrieved JSON string for recipe '{recipe_name}': {json_string}")
                # Convert JSON string to dictionary
                try:
                    sap_dict = json.loads(json_string)
                    print(f"[INFO]: Converted JSON string to dictionary SAP DICT: {sap_dict}")
                    return sap_dict
                
                except json.JSONDecodeError as e:
                    print(f"[ERROR]: Error decoding JSON for recipe '{recipe_name}': {str(e)}")
                    return None
            else:
                print(f"[WARNING]: No JSON recipe found for recipe name: {recipe_name}, returning empty dict")
                return None
                
        except Exception as e:
            print(f"[ERROR]: Error while processing JSON recipe for recipe name '{recipe_name}': {str(e)}")
            return None
        finally:
                dbase.close()
                

    def propagate_virtual_bin_details(self, data: dict) -> dict:
        # print("Before propagation:", data)
        if not isinstance(data, dict):
            print("Error: 'data' is not a dictionary or is None. Skipping propagation.")
            return data

        # print("Inside the propagating the virtual bin")
        fields = ["mat", "matname", "matname2", "group", "check1", "check2"]

        # Step 1: Process bins
        for i in range(1, 20):
            virtual_key = f"bin{i}_virtual"
            # print(virtual_key)
            entries = str(data.get(virtual_key, "")).split("~")
            # print(entries)
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_bin, code = entry.strip().split("-")
                        # print(virtual_bin, code)
                        virtual_bin = virtual_bin.strip()
                        code = code.strip()
                        # print(f"Virtual Bin: {virtual_bin}, Code: {code} for {virtual_key}")

                        for field in fields:
                            src_key = f"bin{i}_{field}"
                            # print(src_key)
                            dest_key = f"{virtual_bin}_{field}"
                            # print(dest_key)
                            data[dest_key] = data.get(src_key, "")
                            # print("value is ",data.get(src_key, ""))
                        data[f"{virtual_bin}_code"] = code
                        # print(f"Propagated {virtual_key} to {virtual_bin} with code {code}")
                        # print(f"Data after propagating {virtual_key}: {data}")
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")

       # print("Finished bin propagation")

        # Step 2: Process oils
        for i in range(1, 4):
            virtual_key = f"oil_{i}_virtual"
            # print(f"Processing {virtual_key}: {data.get(virtual_key)}")
            entries = str(data.get(virtual_key, "")).split("~")
            for entry in entries:
                if "-" in entry:
                    try:
                        virtual_oil, code = entry.strip().split("-")
                        virtual_oil = virtual_oil.strip()
                        code = code.strip()

                        for field in fields:
                            src_key = f"oil_{i}_{field}"
                            dest_key = f"{virtual_oil}_{field}"
                            data[dest_key] = data.get(src_key, "")
                        data[f"{virtual_oil}_bin_code"] = code
                    except ValueError:
                        print(f"Warning: Invalid entry '{entry}' in {virtual_key}. Skipping.")

        # print("Finished oil propagation")
        print("After propagation:", data)
        return data


    def call_api(self, plc_dict, sap_dict):
        print("Calling reverse posting api...")        

        ret_json = self.construct_json(plc_dict,sap_dict)
        print (f"\n Package sent to SAP: {ret_json}")
        exit(1)
        headers = {
            "X-Requested-With": "*",  # Use * as requested
            "Content-Type": "application/json"
        }
        is_processing_required = 0
        # exit(1)
        response = requests.post(zplc_rev_posting_url, data=ret_json, headers=headers,auth=HTTPBasicAuth(username, password))
        if response.status_code // 100 == 2:
            print(f"API call successful with status code {response.status_code}")
            try:
                response_data = response.json()  # Get the response as JSON
                print("Response JSON:", json.dumps(response_data, indent=4))
            except ValueError:
                
                print("Response is not a valid JSON")
                print("Raw Response Text:", response.text)
        else:
            print(f"API call failed with status code {response.status_code}")
            is_processing_required = 1
            try:
                response_data = response.json()  # Attempt to get the error response as JSON
                print("Error Response JSON:", json.dumps(response_data, indent=4))
            except ValueError:
                print("Error response is not a valid JSON")
                print("Raw Response Text:", response.text)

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
        print("Book Keeping is done")

    
    def construct_json(self, plc_dict, sap_dict):
        print("\n[INFO] Constructing JSON ...")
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
        # if recipe_name:
        #     try:
        #         # parts = recipe_name.split("~")
        #         # year = parts[1][:4]   # First 4 characters after the tilde
        #         # doc_number = parts[1][4:]
        #         parts = recipe_name.split("~")[-1]
        #         year = parts[:4]
        #         doc_number = parts[4:]

        #     except IndexError:
        #         print(f"Invalid recipe_name format in plc_dict: {recipe_name}")
        #         year, doc_number = "", ""
        # else:
        #     year, doc_number = "", ""

        # Ankit[10-01-2026 17:17] sending hardcoded year & doc number for now:
        year, doc_number = "", ""
        tot_quantity = self.calculate_total_quantity(plc_dict)

        # Create the main JSON record
        json_record = {
            "date": date_part,
            "time": time_part,
            "plcdoc": doc_number,
            "gjahr": year,
            "plantCode": sap_dict.get("plant_code","N505"),
            "recipeNo": plc_dict.get("recipe_no"),
            "recipeName": plc_dict.get("recipe_name"),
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

        # Add 19 bin items to the "items" list
        for i in range(1, 20):
            bin_name = sap_dict.get(f"bin{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"bin{i}_mat")
            bin_mat_name = sap_dict.get(f"bin{i}_matname",plc_dict.get(f"bin{i}_name"))
            bin_mat_name2 = sap_dict.get(f"bin{i}_matname2")
            bin_check1 = sap_dict.get(f"bin{i}_check1")
            bin_check2 = sap_dict.get(f"bin{i}_check2")
            bin_flag1 = sap_dict.get(f"bin{i}_flag1",None)
            bin_flag2 = sap_dict.get(f"bin{i}_flag2",None)
            bin_flag3 = sap_dict.get(f"bin{i}_flag3",None)
            bin_flag4 = sap_dict.get(f"bin{i}_flag4",None)
            bin_flag5 = sap_dict.get(f"bin{i}_flag5",None)
            
            #if bin_name and bin_lockwt:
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

        # Add 3 oil bin items to the "items" list
        # for j in range(1, 4):
        #     oil_name = sap_dict.get(f"oil_{j}_bin_code")
        #     oil_lockwt = plc_dict.get(f"oil{j}_lockwt")
        #     oil_mat_no = sap_dict.get(f"oil_{j}_mat")
        #     oil_mat_name = sap_dict.get(f"oil_{j}_matname",plc_dict.get(f"oil{j}_name"))
        #     oil_mat_name2 = sap_dict.get(f"oil_{j}_matname2")
        #     oil_check1 = sap_dict.get(f"oil_{j}_check1")
        #     oil_check2 = sap_dict.get(f"oil_{j}_check2")
        #     oil_flag1 = sap_dict.get(f"oil_{j}_flag1",None)
        #     oil_flag2 = sap_dict.get(f"oil_{j}_flag2",None)
        #     oil_flag3 = sap_dict.get(f"oil_{j}_flag3",None)
        #     oil_flag4 = sap_dict.get(f"oil_{j}_flag4",None)
        #     oil_flag5 = sap_dict.get(f"oil_{j}_flag5",None)
            
            #if oil_name and oil_lockwt:
            # json_item = {
            #     "itemNo": 15+j,
            #     "itemMatnr": oil_mat_no,  # Creating a unique material number
            #     "itemQuantity": oil_lockwt,
            #     "itemMeins": "KG",
            #     "matname": oil_mat_name,
            #     "matname2":oil_mat_name2,
            #     "bin": oil_name,
            #     "bin1Check1":oil_check1 ,
            #     "bin1Check2": oil_check2,
            #     "flag1": oil_flag1,
            #     "flag2": oil_flag2,
            #     "flag3": oil_flag3,
            #     "flag4": oil_flag4,
            #     "flag5": oil_flag5
            # }
            # json_record["items"].append(json_item)
        
        # for k in range(1, 9):
        #     man_cf = sap_dict.get(f"man{k}_cf")
        #     man_ff = sap_dict.get(f"man{k}_ff")
        #     man_tot = sap_dict.get(f"man{k}_tot")
        #     man_seq = sap_dict.get(f"man{k}_seq")
        #     man_mat = sap_dict.get(f"man{k}_mat")
        #     man_matname = sap_dict.get(f"man{k}_matname")
        #     man_matname2= sap_dict.get(f"man{k}_matname2")
        #     man_group = sap_dict.get(f"man{k}_group",None)
        #     man_check1 = sap_dict.get(f"man{k}_check1",None)
        #     man_check2 = sap_dict.get(f"man{k}_check2",None)
        #     man_code = sap_dict.get(f"man{k}_code",None)
            
            #if oil_name and oil_lockwt:
            # json_item = {
            #     "itemNo": 18+k,
            #     "itemMatnr": man_mat,  # Creating a unique material number
            #     "itemQuantity": man_tot,
            #     "itemMeins": "KG",
            #     "matname": man_matname,
            #     "matname2":man_matname2,
            #     "bin": man_code,
            #     "bin1Check1":man_check1 ,
            #     "bin1Check2": man_check2  
            # }
            # json_record["items"].append(json_item)
            
        payload.append(json_record)
        formatted_payload = json.dumps(payload, separators=(',', ':'))
        final_json = {
            "data": formatted_payload
        }
        return json.dumps(final_json, indent=4)


     #helper to calculate batch weight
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
            dbase = Database("primary")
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
        finally:
            # Close the cursor and connection
            if cursor:
                cursor.close()
            if  dbase.connection:
                 dbase.connection.close()
            print("   Database connection closed successfully.")

            
    def execute_fish_feed(self):
        # print("Executing reverse posting...")
        plant_name = "N505"
        line = 'pb2t'
        min_timestamp = self.get_min_timestamp(plant_name, line)
        print(f"[TIME] Min Time Stamp:- {min_timestamp}")
        
        if min_timestamp == "1970-01-01 00:00:00":
            print(f"[ERROR] {plant_name} might be getting exception, no timestamp returned ")
            return 0

        max_timestamp = self.get_max_timestamp(plant_name, tbl='jh_bz_batchqty_pb2t')
        print(f"[TIME] Max Time Stamp:- {max_timestamp}")
        
        self.get_batch_data(min_timestamp, max_timestamp, tbl = 'jh_bz_batchqty_pb2t')
        print("Nothing to do ")
        
     
    # first get the latest time entry for fish feed from the table 
    def get_records_to_process(self):
        ret = self.execute_fish_feed()
        return ret



# orchestration function
def main():
    api = DynamicJsonAPI()
    print("\n *****************************************************  Initiating Jhika Fish Feed-N505 reverse posting...  *****************************************************")
    api.get_records_to_process()
   

if __name__ == "__main__":
    main()
