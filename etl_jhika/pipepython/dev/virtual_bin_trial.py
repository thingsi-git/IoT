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
import datetime
import time
import calendar

import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timedelta

#customer_master_url = "https://ibg-bi-subaccount-cf-dev-com-plt-bi-farms-manager.cfapps.ap11.hana.ondemand.com/Plc_Automation/PLCReversePostingSet"
customer_master_url = "http://ibgsaps4prd.abisexport.com:8001/sap/opu/odata/SAP/ZPLC_SAP_AUTOMATION_SRV/PLCReversePostingSet"

#username = "10009543@abisexport.com"
#password = "Reset@123"
username = "IBGEFFORT"
password = "iBgPLC@cs25"
last_running_date = "20250401"

sender_email = 'noreply.plc@ibgroup.co.in'
receiver_email1 = 'mneehar@gmail.com'
receiver_email2 = 'Naresh.dewangan@ibgroup.co.in'
receiver_email3 = 'ankit.tiwary@thingsi.in'
subject = 'Reverse Posting from Scada to SAP'
message_body = ""
#password = 'Nmnv@12021976'
password1 = 'bcl8vw$j'
class Database:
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
            print("Database connection established.")
        except psycopg2.Error as e:
            print(f"Error connecting to database: {e}")

    def close(self):
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("Database connection closed.")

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
            print(f"Error executing query: {e}")
            return None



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



class DynamicJsonAPI:
    def __init__(self):
        self.url = customer_master_url
        headers = {
            "X-Requested-With": "*",  # Use * as requested
            "Content-Type": "application/json"
        }
    
    def calculate_total_quantity(self,plc_dict):
        total_quantity = 0

        for key, value in plc_dict.items():
            # Check if the key matches the pattern "bin" or "oil" and ends with "_lockwt"
            if (key.startswith("bin") or key.startswith("oil")) and key.endswith("_lockwt"):
                
                try:
                    # we are bypassing for bin 12 as bin12 is duplicate of bin15 and bin 18 is water
                    if key not in ["bin12_lockwt", "bin18_lockwt"]:
                        # print(key)
                        total_quantity += float(value)  # Convert the value to float and add to total
                except (TypeError, ValueError):
                    print(f"Invalid quantity for {key}: {value}")

        return total_quantity
   

    def keep_record(self,plant_name,date_time,processing_required,batch_number,return_code,return_message,json_string,api_return_code):
        # print("Inside keeping the record which we have processed ")        
        try:
            dbase = Database()
            dbase.connect()  
            cursor = dbase.cursor

            # Define the SQL query
            sql = """
            INSERT INTO public.reverse_posting_sap(
                plant_name, date_time, processing_required, batch_number, return_code, return_message, json_string, api_return_code)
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
            print("Data inserted successfully.")
        except Exception as e:
            print(f"Error inserting data: {e}")
        finally:
            # Close the cursor and connection
            if cursor:
                cursor.close()
            if  dbase.connection:
                 dbase.connection.close()
            # print("Database connection closed successfully.")


    def call_api(self, batch_dict, json_dict):        
        # print ("batch Dictionary is :")
        # print(batch_dict)
        # print ("Json Dictionary is :")
        # print(json_dict)
        # print("sleeping for 3 seconds .....")
        #time.sleep(3)
        #exit(1)
        ret_json = self.construct_json(batch_dict,json_dict)
        print (ret_json)
        exit(1)
        headers = {
            "X-Requested-With": "*",  # Use * as requested
            "Content-Type": "application/json"
        }
        is_processing_required = 0
        response = requests.post(customer_master_url, data=ret_json, headers=headers,auth=HTTPBasicAuth(username, password))
        if response.status_code // 100 == 2:
            print(f"API call successful with status code {response.status_code}")
            try:
                response_data = response.json()  # Get the response as JSON
                # print("Response JSON:", json.dumps(response_data, indent=4))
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
        
        plant_name = json_dict.get("plant_code","N401")
        date_time = batch_dict.get("datetime", "")
        processing_required = is_processing_required
        batch_number =batch_dict.get("batchno")
        return_code = response.status_code
        return_message = response.text
        json_string = ret_json        
        api_return_code =response.status_code
        self.keep_record(plant_name,date_time,processing_required,batch_number,return_code,return_message,json_string,api_return_code)
        # print("Book Keeping is done")        
        


    def construct_json(self, plc_dict, sap_dict):
        payload = []
        # Extract datetime and split it into date and time
        datetime_value = plc_dict.get("datetime", "")
        if datetime_value:
            try:
                if isinstance(datetime_value, datetime):
                    datetime_value = datetime_value.strftime("%Y-%m-%d %H:%M:%S")
                date_part, time_part = datetime_value.split(" ")
            except ValueError:
                print(f"Invalid datetime format: {datetime_value}")
                date_part, time_part = "", ""
        else:
            date_part, time_part = "", ""
        recipe_name = plc_dict.get("recipename", "")
        if recipe_name:
            try:
                parts = recipe_name.split("~")[-1]
                # print(f"############################DOC NUMBER: {parts}")
                # year = parts[1][:4]   # First 4 characters after the tilde
                year = parts[:4]
                # print(f"############################DOC NUMBER: {year}")
                # doc_number = parts[1][4:]
                doc_number = parts[4:]
                # print(f"############################DOC NUMBER: {doc_number}")
            except IndexError:
                print(f"Invalid recipe_name format: {recipe_name}")
                year, doc_number = "", ""
        else:
            year, doc_number = "", ""
        
        tot_quantity = self.calculate_total_quantity(plc_dict)

        # Create the main JSON record
        json_record = {
            "date": date_part,
            "time": time_part,
            "plcdoc": doc_number,
            "gjahr": year,
            "plantCode": sap_dict.get("plant_code","N401"),
            "recipeNo": plc_dict.get("recipeno"),
            "recipeName": plc_dict.get("recipename"),
            "batchNo": plc_dict.get("batchno"),
            "batchCount": plc_dict.get("batchcount"),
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

        # Add 21 bin items to the "items" list
        for i in range(1, 22):
            if  i == 12:
                continue
                
            bin_name = sap_dict.get(f"bin{i}_code")
            bin_lockwt = plc_dict.get(f"bin{i}_lockwt")
            bin_mat_no = sap_dict.get(f"bin{i}_mat")
            bin_mat_name = sap_dict.get(f"bin{i}_matname", plc_dict.get(f"bin{i}_name"))
            bin_mat_name2 = sap_dict.get(f"bin{i}_matname2",None)
            bin_check1 = sap_dict.get(f"bin{i}_check1",None)
            bin_check2 = sap_dict.get(f"bin{i}_check2",None)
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
            
            
            
        # Add 2 oil bin items to the "items" list
        for j in range(1, 3):
            oil_name = sap_dict.get(f"oil_{j}_bin_code")
            oil_lockwt = plc_dict.get(f"oil{j}_lockwt")
            oil_mat_no = sap_dict.get(f"oil_{j}_mat")
            oil_mat_name = sap_dict.get(f"oil_{j}_matname",plc_dict.get(f"oil{j}_name"))
            oil_mat_name2 = sap_dict.get(f"oil_{j}_matname2")
            oil_check1 = sap_dict.get(f"oil_{j}_check1")
            oil_check2 = sap_dict.get(f"oil_{j}_check2")
            oil_flag1 = sap_dict.get(f"oil_{j}_flag1",None)
            oil_flag2 = sap_dict.get(f"oil_{j}_flag2",None)
            oil_flag3 = sap_dict.get(f"oil_{j}_flag3",None)
            oil_flag4 = sap_dict.get(f"oil_{j}_flag4",None)
            oil_flag5 = sap_dict.get(f"oil_{j}_flag5",None)
            
            #if oil_name and oil_lockwt:
            json_item = {
                "itemNo": 21+j,
                "itemMatnr": oil_mat_no,  # Creating a unique material number
                "itemQuantity": oil_lockwt,
                "itemMeins": "KG",
                "matname": oil_mat_name,
                "matname2":oil_mat_name2,
                "bin": oil_name,
                "bin1Check1":oil_check1 ,
                "bin1Check2": oil_check2,
                "flag1": oil_flag1,
                "flag2": oil_flag2,
                "flag3": oil_flag3,
                "flag4": oil_flag4,
                "flag5": oil_flag5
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
            
            
            #if oil_name and oil_lockwt:
            json_item = {
                "itemNo": 23+k,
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
        # print("Before propagation:", data)
        if not isinstance(data, dict):
            print("Error: 'data' is not a dictionary or is None. Skipping propagation.")
            return data

        # print("Inside the propagating the virtual bin")
        fields = ["mat", "matname", "matname2", "group", "check1", "check2"]

        # Step 1: Process bins
        for i in range(1, 22):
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
        for i in range(1, 3):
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
        # print("After propagation:", data)
        return data


    def process_json_recipe(self, row_dict):
        dbase = None
        try:
            # Extract the recipe_name from the input dictionary
            recipe_name = row_dict.get("recipename")
            if not recipe_name:
                print("No recipe name found in the input dictionary")
                return None

            dbase = Database()
            dbase.connect()
            recipe_name = recipe_name+"%"
            
            query = f"SELECT recipe FROM from_sap_string_recipe WHERE recipe_name like '{recipe_name}';"

            # Execute the query
            result = dbase.execute_query(query)
            
            if result:
                json_string = result[0][0]  
                # Convert JSON string to dictionary
                try:
                    json_dict = json.loads(json_string)
                    return json_dict
                
                except json.JSONDecodeError as e:
                    print(f"Error decoding JSON for recipe '{recipe_name}': {str(e)}")
                    return None
            else:
                print(f"No JSON recipe found for recipe name: {recipe_name}")
                return None
                
        except Exception as e:
            print(f"Error while processing JSON recipe for recipe name '{recipe_name}': {str(e)}")
            return None
        finally:
            try:
                dbase.close()
                print("Database connection closed successfully.")
            except Exception as e:
                print(f"Error while closing the database connection: {str(e)}")

   
    def process_batch_row(self, row):
        # List of column names (order should match the query result)
        column_names = [
            "datetime", "batchno", "batchcount", "recipename", "recipeno", "bin1_lockwt",
            "bin2_lockwt", "bin3_lockwt", "bin4_lockwt", "bin5_lockwt", "bin6_lockwt", "bin7_lockwt",
            "bin8_lockwt", "bin9_lockwt", "bin10_lockwt", "bin11_lockwt", "bin12_lockwt", "bin13_lockwt",
            "bin14_lockwt", "bin15_lockwt", "bin16_lockwt", "bin17_lockwt", "bin18_lockwt", "bin19_lockwt",
            "bin20_lockwt", "bin21_lockwt", "oil1_lockwt", "oil2_lockwt", "bin1_name", "bin2_name", "bin3_name",
            "bin4_name", "bin5_name", "bin6_name", "bin7_name", "bin8_name", "bin9_name", "bin10_name", "bin11_name",
            "bin12_name", "bin13_name", "bin14_name", "bin15_name", "bin16_name", "bin17_name", "bin18_name", "bin19_name",
            "bin20_name", "bin21_name", "oil1_name", "oil2_name"
        ]

        # Creating a dictionary by mapping column names to their corresponding values
        row_dict = {column_names[i]: row[i] for i in range(len(column_names))}

        # print("Processed Row Data:")
        # for key, value in row_dict.items():
        #     print(f"{key}: {value}")

        return row_dict
   
    
    def get_batch_data(self, last_date_time, max_datetime):
        # print(f"Getting the batch data for the date time {last_date_time}")
        dbase = None
        
        try:
            today_midnight = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
            upper_limit_str = today_midnight.strftime("%Y-%m-%d %H:%M:%S")

            dbase = Database()
            dbase.connect()

            query = f"""
            select datetime, batchno, batchcount, recipename, recipeno, bin1_lockwt,
            bin2_lockwt, bin3_lockwt, bin4_lockwt, bin5_lockwt, bin6_lockwt, bin7_lockwt,
            bin8_lockwt, bin9_lockwt, bin10_lockwt, bin11_lockwt, bin12_lockwt, bin13_lockwt,
            bin14_lockwt, bin15_lockwt, bin16_lockwt, bin17_lockwt, bin18_lockwt, bin19_lockwt,
            bin20_lockwt, bin21_lockwt, oil1_lockwt, oil2_lockwt, bin1_name, bin2_name, bin3_name,
            bin4_name, bin5_name, bin6_name, bin7_name, bin8_name, bin9_name, bin10_name, bin11_name,
            bin12_name, bin13_name, bin14_name, bin15_name, bin16_name, bin17_name, bin18_name, bin19_name,
            bin20_name, bin21_name, oil1_name, oil2_name
	        FROM public.ind_poultry_batch_report 
            WHERE batchno = '429816';
            """
            # batchno = '382065' 
            #datetime > '{last_date_time}' AND datetime < '{max_datetime}'
            #WHERE datetime > '{last_date_time}' AND datetime <= '{max_datetime}'
            # print ("Neehar ------")
            # print(query)
            #exit(5)
            
            result = dbase.execute_query(query)

            if result:
                for row in result:                 
                    row_dict = self.process_batch_row(row)
                    json_dict = self.process_json_recipe(row_dict)
                    json_dict = self.propagate_virtual_bin_details(json_dict)
                    
                    # calling the api to  construct the json and send it to sap
                    if not row_dict or not json_dict:
                        print("Either row_dict or json_dict is empty. Skipping reverse posting.")

                    if not json_dict:
                        json_dict={}
                    # exit(1)
                    self.call_api(row_dict,json_dict)
                    
            else:
                print("No batch data found for the given date and time.")
                
        except Exception as e:
            print(f"Error occurred while getting batch data: {str(e)}")
        finally:
            if  dbase.connection:
                dbase.close()
                # print("Database connection closed successfully.")
    

    def get_datetime_for_plant(self,plant_name):
        # print( " Getting the latest entry in reverse posting table for then plant:",plant_name)
        try:
            dbase = Database()
            dbase.connect()            
            query = f"select date_time from reverse_posting_sap where plant_name ='{plant_name}' order by date_time desc limit 1;"
            # print(query)
            #exit(3)
            result = dbase.execute_query(query)
            if result:
                latest_entrydatetime = result[0][0]  # Extract the datetime from the first row and column
                # print("Latest Entrydatetime:", latest_entrydatetime)               
                latest_entrydatetime = latest_entrydatetime.strftime('%Y-%m-%d %H:%M:%S')  # Format as 'YYYYMMDDHHMMSS'                
                # print("loading date with (Formatted):", latest_entrydatetime )
                
                return latest_entrydatetime
            else:
                print("No records found in the table. Returning the last running date:",last_running_date)
                return last_running_date            
            
        except Exception as e:
            print ("error is :",e)
            default_date = "19700101000000"  # Default to epoch date
            print(f"Returning default date: {default_date}")
            return default_date 
                    
        finally:
            dbase.close()
            # print(" Returning from inserting to database ")
    

    def get_max_datetime_for_plant(self, plant_name):
        # print("Getting the latest entry in batch report table for the plant:", plant_name)
        try:
            dbase = Database()
            dbase.connect()
            # print("1")
            query = """
            SELECT datetime
            FROM ind_poultry_batch_report
            WHERE batch_exit IN (1, 2)
            ORDER BY datetime DESC
            LIMIT 1;
            """
            #print("2")
            rows = dbase.execute_query2(query)

            if not rows:
                print("No records found in the table. Exiting.")
                exit(2)

            first = rows[0][0]

            if isinstance(first, (list, tuple)):
                dt = first[0]
            else:
                dt = first

            # print(f"######################## last batch date {dt}")

            if isinstance(dt, datetime):
                formatted = dt.strftime('%Y-%m-%d %H:%M:%S')
            else:
                formatted = str(dt)

            # print("Latest Entrydatetime (formatted):", formatted)
            return formatted

        except Exception as e:
            print("error is :", e)
            default_date = "19700101000000"
            print("Returning default date:", default_date)
            return default_date

        finally:
            dbase.close()
            # print("Returned from database operation")


    def execute_poultry_feed(self):
        print("Starting reverse posting for Plant-N401")
        plant_name = "N401"
        last_date_time = self.get_datetime_for_plant(plant_name)
        if last_date_time == "19700101000000":
            print(f"For {plant_name} might be getting exception don't do anything ")
            return 0

        max_datetime = self.get_max_datetime_for_plant(plant_name)

        self.get_batch_data(last_date_time, max_datetime)

    def get_records_to_process(self):     
        ret = self.execute_poultry_feed()
        return ret
        

        
def main():
    api = DynamicJsonAPI()
    status = api.get_records_to_process()


if __name__ == "__main__":
    main()
