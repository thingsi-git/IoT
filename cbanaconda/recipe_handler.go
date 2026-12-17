package main

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"

	//"bytes"
	"fmt"
	//"io/ioutil"
	"io"
	"strings"
	"time"
)

// Define struct for table columns
type Recipe struct {
	PlantName  string `json:"plant_name"`
	RecipeName string `json:"recipe_name"`
}

type RawData struct {
	RawData string `json:"raw_data"`
}

// Global variable for API endpoint
var APIEndpoint = "http://10.0.17.200:9000/api/rcp150"
var APIEndpoint_n505 = "http://10.0.9.51:9000/api/rcp150"
var APIEndpoint1 = "http://10.0.17.200:9000/api/plantstatus"
var Passwordendpoint = "http://10.0.17.200:9000/api/rcp160"

// Function to insert recipe data into the table
func insertRecipe(plantname string, recipename string, recipedata string) (int64, error) {
	query := `INSERT INTO public.from_sap_string_recipe (plant_name,recipe_name, recipe, received_time, is_processed) 
	          VALUES ($1, $2, $3, $4,$5) RETURNING rid`

	receivedTime := time.Now() // Generate the current timestamp
	isProcessed := 1           // Set is_processed to 0

	var insertedID int64
	err := db.QueryRow(query, plantname, recipename, recipedata, receivedTime, isProcessed).Scan(&insertedID)
	if err != nil {
		return 0, err
	}

	return insertedID, nil
}

// HTTP handler function to receive JSON input and insert data
func postrecipehandler(w http.ResponseWriter, r *http.Request) {
	// log.Println("Plant Name is not Registered: step 1 ")
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}

	// log.Println("Plant Name is not Registered: step 2 ")

	var jsonData map[string]interface{}
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(&jsonData); err != nil {
		http.Error(w, "Invalid JSON format", http.StatusBadRequest)
		return
	}

	// log.Println("Plant Name is not Registered: step 3 ")

	// Convert JSON to string
	jsonBytes, err := json.Marshal(jsonData)
	if err != nil {
		http.Error(w, "Failed to encode JSON", http.StatusInternalServerError)
		return
	}
	jsonString := string(jsonBytes)

	// log.Println("Plant Name is not Registered: step 4 ")

	//plantCode, _ := jsonData["plant_code"].(string)
	//recipeName, _ := jsonData["recipe_name"].(string)
	/*
		var newData RawData

		// Decode JSON request
		err := json.NewDecoder(r.Body).Decode(&newData)
		if err != nil {
			http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
			log.Println("Error decoding JSON:", err)
			return
		}
		// Parse the raw JSON string
		var parsedData map[string]interface{}
		err = json.Unmarshal([]byte(newData.RawData), &parsedData)
		if err != nil {
			http.Error(w, "Invalid JSON structure in raw_data", http.StatusBadRequest)
			log.Println("Error parsing JSON:", err)
			return
		}
	*/
	// Extract plant_code and recipe_name
	plantCode, plantExists := jsonData["plant_code"].(string)

	// log.Println("Plant Name is not Registered: step 5")

	recipeName, recipeExists := jsonData["recipe_name"].(string)

	// log.Println("Plant Name is not Registered: step 6 ")

	if !plantExists || !recipeExists {
		http.Error(w, "Missing plant_code or recipe_name", http.StatusBadRequest)
		return
	}
	log.Println("In central server before calling to the opc", err)

	// **************** Uncomment after test ************************

	// Find URLs associated with the plant name
	urls, found := GetPlantURLs(plantCode)
	if !found {
		http.Error(w, "Plant Name is not Registered", http.StatusInternalServerError)
		log.Println("Plant Name is not Registered:", plantCode)
		return
	}
	// log.Println("Plant Name is not Registered:", urls)
	// log.Println("Plant Name is not Registered:", plantCode)

	// fmt.Println("URLs for", plantCode, ":", urls)

	// Send data to all URLs and collect errors     ******  commenting to test book keeping **********
	var errors []string
	for _, url := range urls {
		if err := PerformActionOnURL(url, jsonString); err != nil {
			errors = append(errors, fmt.Sprintf("Error calling %s: %v", url, err))
		}
	}
	// log.Println("Plant Name is not Registered   1111111111 :")

	// If there were errors, return them to the caller
	if len(errors) > 0 {
		http.Error(w, fmt.Sprintf("Failed to send data to some URLs: %v", errors), http.StatusInternalServerError)
		log.Println("Errors occurred:", errors)
		return
	}

	// log.Println("Plant Name is not Registered: 2222222222222222222222 ")

	// ***********************    till here *****************************************************************

	// // call the opc server api to send the recipe to scada machine
	// APIes := APIEndpoint
	// if plantCode == "n505" {
	// 	APIes = APIEndpoint_n505
	// }

	// if err = PerformActionOnURL(APIes, jsonString); err != nil {
	// 	http.Error(w, fmt.Sprintf("Failed to send data to opc URLs: %v", err), http.StatusInternalServerError)
	// 	log.Println("Errors occurred:", err)
	// 	return
	// }

	// Insert data into database
	insertedID, err := insertRecipe(plantCode, recipeName, jsonString)
	if err != nil {
		http.Error(w, "Failed to insert data", http.StatusInternalServerError)
		log.Println("Error inserting data:", err)
		return
	}
	log.Println(" Recipe is registered. System is OK")

	// Send response
	response := map[string]interface{}{
		"message": "Data inserted successfully",
		"rid":     insertedID,
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

// HTTP handler function to navigate SCADA passwords
func postpasswordhandler(w http.ResponseWriter, r *http.Request) {

	// log.Println("Inside Password Handler")
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}
	// log.Println("Inside Password Handler2")
	var jsonData map[string]interface{}
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(&jsonData); err != nil {
		http.Error(w, "Invalid JSON format", http.StatusBadRequest)
		return
	}
	// Convert JSON to string
	jsonBytes, err := json.Marshal(jsonData)
	if err != nil {
		http.Error(w, "Failed to encode JSON", http.StatusInternalServerError)
		return
	}
	jsonString := string(jsonBytes)
	// log.Println("************************")
	// log.Println(jsonData)

	plantCode, plantExists := jsonData["plant_name"].(string)
	pwd1, pwd1Exists := jsonData["password1"].(string)
	pwd2, pwd2Exists := jsonData["password2"].(string)

	if !plantExists || !pwd1Exists || !pwd2Exists {
		http.Error(w, "Missing plant_code or recipe_name", http.StatusBadRequest)
		return
	}
	log.Println("Calling opc with ", plantCode, pwd1, pwd2)

	// call the opc server api to send the recipe to scada machine
	if err = PerformActionOnURL(Passwordendpoint, jsonString); err != nil {
		http.Error(w, fmt.Sprintf("Failed to send data to opc URLs: %v", err), http.StatusInternalServerError)
		log.Println("Errors occurred:", err)
		return
	}

	log.Println(" Password is registered. System is OK")

	// Send response
	response := map[string]interface{}{
		"message": "Data inserted successfully",
		"rid":     plantCode,
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

/*
	func PerformActionOnURL(url string, data interface{}) error {
		// Convert data to JSON
		jsonData, err := json.Marshal(data)
		if err != nil {
			return fmt.Errorf("error marshaling JSON: %v", err)
		}

		// Create HTTP request
		req, err := http.NewRequest("POST", url, bytes.NewBuffer(jsonData))
		if err != nil {
			return fmt.Errorf("error creating request: %v", err)
		}

		// Set headers
		req.Header.Set("Content-Type", "application/json")

		// Send request
		client := &http.Client{}
		resp, err := client.Do(req)
		if err != nil {
			return fmt.Errorf("error sending request: %v", err)
		}
		defer resp.Body.Close()

		// Read response
		body, err := ioutil.ReadAll(resp.Body)
		if err != nil {
			return fmt.Errorf("error reading response: %v", err)
		}

		fmt.Println("Response from", url, ":", string(body))
		return nil
	}
*/
func PerformActionOnURL(endpoint string, jsonData string) error {

		// log.Println("Plant Name is not Registered: inside perform action", endpoint)

	resp, err := http.Post(endpoint, "application/json", io.NopCloser(strings.NewReader(jsonData)))
	if err != nil {
		return fmt.Errorf("failed to send data to OPC server: %v", err)
	}
	defer resp.Body.Close()

	// log.Println("Plant Name is not Registered: inside perform action 2 ")

	// Check if the request was successful
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("OPC server returned status: %d", resp.StatusCode)
	}
	// log.Println("Plant Name is not Registered: inside perform action success ")

	return nil
}
func CheckPlantStatus(endpoint string) error {
	log.Println(" Inside the CheckPlantStatus ")
	payload := map[string]string{"plantname": endpoint}
	jsonData, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal JSON: %v", err)
	}

	resp, err := http.Post(APIEndpoint1, "application/json", bytes.NewBuffer(jsonData))
	if err != nil {
		return fmt.Errorf("failed to send data to OPC server: %v", err)
	}
	defer resp.Body.Close()

	log.Println("Just prior to send the response")

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("OPC server returned status: %d", resp.StatusCode)
	}

	return nil
}
