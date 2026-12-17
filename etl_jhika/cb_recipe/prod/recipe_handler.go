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
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}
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
	//modified by ankit on 16-02-2026 12:24 to get calls from all plants

	// Extract plant_code and recipe_name
	plantCode, plantExists := jsonData["plant_code"].(string)
	recipeName, recipeExists := jsonData["recipe_name"].(string)

	if !plantExists || !recipeExists {
		http.Error(w, "Missing plant_code or recipe_name", http.StatusBadRequest)
		return
	}
	log.Println("In central server before calling to the opc", err)

	// Find URLs associated with the plant name
	urls, found := GetPlantURLs(plantCode)
	if !found {
		http.Error(w, "Plant Name is not Registered", http.StatusInternalServerError)
		log.Println("Plant Name is not Registered:", plantCode)
		return
	}

	fmt.Println("URLs for", plantCode, ":", urls)

	// Send data to all URLs and collect errors
	var errors []string
	for _, url := range urls {
		if err := PerformActionOnURL(url, jsonString); err != nil {
			errors = append(errors, fmt.Sprintf("Error calling %s: %v", url, err))
		}
	}

	// If there were errors, return them to the caller
	if len(errors) > 0 {
		http.Error(w, fmt.Sprintf("Failed to send data to some URLs: %v", errors), http.StatusInternalServerError)
		log.Println("Errors occurred:", errors)
		return
	}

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

	log.Println("Inside Password Handler")
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}
	log.Println("Inside Password Handler2")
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
	log.Println("************************")
	log.Println(jsonData)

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

func PerformActionOnURL(endpoint string, jsonData string) error {
	resp, err := http.Post(endpoint, "application/json", io.NopCloser(strings.NewReader(jsonData)))
	if err != nil {
		return fmt.Errorf("failed to send data to OPC server: %v", err)
	}
	defer resp.Body.Close()

	// Check if the request was successful
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("OPC server returned status: %d", resp.StatusCode)
	}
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
