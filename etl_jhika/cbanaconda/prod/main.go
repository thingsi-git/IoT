package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	// "strconv"
	"sync"
	"time"
)

// Define a structure for the request payload
type Payload struct {
	Table string `json:"table"`
	Data  string `json:"data"`
}

// DataStore to store the data in-memory
type DataStore struct {
	sync.Mutex
	data map[string]string
}

var store = DataStore{
	data: make(map[string]string),
}

type PlantRequest struct {
	Plantname string `json:"plantname"`
}

// Handler for the recipe
func postHandler(w http.ResponseWriter, r *http.Request) {
	//fmt.Println("Got  a request ")

	// Check if the method is POST
	if r.Method != http.MethodPost {
		http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
		return
	}

	// Parse the JSON body
	var payload Payload
	err := json.NewDecoder(r.Body).Decode(&payload)
	if err != nil {
		http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
		log.Println("Error decoding JSON:", err)
		return
	}

	// Log the received data
	//log.Printf("Received data for plant: %s\n", payload.Plant)
	//log.Printf("Received data for table: %s\n", payload.Table)
	//log.Printf("Row data: %s\n", payload.Data)
	result := CallStoredProcedure(payload.Table, payload.Data)
	if result == 0 {
		fmt.Println("CallStoredProcedure executed successfully!")
	} else {
		fmt.Println("CallStoredProcedure failed!")
		http.Error(w, "Failed to Register Data", http.StatusBadRequest)
	}

	// Send a response
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Data received for table %s", payload.Table)
}

// Handler for returning current date and time
func dateTimeHandler(w http.ResponseWriter, r *http.Request) {
	//fmt.Println("Got a request for date-time")

	// Check if the method is GET
	if r.Method != http.MethodGet {
		http.Error(w, "Only GET method is allowed", http.StatusMethodNotAllowed)
		return
	}

	// Parse query parameters
	//plantname := r.URL.Query().Get("plantname")
	tablename := r.URL.Query().Get("tablename")
	// fmt.Println("Table Name:", tablename)

	// Validate query parameters
	if tablename == "" {
		http.Error(w, "Missing required query parameters: plantname or tablename", http.StatusBadRequest)
		return
	}

	// Log the received parameters
	//log.Printf("Received tablename: %s\n", tablename)
	lastUpdateTime, err := getLastUpdateTime(tablename)
	if err != nil {
		log.Fatalf("Error: %v", err)
		http.Error(w, "Something went wrong . Connect to support", http.StatusBadRequest)
		return
	}

	// Print the result
	//fmt.Printf("Last update time for Table: %s is %s\n", tablename, lastUpdateTime)

	if tablename == "ind_sf_batch_report" || tablename == "ind_poultry_batch_report" || tablename == "ind_ff_batch_report" || tablename == "ind_ref_batch_data" {
		parsedTime, err := time.Parse("2006-01-02 15:04:05", lastUpdateTime)
		if err != nil {
			log.Printf("Failed to parse time: %v", err)
		} else {
			parsedTime = parsedTime.Add(-10 * time.Hour)
			lastUpdateTime = parsedTime.Format("2006-01-02 15:04:05")
		}
	}
	fmt.Printf("Last update time for Plant CHECK: Table: %s is %s\n", tablename, lastUpdateTime)

	// Generate current date and time
	//currentDateTime := time.Now().Format("2006-01-02 15:04:05")

	// Create a JSON response
	response := map[string]string{"datetime": lastUpdateTime}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

// Main function to set up the HTTP server
func main() {
	// Set up the routes
	http.HandleFunc("/api/store", postHandler)
	http.HandleFunc("/api/gettimestamp", dateTimeHandler)
	// Start the server on port 9000
	fmt.Println("Server is running on port 9000")
	log.Fatal(http.ListenAndServe("0.0.0.0:9000", nil))
}
