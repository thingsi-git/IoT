package main

import (
	"fmt"
	"log"
	"time"
)

// wrapper for data insertion job function
func CallStoredProcedure(tableName string, value string) int {
	fmt.Println(" Inside the callstoredprocedure")

	err := ExecuteRawQuery1(tableName, value)
	if err != nil {
		log.Fatalf("Failed to execute stored procedure: %v", err)

	}
	//}
	return 0

}

// function to retrieve the last_update_time for the given plantName and tableName:
func getLastUpdateTime(tableName string) (string, error) {
	// Get the database connection
	db := GetDB()

	// Prepare the SQL query to call the function
	query := "SELECT jh_func_get_last_update_time($1)"

	// Placeholder to store the result
	var lastUpdateTime *time.Time

	// Execute the query
	err := db.QueryRow(query, tableName).Scan(&lastUpdateTime)
	if err != nil {
		return "", fmt.Errorf("failed to execute query: %w", err)
	}
	// Check if the result is NULL
	if lastUpdateTime == nil {
		return "", nil // Return an empty string and no error if the result is NULL
	}

	// Convert the time to string in desired format
	return lastUpdateTime.Format("2006-01-02 15:04:05"), nil
}
