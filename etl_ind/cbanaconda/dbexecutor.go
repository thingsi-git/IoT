package main

import (
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
)

// getLastUpdateTime retrieves the last_update_time for the given plantName and tableName.
func getLastUpdateTime(tableName string) (string, error) {
	// Get the database connection
	db := GetDB()

	// Prepare the SQL query to call the function
	query := "SELECT get_last_update_time($1)"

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

	// Convert the time to string in desired format
	//return lastUpdateTime.Format("2006-01-02 15:04:05"), nil
}

func CallUpsertFunction(tableName string, lastUpdateTime string) error {
	db := GetDB()
	query := "SELECT public.upsert_all_static_plant_update_data($1, $2)"
	_, err := db.Exec(query, tableName, lastUpdateTime)
	if err != nil {
		return fmt.Errorf("failed to call upsert function: %v", err)
	}
	log.Printf("Upsert operation successful for table_name: %s", tableName)
	return nil
}
func parseListInput3(input string) ([]interface{}, error) {
	input = strings.Trim(input, "[]")
	parts := strings.Split(input, ",")

	args := make([]interface{}, len(parts))
	for i, part := range parts {
		part = strings.TrimSpace(part)

		// Handle NULL or None as nil
		if part == "None" || part == "NULL" {
			args[i] = nil
			continue
		}

		// Remove surrounding quotes ONLY if both sides match
		if (strings.HasPrefix(part, "'") && strings.HasSuffix(part, "'")) ||
			(strings.HasPrefix(part, "\"") && strings.HasSuffix(part, "\"")) {
			part = part[1 : len(part)-1]
		}

		// Try parsing float
		if strings.Contains(part, ".") {
			if val, err := strconv.ParseFloat(part, 64); err == nil {
				args[i] = val
				continue
			}
		}

		// Try parsing int
		if val, err := strconv.Atoi(part); err == nil {
			args[i] = val
			continue
		}

		// Preserve strings as-is (including leading `(`)
		args[i] = part
	}
	return args, nil
}

func parseInput(input string) ([]interface{}, error) {
	// Step 1: Trim outer brackets
	input = strings.Trim(input, "[]")

	// Step 2: Split the string by commas
	parts := strings.Split(input, ",")

	// Step 3: Parse each part into appropriate types
	args := make([]interface{}, 0, len(parts))
	for i, part := range parts {
		part = strings.TrimSpace(part)

		switch {
		case i == 0:
			// Parse the first argument as a timestamp
			parsedTime, err := time.Parse("2006-01-02 15:04:05", part)
			if err != nil {
				return nil, fmt.Errorf("failed to parse timestamp: %v", err)
			}
			args = append(args, parsedTime)

		case strings.HasPrefix(part, "'") && strings.HasSuffix(part, "'"):
			// Treat as a string, removing surrounding quotes
			args = append(args, strings.Trim(part, "'"))

		case strings.Contains(part, "."):
			// Treat as a float
			floatValue, err := strconv.ParseFloat(part, 64)
			if err != nil {
				return nil, fmt.Errorf("failed to parse float: %v", err)
			}
			args = append(args, floatValue)

		default:
			// Treat as an integer if possible
			intValue, err := strconv.Atoi(part)
			if err != nil {
				return nil, fmt.Errorf("failed to parse integer: %v", err)
			}
			args = append(args, intValue)
		}
	}

	return args, nil
}

/*
func parseInput(input string) ([]interface{}, error) {
	// Trim parentheses at the start and end
	input = strings.Trim(input, "()")

	parts := []string{}
	current := ""
	parenNesting := 0 // Tracks parentheses nesting
	bracketNesting := 0 // Tracks bracket nesting

	for _, char := range input {
		switch char {
		case '(':
			parenNesting++
		case ')':
			parenNesting--
		case '[':
			bracketNesting++
		case ']':
			bracketNesting--
		case ',':
			// Only split at commas if not inside parentheses or brackets
			if parenNesting == 0 && bracketNesting == 0 {
				parts = append(parts, strings.TrimSpace(current))
				current = ""
				continue
			}
		}
		current += string(char)
	}

	// Add the last part
	if current != "" {
		parts = append(parts, strings.TrimSpace(current))
	}

	args := make([]interface{}, 0, len(parts))
	for _, part := range parts {
		if strings.HasPrefix(part, "datetime.datetime(") {
			// Handle datetime.datetime(...)
			dateTimeParts := strings.TrimPrefix(part, "datetime.datetime(")
			dateTimeParts = strings.TrimSuffix(dateTimeParts, ")")
			dateTimeParts = strings.ReplaceAll(dateTimeParts, " ", "") // Remove spaces

			var year, month, day, hour, minute int
			_, err := fmt.Sscanf(dateTimeParts, "%d,%d,%d,%d,%d", &year, &month, &day, &hour, &minute)
			if err != nil {
				return nil, fmt.Errorf("failed to parse datetime: %v", err)
			}
			args = append(args, time.Date(year, time.Month(month), day, hour, minute, 0, 0, time.Local))

		} else if strings.HasPrefix(part, "Decimal(") {
			// Handle Decimal(...)
			part = strings.TrimPrefix(part, "Decimal(")
			part = strings.TrimSuffix(part, ")")
			part = strings.Trim(part, "'")

			if part == "" {
				args = append(args, 0.0) // Default for empty Decimal
			} else {
				numericValue, err := strconv.ParseFloat(part, 64)
				if err != nil {
					return nil, fmt.Errorf("failed to parse numeric value: %v", err)
				}
				args = append(args, numericValue)
			}

		} else if part == "None" {
			// Handle None as nil
			args = append(args, nil)

		} else {
			// Treat as a string
			part = strings.Trim(part, "'") // Remove surrounding quotes if present
			args = append(args, part)
		}
	}

	return args, nil
}
*/

func CheckHeartbeat(plantName, instanceID string) (int, error) {
	var result int

	// Prepare the query to call the stored function
	query := "SELECT public.check_heartbeat($1, $2)"

	// Execute the query and scan the result
	err := db.QueryRow(query, plantName, instanceID).Scan(&result)
	if err != nil {
		return 0, fmt.Errorf("failed to call check_heartbeat: %v", err)
	}

	return result, nil
}
func CallUpsertPlantHeartbeat(plantName string, instanceID string, version string, instanceRole int, status int) error {
	db := GetDB()
	query := "CALL public.sp_upsert_plant_heartbeat($1, $2, $3, $4, $5, $6)"
	updatedDate := time.Now().Format("2006-01-02 15:04:05")
	_, err := db.Exec(query, plantName, instanceID, version, instanceRole, status, updatedDate)
	if err != nil {
		return fmt.Errorf("failed to call stored procedure sp_upsert_plant_heartbeat: %v", err)
	}
	log.Printf("Stored procedure sp_upsert_plant_heartbeat executed successfully for plantName: %s, instanceID: %s", plantName, instanceID)
	return nil
}

// ExecuteStoredProcedure executes a stored procedure with the given parameters
func ExecuteStoredProcedure(plantname string, tablename string, procName string, input string) error {
	var args []interface{}
	var err error
	fmt.Println("Input string is :", input)

	args, err = parseInput(input)
	if err != nil {
		log.Printf("Error parsing input: %v", err)

		return err
	}

	fmt.Println(args)
	var lastUpdateTime string
	if len(args) > 0 {
		if timestamp, ok := args[0].(time.Time); ok {
			// Convert `time.Time` to string for the upsert function
			lastUpdateTime = timestamp.Format("2006-01-02 15:04:05")
		} else {
			log.Printf("First argument is not a valid timestamp: %v", args[0])
			return fmt.Errorf("invalid timestamp argument")
		}
	} else {
		log.Printf("No arguments provided in the input")
		return fmt.Errorf("missing arguments in input")
	}
	query := "CALL " + procName + "("
	for i := range args {
		if i > 0 {
			query += ", "
		}
		query += fmt.Sprintf("$%d", i+1) // Correct placeholder formatting
	}
	query += ")"
	db := GetDB()
	_, err = db.Exec(query, args...)
	if err != nil {
		log.Printf("Error executing stored procedure %s: %v", procName, err)
		return err
	}

	log.Printf("Stored procedure %s executed successfully!", procName)
	err = CallUpsertFunction(tablename, lastUpdateTime)
	if err != nil {
		log.Printf("Error calling upsert function: %v", err)
		return err
	}
	return nil
}
func ExecuteStoredProcedureWithoutDateTime(plantname string, tablename string, procName string, input string) error {
	var args []interface{}
	var err error

	args, err = parseInput(input)
	if err != nil {
		log.Printf("Error parsing input: %v", err)

		return err
	}

	fmt.Println(args)

	query := "CALL " + procName + "("
	for i := range args {
		if i > 0 {
			query += ", "
		}
		query += fmt.Sprintf("$%d", i+1) // Correct placeholder formatting
	}
	query += ")"
	db := GetDB()
	_, err = db.Exec(query, args...)
	if err != nil {
		log.Printf("Error executing stored procedure %s: %v", procName, err)
		return err
	}

	log.Printf("Stored procedure %s executed successfully!", procName)

	return nil
}

func ExecuteRawQuery(plantname string, tablename string, pgtable string, input string) error {

	args, err1 := parseInput(input)
	if err1 != nil {
		log.Printf("Error parsing input: %v", err1)
		return err1
	}
	fmt.Println(args)
	var lastUpdateTime string
	if len(args) > 0 {
		if timestamp, ok := args[0].(time.Time); ok {
			// Convert `time.Time` to string for the upsert function
			lastUpdateTime = timestamp.Format("2006-01-02 15:04:05")
		} else {
			log.Printf("First argument is not a valid timestamp: %v", args[0])
			return fmt.Errorf("invalid timestamp argument")
		}
	} else {
		log.Printf("No arguments provided in the input")
		return fmt.Errorf("missing arguments in input")
	}
	placeholders := make([]string, len(args))
	for i := range args {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}
	query := fmt.Sprintf(
		"INSERT INTO %s VALUES (%s)",
		pgtable,                          // Table name
		strings.Join(placeholders, ", "), // Placeholder values joined with commas
	)
	db := GetDB()
	_, err := db.Exec(query, args...)
	if err != nil {
		if pqErr, ok := err.(*pq.Error); ok {
			if pqErr.Code == "23505" {
				// Duplicate key error
				log.Printf("Duplicate key error for table %s: %s", pgtable, pqErr.Message)
				// Log and continue without halting execution
			} else {
				// Handle other PostgreSQL errors
				log.Printf("PostgreSQL error for table %s: %v", pgtable, pqErr)
				return pqErr
			}
		} else {
			// Handle non-PostgreSQL errors
			log.Printf("Error executing query %s: %v", pgtable, err)
			return err
		}
	} else {
		log.Printf("Query %s executed successfully!", pgtable)
	}
	err = CallUpsertFunction(tablename, lastUpdateTime)
	if err != nil {
		log.Printf("Error calling upsert function: %v", err)
		return err
	}
	return nil

}

/*

func ExecuteRawQuery1(pgtable string, input string) error {
	// Step 1: Parse the input string into arguments
	args, err := parseListInput(input)
	if err != nil {
		log.Printf("Error parsing input: %v", err)
		return fmt.Errorf("failed to parse input: %w", err)
	}

	log.Printf("Parsed arguments: %v", args)

	// Step 2: Extract the first argument as the timestamp (if applicable)
	var lastUpdateTime string
	var timestampFound bool

	// Check if the first or last element is a timestamp
	if len(args) > 0 {
		// Check if the first element is a timestamp
		if timestamp, err := parseTimestampElement(args[0]); err == nil {
			lastUpdateTime = timestamp
			timestampFound = true
			args[0] = lastUpdateTime // Replace the string with the parsed timestamp
		} else if timestamp, err := parseTimestampElement(args[len(args)-1]); err == nil {
			// Check if the last element is a timestamp
			lastUpdateTime = timestamp
			timestampFound = true
			args[len(args)-1] = lastUpdateTime // Replace the string with the parsed timestamp
		}
	}

	// If no timestamp is found, delete the table and reload data
	if !timestampFound {
		log.Printf("No timestamp found in the input. Triggering full reload.")
		err := handleTableReload(pgtable)
		if err != nil {
			log.Printf("Error during table reload: %v", err)
			return fmt.Errorf("failed to reload table: %w", err)
		}

	}

	// Step 3: Construct the query dynamically
	placeholders := make([]string, len(args))
	for i := range args {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}

	query := fmt.Sprintf(
		"INSERT INTO %s VALUES (%s)",
		pgtable,                        // Table name
		strings.Join(placeholders, ", "), // Placeholder values joined with commas
	)

	// Step 4: Execute the query
	db := GetDB()
	_, err = db.Exec(query, args...)
	if err != nil {
		// Check for PostgreSQL-specific errors
		if pqErr, ok := err.(*pq.Error); ok {
			switch pqErr.Code {
			case "23505":
				// Handle duplicate key error (constraint violation)
				pkey := ""
				if (pgtable == "ind_poultry_batch_report" || pgtable == "ind_ff_batch_report" || pgtable == "ind_ref_batch_data" )
				{
						pkey = "batchno"
				}
				else if (pgtable == "ind_sf_batch_report"){
					pkey = "batch_no"

				}
				if pkey != ""{
					res := callUpdateRecord()
				}

				log.Printf("Duplicate key error for table %s: %s", pgtable, pqErr.Message)
				// Continue without halting execution
			default:
				// Handle other PostgreSQL errors
				log.Printf("PostgreSQL error for table %s: %v", pgtable, pqErr)
				return pqErr
			}
		} else {
			// Handle non-PostgreSQL errors
			log.Printf("Error executing query for table %s: %v", pgtable, err)
			return fmt.Errorf("failed to execute query: %w", err)
		}
	} else {
		log.Printf("Query executed successfully for table %s", pgtable)
	}
	if timestampFound {
		// Step 5: Call the upsert function to update metadata or other necessary data
		err = CallUpsertFunction(pgtable, lastUpdateTime)
		if err != nil {
			log.Printf("Error calling upsert function: %v", err)
			return fmt.Errorf("failed to call upsert function: %w", err)
		}
	}

	return nil
}*/
// 4. Final ExecuteRawQuery1 with insert-or-update logic
func ExecuteRawQuery1(pgtable string, input string) error {
	args, err := parseListInput3(input)
	if err != nil {
		log.Printf("Error parsing input: %v", err)
		return fmt.Errorf("failed to parse input: %w", err)
	}

	log.Printf("Parsed arguments: %v", args)

	var lastUpdateTime string
	var timestampFound bool

	if len(args) > 0 {
		if timestamp, err := parseTimestampElement(args[0]); err == nil {
			lastUpdateTime = timestamp
			timestampFound = true
			args[0] = lastUpdateTime
		} else if timestamp, err := parseTimestampElement(args[len(args)-1]); err == nil {
			lastUpdateTime = timestamp
			timestampFound = true
			args[len(args)-1] = lastUpdateTime
		}
	}

	if !timestampFound {
		log.Printf("No timestamp found in the input. Triggering full reload.")
		if err := handleTableReload(pgtable); err != nil {
			log.Printf("Error during table reload: %v", err)
			return fmt.Errorf("failed to reload table: %w", err)
		}
	}

	placeholders := make([]string, len(args))
	for i := range args {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}

	query := fmt.Sprintf("INSERT INTO %s VALUES (%s)", pgtable, strings.Join(placeholders, ", "))
	db := GetDB()
	_, err = db.Exec(query, args...)
	if err != nil {
		if pqErr, ok := err.(*pq.Error); ok {
			switch pqErr.Code {
			case "23505":
				columns, colErr := getColumnsForTableDynamic(pgtable)
				if colErr != nil {
					log.Printf("Failed to fetch columns dynamically: %v", colErr)
					return colErr
				}
				pkey := getPrimaryKey(pgtable)
				if pkey != "" && len(columns) == len(args) {
					log.Printf("Duplicate detected, attempting update for %s", pgtable)
					if err := UpdateRecord(pgtable, columns, args, pkey); err != nil {
						log.Printf("Update failed: %v", err)
						return err
					}
				}
			default:
				log.Printf("PostgreSQL error for table %s: %v", pgtable, pqErr)
				return pqErr
			}
		} else {
			log.Printf("Error executing query for table %s: %v", pgtable, err)
			return fmt.Errorf("failed to execute query: %w", err)
		}
	} else {
		log.Printf("Query executed successfully for table %s", pgtable)
	}

	if timestampFound {
		if err := CallUpsertFunction(pgtable, lastUpdateTime); err != nil {
			log.Printf("Error calling upsert function: %v", err)
			return fmt.Errorf("failed to call upsert function: %w", err)
		}
	}

	return nil
}
func handleTableReload(tablename string) error {
	// Add logic to delete the table and reload data
	log.Println("Deleting table and reloading data...")
	// Example: Execute a delete query and repopulate data
	db := GetDB()
	if db == nil {
		log.Println("Database connection is not initialized.")
		return fmt.Errorf("database connection is not available")
	}

	// Prepare the delete query
	deleteQuery := fmt.Sprintf("DELETE FROM %s", tablename)

	// Execute the delete query
	_, err := db.Exec(deleteQuery)
	if err != nil {
		log.Printf("Error deleting data from table %s: %v", tablename, err)
		return fmt.Errorf("failed to delete data from table %s: %w", tablename, err)
	}

	log.Printf("All records deleted from table: %s", tablename)
	return nil
}
func parseTimestampElement(element interface{}) (string, error) {
	// Check if the element is a string
	if timestamp, ok := element.(string); ok {
		// Attempt to parse the string as a timestamp
		parsedTime, err := time.Parse("2006-01-02 15:04:05", timestamp)
		if err != nil {
			// Return an error if parsing fails
			log.Printf("Error parsing timestamp: %v", err)
			return "", fmt.Errorf("invalid timestamp format: %w", err)
		}
		// Return the formatted timestamp
		return parsedTime.Format("2006-01-02 15:04:05"), nil
	}
	// If not a string, return an error
	return "", fmt.Errorf("element is not a valid timestamp string")
}

// Helper function to parse input string
func parseListInput(input string) ([]interface{}, error) {
	// Remove the outer brackets
	input = strings.Trim(input, "[]")

	// Split by commas
	parts := strings.Split(input, ",")

	// Parse each part
	args := make([]interface{}, len(parts))
	for i, part := range parts {
		part = strings.TrimSpace(part)

		// Handle NULL or None as nil
		if part == "None" || part == "NULL" {
			args[i] = nil
			continue
		}

		// Check for string values
		if strings.HasPrefix(part, "'") && strings.HasSuffix(part, "'") {
			args[i] = strings.Trim(part, "'")
			continue
		}

		// Check for float values
		if strings.Contains(part, ".") {
			if val, err := strconv.ParseFloat(part, 64); err == nil {
				args[i] = val
				continue
			}
		}

		// Check for integer values
		if val, err := strconv.Atoi(part); err == nil {
			args[i] = val
			continue
		}

		// Default to treating it as a string
		args[i] = part
	}

	return args, nil
}

// 1. Get column names dynamically from PostgreSQL
func getColumnsForTableDynamic(tableName string) ([]string, error) {
	query := `
		SELECT column_name
		FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = $1
		ORDER BY ordinal_position;
	`

	db := GetDB()
	rows, err := db.Query(query, tableName)
	if err != nil {
		return nil, fmt.Errorf("error querying column names: %w", err)
	}
	defer rows.Close()

	var columns []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, fmt.Errorf("error scanning column: %w", err)
		}
		columns = append(columns, col)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("row iteration error: %w", err)
	}

	return columns, nil
}

// 2. Dynamically update record using primary key
func UpdateRecord(table string, columns []string, args []any, pkey string) error {
	var setParts []string
	var values []any

	// Primary key value is always at index 1
	pkeyValue := args[1]

	// Build SET clause excluding pkey (index 1)
	for i := 0; i < len(columns); i++ {
		if i == 1 { // skip pkey
			continue
		}
		setParts = append(setParts, fmt.Sprintf("%s = $%d", columns[i], len(values)+1))
		values = append(values, args[i])
	}

	// Add WHERE clause with pkey = last placeholder
	whereClause := fmt.Sprintf("%s = $%d", pkey, len(values)+1)
	values = append(values, pkeyValue)

	query := fmt.Sprintf("UPDATE %s SET %s WHERE %s", table, strings.Join(setParts, ", "), whereClause)
	log.Printf("Executing update query: %s with values %v", query, values)

	db := GetDB()
	_, err := db.Exec(query, values...)
	return err
}

// 3. Optional: primary key resolver
func getPrimaryKey(table string) string {
	switch table {
	case "ind_poultry_batch_report", "ind_sf_batch_report", "ind_ref_batch_data":
		return "batchno"
	case "ind_ff_batch_report":
		return "batch_no"
	default:
		return ""
	}
}
