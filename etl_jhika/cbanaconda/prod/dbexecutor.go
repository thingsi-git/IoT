package main

import (
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
)

// [07] helper: book keeping for ETL records
func CallUpsertFunction(tableName string, lastUpdateTime string) error {
	db := GetDB()
	query := "SELECT public.jh_func_upsert_all_tbls_last_ts($1, $2)"
	_, err := db.Exec(query, tableName, lastUpdateTime)
	if err != nil {
		return fmt.Errorf("failed to call upsert function: %v", err)
	}
	log.Printf("Upsert operation successful for table_name: %s", tableName)
	return nil
}

// [06] Dynamically update record using primary key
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

// [05] Optional: primary key resolver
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

// [04] Get column names dynamically from PostgreSQL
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

// [03] full load handler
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

// [02] Helper function 2: parse timestamps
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

// [01] Helper Function 1: parse input strings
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

// [00] main function to insert payload data into the table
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
