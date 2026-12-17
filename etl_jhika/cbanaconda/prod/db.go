package main

import (
	"database/sql"
	"fmt"
	"log"

	_ "github.com/lib/pq" // PostgreSQL driver
)

var db *sql.DB

// init initializes the database connection
func init() {
	// Database connection parameters
	const (
		host     = "localhost"     // Change to your DB host
		port     = 5432            // Change to your DB port
		user     = "postgres"      // Change to your DB user
		password = "Nmnv@12021976" // Change to your DB password
		dbname   = "ibg_itachi"    // Change to your DB name
	)

	// Build the connection string
	connStr := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		host, port, user, password, dbname)

	// Open a connection to the database
	var err error
	db, err = sql.Open("postgres", connStr)
	if err != nil {
		log.Fatalf("Failed to connect to the database: %v", err)
	}

	// Test the connection
	err = db.Ping()
	if err != nil {
		log.Fatalf("Failed to ping the database: %v", err)
	}

	log.Println("Database connection established")
}

// GetDB returns the database connection
func GetDB() *sql.DB {
	return db
}
