package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	_ "github.com/lib/pq"
)

type RecipeManualInfo struct {
	ID          int64
	PlantName   string
	RecDate     time.Time
	RecipeName  string
	RecipeCode  string
	ProdVersion string

	Man1Mat sql.NullString
	Man1Tot sql.NullFloat64
	Man2Mat sql.NullString
	Man2Tot sql.NullFloat64
	Man3Mat sql.NullString
	Man3Tot sql.NullFloat64
	Man4Mat sql.NullString
	Man4Tot sql.NullFloat64
	Man5Mat sql.NullString
	Man5Tot sql.NullFloat64
	Man6Mat sql.NullString
	Man6Tot sql.NullFloat64
	Man7Mat sql.NullString
	Man7Tot sql.NullFloat64
	Man8Mat sql.NullString
	Man8Tot sql.NullFloat64
}

func initLogger() {
	const logFileName = "manualrecipe.log"
	const maxLogSizeBytes int64 = 10 * 1024 * 1024 // 10 MB

	if info, err := os.Stat(logFileName); err == nil {
		if info.Size() >= maxLogSizeBytes {
			err := os.Truncate(logFileName, 0)
			if err != nil {
				log.Fatalf("Failed to reset log file: %v", err)
			}
		}
	}

	logFile, err := os.OpenFile(logFileName, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Fatalf("Failed to open log file: %v", err)
	}

	mw := io.MultiWriter(os.Stdout, logFile)
	log.SetOutput(mw)
	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)
}

func main() {
	initLogger()
	ctx := context.Background()
	log.Println("")
	log.Println("******************** Starting recipe manual info sync process ********************")

	// Same PostgreSQL server, different databases.
	dbAConn := "host=localhost port=5432 user=postgres password=Nmnv@12021976 dbname=ibg_itachi sslmode=disable"

	dbMap := map[string]string{
		"N411": "host=localhost port=5432 user=postgres password=Nmnv@12021976 dbname=ibg_rajpura sslmode=disable",
		"N416": "host=localhost port=5432 user=postgres password=Nmnv@12021976 dbname=ibg_muzaffarpur sslmode=disable",
		"N441": "host=localhost port=5432 user=postgres password=Nmnv@12021976 dbname=ibg_sikar sslmode=disable",
		"N431": "host=localhost port=5432 user=postgres password=Nmnv@12021976 dbname=ibg_jgp sslmode=disable",
		"N446": "host=localhost port=5432 user=postgres password=Nmnv@12021976 dbname=ibg_jjp sslmode=disable",
		"N422": "host=localhost port=5432 user=postgres password=Nmnv@12021976 dbname=ibg_sira sslmode=disable",
		"N421": "host=localhost port=5432 user=postgres password=Nmnv@12021976 dbname=ibg_sira_old sslmode=disable",
		// "N505": "host=localhost port=5432 user=postgres password=Nmnv@12021976 dbname=ibg_jhika sslmode=disable",
	}

	//Create source DB connection:
	dbA, err := sql.Open("postgres", dbAConn)
	if err != nil {
		log.Fatal("Failed to connect to source DB: ", err)
	}
	log.Println("Connected to source DB. Starting sync...")
	defer dbA.Close()

	err = dbA.Ping()
	if err != nil {
		log.Fatal("No connection to source DB: ", err)
	}

	// Fetch unsent recipes from the source DB:
	records, err := fetchUnsentRecipes(ctx, dbA)
	if err != nil {
		log.Fatal("Failed to fetch unsent recipes: ", err)
	}

	log.Printf("%d unsent records found", len(records))

	// Process each record and insert into the target DB:
	for _, r := range records {
		// log.Println("In the process record loop")
		// os.Exit(0)
		// Skip Indamara plants and directly mark as sent
		if shouldSkipPlant(r.PlantName) {
			// log.Println("after checking for skip plants")

			err = markAsSent(ctx, dbA, r.ID)
			if err != nil {
				log.Printf("Failed to mark skipped plant as sent. Source ID: %d, Plant: %s, Error: %v",
					r.ID, r.PlantName, err)
				continue
			}

			log.Printf("Skipped plant and marked as sent. Source ID: %d, Plant: %s, Recipe: %s",
				r.ID, r.PlantName, r.RecipeName)
			// os.Exit(0)
			continue
		}

		// Get target DB connection string based on plant name:
		targetConn, ok := dbMap[r.PlantName]
		log.Printf("Processing recipe %s for plant %s", r.RecipeName, r.PlantName)
		if !ok {
			log.Printf("No target DB mapping found for plant: %s", r.PlantName)
			continue
		}

		// Create target DB connection:
		targetDB, err := sql.Open("postgres", targetConn)
		if err != nil {
			log.Printf("Failed opening target DB for plant %s: %v", r.PlantName, err)
			continue
		}

		// Ensure the target DB connection is valid:
		err = targetDB.Ping()
		if err != nil {
			targetDB.Close()
			log.Printf("Target DB connection failed for plant %s: %v", r.PlantName, err)
			continue
		}

		// Insert the recipe into the target DB:
		err = insertRecipe(ctx, targetDB, r)
		log.Printf("Inserted recipe %s for plant %s into target DB", r.RecipeName, r.PlantName)
		targetDB.Close()

		if err != nil {
			log.Printf("Insert failed. Source ID: %d, Plant: %s, Recipe: %s, Error: %v",
				r.ID, r.PlantName, r.RecipeName, err)

			continue
		}

		// Mark the record as sent in the source DB:
		err = markAsSent(ctx, dbA, r.ID)
		log.Printf("Marked record as sent for recipe %s and plant %s", r.RecipeName, r.PlantName)
		// os.Exit(0)
		if err != nil {
			log.Printf("Inserted but failed to update s_flag. Source ID: %d, Error: %v", r.ID, err)
			continue
		}

		log.Printf("Synced successfully. Source ID: %d, Plant: %s, Recipe: %s",
			r.ID, r.PlantName, r.RecipeName)
	}
}

func fetchUnsentRecipes(ctx context.Context, db *sql.DB) ([]RecipeManualInfo, error) {
	query := `
		SELECT
			rid,
			plant_name,
			rec_date,
			recipe_name,
			recipe_code,
			prod_version,
			man1_mat, man1_tot,
			man2_mat, man2_tot,
			man3_mat, man3_tot,
			man4_mat, man4_tot,
			man5_mat, man5_tot,
			man6_mat, man6_tot,
			man7_mat, man7_tot,
			man8_mat, man8_tot
		FROM public.recipe_manual_info
		WHERE COALESCE(s_flag, 0) = 0
	`

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []RecipeManualInfo

	for rows.Next() {
		var r RecipeManualInfo

		err := rows.Scan(
			&r.ID,
			&r.PlantName,
			&r.RecDate,
			&r.RecipeName,
			&r.RecipeCode,
			&r.ProdVersion,
			&r.Man1Mat, &r.Man1Tot,
			&r.Man2Mat, &r.Man2Tot,
			&r.Man3Mat, &r.Man3Tot,
			&r.Man4Mat, &r.Man4Tot,
			&r.Man5Mat, &r.Man5Tot,
			&r.Man6Mat, &r.Man6Tot,
			&r.Man7Mat, &r.Man7Tot,
			&r.Man8Mat, &r.Man8Tot,
		)

		if err != nil {
			return nil, err
		}

		result = append(result, r)
	}

	return result, rows.Err()
}

func insertRecipe(ctx context.Context, db *sql.DB, r RecipeManualInfo) error {
	query := `
		INSERT INTO public.recipe_manual_info (
			plant_name,
			rec_date,
			recipe_name,
			recipe_code,
			prod_version,
			man1_mat, man1_tot,
			man2_mat, man2_tot,
			man3_mat, man3_tot,
			man4_mat, man4_tot,
			man5_mat, man5_tot,
			man6_mat, man6_tot,
			man7_mat, man7_tot,
			man8_mat, man8_tot
		)
		VALUES (
			$1, $2, $3, $4, $5,
			$6, $7,
			$8, $9,
			$10, $11,
			$12, $13,
			$14, $15,
			$16, $17,
			$18, $19,
			$20, $21
		)
	`

	_, err := db.ExecContext(ctx, query,
		r.PlantName,
		r.RecDate,
		r.RecipeName,
		r.RecipeCode,
		r.ProdVersion,

		r.Man1Mat, r.Man1Tot,
		r.Man2Mat, r.Man2Tot,
		r.Man3Mat, r.Man3Tot,
		r.Man4Mat, r.Man4Tot,
		r.Man5Mat, r.Man5Tot,
		r.Man6Mat, r.Man6Tot,
		r.Man7Mat, r.Man7Tot,
		r.Man8Mat, r.Man8Tot,
	)

	if err != nil {
		return fmt.Errorf("insert failed: %w", err)
	}

	return nil
}

func markAsSent(ctx context.Context, db *sql.DB, id int64) error {
	// log.Printf("Marking record as sent. Source ID: %d", id)
	query := `
		UPDATE public.recipe_manual_info
		SET s_flag = 1
		WHERE rid = $1
	`

	_, err := db.ExecContext(ctx, query, id)
	return err
}

func shouldSkipPlant(plantName string) bool {
	skipPlants := map[string]bool{
		"N401": true,
		"N501": true,
		"N551": true,
		"N502": true,
	}
	// log.Printf("Checking if plant %s should be skipped", plantName)
	// log.Printf("Skip plants map: %v", skipPlants[plantName])
	return skipPlants[plantName]
}
