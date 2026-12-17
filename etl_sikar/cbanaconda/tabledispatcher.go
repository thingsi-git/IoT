package main

import (
	"fmt"
	"log"
)

/*
func CallStoredProcedure(plantname string ,tableName string, value string) (int) {
	fmt.Println(" Inside the callstoredprocedure")
	procedure, exists := GetStoredProcedure(tableName)
	if exists {
		fmt.Printf("Stored Procedure for table '%s': %s\n", tableName, procedure)
	} else {
		fmt.Printf("No stored procedure found for table '%s'\n", tableName)
		return -1
	}
	if tableName == "Recipe_Details"{
		err := ExecuteRawQuery(plantname, tableName, procedure, value)
		if err != nil {
			log.Fatalf("Failed to execute the query: %v", err)
			return -1

		}
	}else if tableName == "Material_Entry"{
		err := ExecuteMaterialStoredProcedure(plantname, tableName, procedure, value)
		if err != nil {
			log.Fatalf("Failed to execute the query: %v", err)
			return -1

		}

	}else if tableName == "EquipmentName"{
		// we willl have to write the complete refresh code here
		err := ExecuteStoredProcedureWithoutDateTime(plantname, tableName, procedure, value)
		if err != nil {
			log.Fatalf("Failed to execute the query: %v", err)
			return -1

		}

	}else{

	//err := ExecuteStoredProcedure(plantname, tableName, procedure, value)
	err := ExecuteRawQuery1(plantname, tableName, procedure, value)
	if err != nil {
		log.Fatalf("Failed to execute stored procedure: %v", err)

	}
	}
	return 0

}
*/

func CallStoredProcedure(tableName string, value string) int {
	fmt.Println(" Inside the callstoredprocedure")

	/*if tableName == "EquipmentName"{
		// we willl have to write the complete refresh code here
		err := ExecuteStoredProcedureWithoutDateTime(plantname, tableName, procedure, value)
		if err != nil {
			log.Fatalf("Failed to execute the query: %v", err)
			return -1

		}

	}else{*/

	//err := ExecuteStoredProcedure(plantname, tableName, procedure, value)
	err := ExecuteRawQuery1(tableName, value)
	if err != nil {
		log.Fatalf("Failed to execute stored procedure: %v", err)

	}
	//}
	return 0

}
