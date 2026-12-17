package main

// StaticData holds table names and their corresponding stored procedures
var StaticData = map[string]string{

	// we dont have a stored procedure for the recipe . Because it has more than 100 columns
	//we can have the
	// direct query for recipe
	//plantname ~ table name ~ real table name
	"poultry~StockLog":            "ind_poultry_stocklog",
	"poultry~Run_Time":            "ind_poultry_run_time",
	"poultry~Recipe_Details":      "ind_poultry_recipe_details",
	"poultry~PM_Log_Report":       "ind_poultry_pm_log_report",
	"poultry~Material_Entry":      "ind_poultry_material_entry",
	"poultry~Log_Report":          "ind_poultry_log_report",
	"poultry~EventLog":            "ind_poultry_eventlog",
	"poultry~EquipmentName":       "ind_poultry_equipmentname",
	"poultry~EquipmentHistory":    "ind_poultry_equipmenthistory",
	"poultry~Dispatch_Entry":      "ind_poultry_dispatch_entry",
	"poultry~BGM_C":               "ind_poultry_bgm_c",
	"poultry~BGM_1":               "ind_poultry_bgm_1",
	"poultry~Batch_Report":        "ind_poultry_batch_report",
	"fishfeed~EquipmentHistory":   "ind_ff_equipment_history",
	"fishfeed~Batch_Report":       "ind_ff_batch_report",
	"fishfeed~Material_Entry":     "ind_ff_material_entry",
	"fishfeed~EquipmentName":      "ind_ff_equipment_name",
	"fishfeed~StockLog":           "ind_ff_stock_log",
	"fishfeed~Recipe_Details":     "ind_ff_recipe_details",
	"fishfeed~EventLog":           "ind_ff_event_log",
	"fishfeed~Run_Time":           "ind_ff_run_time",
	"fishfeed~Hour_Log":           "ind_ff_hour_log",
	"fishfeed~BGM_6":              "ind_ff_bgm_6",
	"fishfeed~BGM_C":              "ind_ff_bgm_c",
	"fishfeed~BGM_1":              "ind_ff_bgm_1",
	"fishfeed~BGM_3":              "ind_ff_bgm_3",
	"fishfeed~BGM_4":              "ind_ff_bgm_4",
	"fishfeed~BGM_5":              "ind_ff_bgm_5",
	"shrimpfeed~Batch_Report":     "ind_sf_batch_report",
	"shrimpfeed~Batch_Report_1":   "ind_sf_batch_report_1",
	"shrimpfeed~Calibration":      "ind_sf_calibration",
	"shrimpfeed~EquipmentHistory": "ind_sf_equipment_history",
	"shrimpfeed~EquipmentName":    "ind_sf_equipment_name",
	"shrimpfeed~EventLog":         "ind_sf_event_log",
	"shrimpfeed~Hour_Log":         "ind_sf_hour_log",
	"shrimpfeed~Material_Entry":   "ind_sf_material_entry",
	"shrimpfeed~PM_Temp_Log":      "ind_sf_pm_temp_log",
	"shrimpfeed~Recipe_Details":   "ind_sf_recipe_details",
	"shrimpfeed~Run_Hour":         "ind_sf_run_hour",
	"shrimpfeed~StockLog":         "ind_sf_stock_log",
	"refinery~Batch_Data":         "ind_ref_batch_data",
	"refinery~KWH_LOG":            "ind_ref_kwh_log",
	"refinery~Log_Data":           "ind_ref_log_data",
}
var opcUrl = map[string]string{

	// we dont have a stored procedure for the recipe . Because it has more than 100 columns
	//we can have the
	// direct query for recipe
	//plantname ~ table name ~ real table name
	//"poultry~StockLog" : "ind_poultry_stocklog",
	"indamara": "ind_poultry_run_time",
	//"poultry~Recipe_Details" : "ind_poultry_recipe_details",

}

func GetOpcUrl(plantName string) (string, bool) {
	url, exists := opcUrl[plantName]
	return url, exists
}

// GetStoredProcedure returns the stored procedure name for a given table
func GetStoredProcedure(plantName, tableName string) (string, bool) {
	// Combine plantName and tableName with tilda separator
	key := plantName + "~" + tableName

	// Check if the key exists in StaticData
	procedure, exists := StaticData[key]
	return procedure, exists
}

func GetPlantURLs(plantName string) ([]string, bool) {
	urls, exists := PlantURLs[plantName]
	return urls, exists
}

var PlantURLs = map[string][]string{
	// "N501": {"http://192.168.151.52:8000/ibrecipe", "http://192.168.151.53:8000/ibrecipe"},
	// "N551": {"http://192.168.151.107:8000/ibrecipe", "http://192.168.151.106:8000/ibrecipe"},
	// "N401": {"http://192.168.151.11:8000/ibrecipe", "http://192.168.151.12:8000/ibrecipe"},
	// "N502": {"http://192.168.151.107:8000/ibrecipe", "http://192.168.151.106:8000/ibrecipe"},
	"N501": {"http://10.0.17.200:9000/api/rcp150"},    // IND-FF
	"N551": {"http://10.0.17.200:9000/api/rcp150"},    // IND-SF
	"N401": {"http://10.0.17.200:9000/api/rcp150"},    // IND-PF
	"N502": {"http://10.0.17.200:9000/api/rcp150"},    // IND-SF V1
	"N505": {"http://10.0.9.51:9000/api/rcp150"},      // JHK-FF
	"N416": {"http://192.168.27.21:9000/api/rcp150"},  // MJF-PF
	"N352": {"http://192.168.27.21:9000/api/rcp150"},  // MJF-PF V-1
	"N547": {"http://192.168.27.21:9000/api/rcp150"},  // MJF-PF V-2
	"N411": {"http://192.168.25.49:9000/api/rcp150"},  // RJP-PF
	"N431": {"http://192.168.33.42:9000/api/rcp150"},  // JGP-PF
	"N441": {"http://192.168.46.40:9000/api/rcp150"},  // SIKAR-PF
	"N378": {"http://192.168.46.40:9000/api/rcp150"},  // SIKAR-PF V-1
	"N421": {"http://192.168.29.123:9000/api/rcp150"}, // SIRA-PF-1
	"N423": {"http://192.168.29.123:9000/api/rcp150"}, // SIRA-PF-2
	"N446": {"http://192.168.40.229:9000/api/rcp150"}, // JJP-PF
	"N451": {"http://192.168.38.187:9000/api/rcp150"}, // SIURI-PF
	"N549": {"http://192.168.38.187:9000/api/rcp150"}, // SIURI-PF V-1
	"N354": {"http://192.168.38.187:9000/api/rcp150"}, // SIURI-PF V-2
}
