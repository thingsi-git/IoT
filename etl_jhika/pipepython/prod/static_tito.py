from typing import Optional, Dict

TABLE_LIST = [
    "pathinfo",
    "tito_details",
    "tito_data",
    "location_info"
]

TABLE_TIMESTAMP: Dict[str, Optional[str]] = {
    "tito_data": "assigntime",
    "tito_details": "ts"
    # "pathinfo": None,
    # "location_info": None
}

def get_ts_col(table: str) -> Optional[str]:
    return TABLE_TIMESTAMP.get(table)

PROC_NAME: Dict[str, Optional[str]] = {
    "pathinfo": "sp_insert_pathinfo",
    "tito_data": "sp_insert_tito_data",
    "tito_details": "sp_insert_tito_details",
    "location_info": "sp_insert_location_info",
}

def get_proc_name(table: str) -> Optional[str]:
    return PROC_NAME.get(table)

TABLE_SCHEMA = {
    "pathinfo": [
        "pathcode", "pathname", "category", "sequence", "locationcode"
    ],
    "tito_data": [
        "gateslipno", "rfid_tag", "pathcode", "active", "vehicletype",
        "inweight", "outweight", "unit", "vehicleno", "drivername",
        "mattype", "assigntime"
    ],
    "tito_details": [
        "gateslip", "rfid_tag", "locationcode", "ts"
    ],
    "location_info": [
        "locationcode", "locationname", "ipaddress",
        "locationtype", "antennano", "readerno"
    ]
}

def get_table_schema(table_name):
    return TABLE_SCHEMA.get(table_name)

CENTRAL_CREDS = {
    "host": "172.16.0.186",
    "database": "ibg_jhika",
    "user": "postgres",
    "password": "Nmnv@12021976",
    "port": "5432"
}

OPC_CREDS = {
    "host": "10.0.9.51",
    "database": "ibg_jhika",
    "user": "postgres",
    "password": "Nmnv@12021977",
    "port": "5432"
}