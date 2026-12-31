
from typing import Optional, Dict

TABLE_LIST = [
#    "batchqtytable1",
#    "packingtable",
#    "runtagtable",
#    "energy_tagtable",
#    "totalizer_tagtable",
   
]

def get_proc_name(table: str) -> str:
    return PROC_NAME.get(table)

PROC_NAME: Dict[str, Optional[str]] = {
    # "batchqtytable1":            "sp_upsert_batchqtytable1",
    "runfloattable":             "sp_upsert_runfloattable",
    # "energy_floattable":         "sp_upsert_energy_floattable",
    "temp_floattable":             "sp_upsert_temp_floattable",
    # "totalizer_floattable":      "sp_upsert_totalizer_floattable",
    # "runtagtable":               "sp_insert_runtagtable",
    # "energy_tagtable":           "sp_insert_energy_tagtable",
#     "totalizer_tagtable":        "sp_insert_totalizer_tagtable",
#     "packingtable":              "sp_insert_packingtable"
}

def get_table_schema(table_name):
    return TABLE_SCHEMA.get(table_name)

TABLE_SCHEMA = {
    # "batchqtytable1": [
    #     "srcpk", "recipe", "batchno", "silobatchno", "batchstarttime",
    #     "silono", "matdesc", "val", "binstoptime", "ts", "fgbin", "targetval", "bypass", "matcode"
    # ],
    # "runtagtable": [
    #     "tagname", "tagindex", "tagtype", "tagdatatype"
    # ],
    "runfloattable": [
        "ts", "millitm", "tagindex", "val", "status","marker"
    ],
    # "energy_tagtable": [
    #     "tagname", "tagindex", "tagtype", "tagdatatype"
    #  ],
    # "energy_floattable": [
    #     "ts", "millitm", "tagindex", "val", "status","marker"
    # ],
    "temp_floattable": [
        "ts", "millitm", "tagindex", "val", "status","marker"
    ],
    # "totalizer_tagtable": [
    #     "tagname", "tagindex", "tagtype", "tagdatatype"
    # ],
    # "totalizer_floattable": [
    #     "ts", "millitm", "tagindex", "val", "status","marker"
    # ],
    # "packingtable": [
    #     "ts", "machinename", "bagno", "targetweight", "cumulativeweight", "recipename", "actualweight",
    # ]

}


CENTRAL_CREDS = {
    "host": "172.16.0.186",
    "database": "ibg_sikar",
    "user": "postgres",
    "password": "Nmnv@12021976",
    "port": "5432"
}

OPC_CREDS = {
    "host": "192.168.46.40",
    "database": "ibg_sikar",
    "user": "postgres",
    "password": "Nmnv@12021977",
    "port": "5432"
}