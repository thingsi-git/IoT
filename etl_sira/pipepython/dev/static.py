
from typing import Optional, Dict

TABLE_LIST = [
   "batchqtytable1",
   "packingtable",
   "runtagtable",
   "energy_tagtable"
]

def get_proc_name(table: str) -> str:
    return PROC_NAME.get(table)

PROC_NAME: Dict[str, Optional[str]] = {
    "batchqtytable1":            "sp_insert_batchqtytable1",
    "packingtable":              "sp_insert_packingtable",
    "runtagtable":               "sp_insert_runtagtable",
    "energy_tagtable":           "sp_insert_energy_tagtable",
    "runfloattable":             "sp_insert_runfloattable",
    "energy_floattable":         "sp_insert_energy_floattable"
    
    
}

def get_table_schema(table_name):
    return TABLE_SCHEMA.get(table_name)

TABLE_SCHEMA = {
    "batchqtytable1": [
        "srcpk", "recipe", "batchno", "silobatchno", "batchstarttime",
        "silono", "matdesc", "val", "binstoptime", "ts", "fgbin", "targetval", "bypass", "matcode"
    ],
    
    "packingtable": [
        "ts", "machinename", "bagno", "targetweight", "cumulativeweight", "recipename", "actualweight",
    ],
    
    "runtagtable": [
        "tagname", "tagindex", "tagtype", "tagdatatype"
    ],
    
    "energy_tagtable": [
        "tagname", "tagindex", "tagtype", "tagdatatype"
    ],
    
    "runfloattable": [
        "ts", "millitm", "tagindex", "val", "status","marker"
    ],
    
    "energy_floattable": [
        "ts", "millitm", "tagindex", "val", "status","marker"
    ]
}


# def get_dest_tbl(table_name):
#     return BZ_TBL.get(table_name)

# BZ_TBL: Dict[str, Optional[str]] = {
#     "batchqty_table1": {
#         "table_name"  : "jh_bz_batchqty_table1",
#         "bins":{
#             'B01': 1, 'B02': 2, 'B03': 3, 'B04': 4, 'B05': 5, 'B06': 6, 'B07': 7,
#             'B08': 8, 'B09': 9, 'B10': 10, 'B11': 11, 'B12': 12, 'B13': 13, 'B14': 14,
#             'B15': 15, 'B16': 16, 'B17': 17, 'A101-1': 18, 'A101-4': 19
#             }
#         }
# }


# def get_batch_line(table_name):
#     return BATCH_LINE.get(table_name)

# BATCH_LINE: Dict[str, Optional[str]] = {
#     "batchqty_table1": "pb2t",
# }

# TRANSFORM_TABLE = [
#    "batchqty_table1",
# ]


CENTRAL_CREDS = {
    "host": "172.16.0.186",
    "database": "ibg_sira",
    "user": "postgres",
    "password": "Nmnv@12021976",
    "port": "5432"
}

OPC_CREDS = {
    "host": "192.168.29.123",
    "database": "ibg_sira",
    "user": "postgres",
    "password": "Nmnv@12021977",
    "port": "5432"
}