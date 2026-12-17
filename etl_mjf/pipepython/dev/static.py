
from typing import Optional, Dict

TABLE_LIST = [
   "batchqty_table1",
#    "packing_table",
#    "tagtable",
#    "run_tagtable",
   
]

def get_proc_name(table: str) -> str:
    return PROC_NAME.get(table)

PROC_NAME: Dict[str, Optional[str]] = {
    "batchqty_table1": "sp_upsert_batchqty_table1",
    "tagtable":"sp_insert_tagtable",
    "run_floattable":"sp_upsert_run_floattable",
    "float_table":"sp_upsert_float_table",
    "run_tagtable":"sp_insert_run_tagtable",
    "packing_table": "sp_insert_packing_table"
}

def get_table_schema(table_name):
    return TABLE_SCHEMA.get(table_name)

TABLE_SCHEMA = {
    "batchqty_table1": [
        "srcpk", "recipe", "batchno", "silobatchno", "batchstarttime",
        "silono", "matdesc", "val", "binstoptime", "ts", "fgbin", "targetval", "bypass", "matcode"
    ],
    "tagtable": [
        "tagname", "tagindex", "tagtype", "tagdatatype"
    ],
    "run_floattable": [
        "ts", "millitm", "tagindex", "val", "status","marker"
    ],
    "float_table": [
        "ts", "millitm", "tagindex", "val", "status","marker"
    ],
    "run_tagtable": [
        "tagname", "tagindex", "tagtype", "tagdatatype"
    ],
    "packing_table": [
        "ts", "machinename", "bagno", "target_weight", "cumulative_weight", "recipename", "actual_weight",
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


# CENTRAL_CREDS = {
#     "host": "172.16.0.186",
#     "database": "ibg_muzaffarpur",
#     "user": "postgres",
#     "password": "Nmnv@12021976",
#     "port": "5432"
# }

# OPC_CREDS = {
#     "host": "192.168.27.21",
#     "database": "ibg_muzaffarpur",
#     "user": "postgres",
#     "password": "Nmnv@12021977",
#     "port": "5432"
# }



CENTRAL_CREDS = {
    "host": "172.16.0.186",
    "database": "ibg_muzaffarpur",
    "user": "postgres",
    "password": "Nmnv@12021976",
    "port": "5432"
}

OPC_CREDS = {
    "host": "192.168.27.21",
    "database": "ibg_mjf",
    "user": "postgres",
    "password": "Nmnv@12021977",
    "port": "5432"
}