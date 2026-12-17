
from typing import Optional, Dict

TABLE_LIST = [
   "batchqty_pb2t",
   "batchqty_sb2t",
   "batchqty_pb6t",
   "batchqty_sb6t",
   "tagtable",
   "run_tagtable",
   "packing_datatable",
   "down_time_details"
]

def get_proc_name(table: str) -> str:
    return PROC_NAME.get(table)

PROC_NAME: Dict[str, Optional[str]] = {
    "batchqty_pb2t": "sp_upsert_batchqty_pb2t",
    "batchqty_pb6t": "sp_upsert_batchqty_pb6t",
    "batchqty_sb2t": "sp_upsert_batchqty_sb2t",
    "batchqty_sb6t": "sp_upsert_batchqty_sb6t",
    "tagtable":"sp_insert_tagtable",
    "run_floattable":"sp_upsert_run_floattable",
    "float_table":"sp_upsert_float_table",
    "run_tagtable":"sp_insert_run_tagtable",
    "packing_datatable": "sp_insert_packing_datatable",
    "down_time_details": "sp_upsert_down_time_details"
}

def get_table_schema(table_name):
    return TABLE_SCHEMA.get(table_name)

TABLE_SCHEMA = {
    "batchqty_pb2t": [
        "srcpk", "recipe", "batchno", "silobatchno", "batchstarttime",
        "silono", "matdesc", "val", "binstoptime", "ts", "fgbin", "targetval", "bypass", "matcode", 
        "verno", "recipecode", "recipename"
    ],
    "batchqty_pb6t": [
        "srcpk", "recipe", "batchno", "silobatchno", "batchstarttime",
        "silono", "matdesc", "val", "binstoptime", "ts", "fgbin", "targetval", "bypass", "matcode",
        "verno", "recipecode", "recipename"
    ],
    "batchqty_sb2t": [
        "srcpk", "recipe", "batchno", "silobatchno", "batchstarttime",
        "silono", "matdesc", "val", "binstoptime", "ts", "fgbin", "targetval", "bypass", "matcode", 
        "verno", "recipecode", "recipename"
    ],
    "batchqty_sb6t": [
        "srcpk", "recipe", "batchno", "silobatchno", "batchstarttime",
        "silono", "matdesc", "val", "binstoptime", "ts", "fgbin", "targetval", "bypass", "matcode",
        "verno", "recipecode", "recipename"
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
    "packing_datatable": [
        "ts", "machinename", "recipename", "target_weight", "actual_weight", "cumulative_weight", "bagno"
    ],
    "down_time_details":[
        "srcpk","equipment_name","equipment_tagno","ts","down_start_time","down_stop_time","down_total_time","down_reason_cat_1","down_reason_cat_2",
		"down_reason_remark","status","sp1","sp2"
    ]
}


def get_dest_tbl(table_name):
    return BZ_TBL.get(table_name)

BZ_TBL: Dict[str, Optional[str]] = {
    "batchqty_pb2t": {
        "table_name"  : "jh_bz_batchqty_pb2t",
        "bins":{
            'B01': 1, 'B02': 2, 'B03': 3, 'B04': 4, 'B05': 5, 'B06': 6, 'B07': 7,
            'B08': 8, 'B09': 9, 'B10': 10, 'B11': 11, 'B12': 12, 'B13': 13, 'B14': 14,
            'B15': 15, 'B16': 16, 'B17': 17, 'A101-1': 18, 'A101-4': 19
            }
        },
    
    "batchqty_pb6t": {
        "table_name": "jh_bz_batchqty_pb6t",
        "bins":{
            'B10': 1, 'B11': 2, 'B12': 3, 'B13': 4, 'B14': 5, 'B15': 6, 'B16': 7, 'B17': 8, 'B18': 9, 'B19': 10,
            'B20': 11, 'B21': 12, 'B22': 13, 'B23': 14, 'B24': 15, 'B25': 16, 'B26': 17, 'B27': 18,  'B28': 19, 'B29': 20,
            'B30': 21, 'B31': 22, 'A101-1': 23, 'A101-4': 24
            }
        },
    
    "batchqty_sb2t": {
        "table_name": "jh_bz_batchqty_sb2t",
        "bins":{
            'SM101-1': 1, 'SM101-2': 2, 'M102-1': 3, 'M102-2': 4, 'M102-3': 5, 'M102-4': 6,
            'MAIN HOPP': 7, 'A101-2': 8, 'A101-3': 9,
            }
        },
    
    "batchqty_sb6t": {
        "table_name": "jh_bz_batchqty_sb6t",
        "bins":{
            "SM201-1": 1, "SM201-2": 2, "SM201-3": 3, "SM201-4": 4, "SM301-1": 5, "SM301-2": 6, "SM301-3": 7, "SM301-4": 8, 
            "M202-1": 9, "M202-2": 10, "M202-3": 11, "M202-4": 12, "MAIN HOPP": 13, "A101-2": 14, "A101-3": 15
            }
        },
}


def get_batch_line(table_name):
    return BATCH_LINE.get(table_name)

BATCH_LINE: Dict[str, Optional[str]] = {
    "batchqty_pb2t": "pb2t",
    "batchqty_pb6t": "pb6t",
    "batchqty_sb2t": "sb2t",
    "batchqty_sb6t": "sb6t",
}

TRANSFORM_TABLE = [
   "batchqty_pb2t",
   "batchqty_pb6t",
   "batchqty_sb2t",
#    "batchqty_sb6t",
]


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