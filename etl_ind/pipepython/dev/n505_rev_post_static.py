
from typing import Optional, Dict

TABLE_LIST = [
   "batchqty_pb2t",
   "batchqty_pb6t",
   "batchqty_sb2t",
   "batchqty_sb6t",
   "packing_datatable"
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
    "packing_datatable": "sp_insert_packing_datatable"
}

def get_table_schema(table_name):
    return TABLE_SCHEMA.get(table_name)

TABLE_SCHEMA = {
    "jh_bz_batchqty_pb2t": [
        "ts", "batch_no", "batch_count", "recipe_name", "recipe_no", "bin1_lockwt", "bin2_lockwt", "bin3_lockwt",
        "bin4_lockwt", "bin5_lockwt", "bin6_lockwt", "bin7_lockwt", "bin8_lockwt", "bin9_lockwt", "bin10_lockwt",
        "bin11_lockwt", "bin12_lockwt", "bin13_lockwt", "bin14_lockwt", "bin15_lockwt", "bin16_lockwt", "bin17_lockwt",
        "bin18_lockwt", "bin19_lockwt", "bin1_name", "bin2_name", "bin3_name", "bin4_name", "bin5_name", "bin6_name",
        "bin7_name", "bin8_name", "bin9_name", "bin10_name", "bin11_name", "bin12_name", "bin13_name", "bin14_name", 
        "bin15_name", "bin16_name", "bin17_name", "bin18_name", "bin19_name"
    ],
    
    "jh_bz_batchqty_pb6t": [
        "ts", "batch_no", "batch_count", "recipe_name", "recipe_no", "bin1_lockwt", "bin2_lockwt", "bin3_lockwt",
        "bin4_lockwt", "bin5_lockwt", "bin6_lockwt", "bin7_lockwt", "bin8_lockwt", "bin9_lockwt", "bin10_lockwt",
        "bin11_lockwt", "bin12_lockwt", "bin13_lockwt", "bin14_lockwt", "bin15_lockwt", "bin16_lockwt", "bin17_lockwt",
        "bin18_lockwt", "bin19_lockwt", "bin20_lockwt", "bin21_lockwt", "bin22_lockwt", "bin23_lockwt", "bin24_lockwt",
        "bin1_name", "bin2_name", "bin3_name", "bin4_name", "bin5_name", "bin6_name",
        "bin7_name", "bin8_name", "bin9_name", "bin10_name", "bin11_name", "bin12_name", "bin13_name", "bin14_name", 
        "bin15_name", "bin16_name", "bin17_name", "bin18_name", "bin19_name", "bin20_name", "bin21_name", "bin22_name", 
        "bin23_name", "bin24_name"
    ],
    
    "jh_bz_batchqty_sb2t": [
        "ts", "batch_no", "batch_count", "recipe_name", "recipe_no", "bin1_lockwt", "bin2_lockwt", "bin3_lockwt",
        "bin4_lockwt", "bin5_lockwt", "bin6_lockwt", "bin7_lockwt", "bin8_lockwt", "bin9_lockwt",
        "bin1_name", "bin2_name", "bin3_name", "bin4_name", "bin5_name", "bin6_name",
        "bin7_name", "bin8_name", "bin9_name"
    ],
    
    "jh_bz_batchqty_sb6t": [
        "ts", "batch_no", "batch_count", "recipe_name", "recipe_no", "bin1_lockwt", "bin2_lockwt", "bin3_lockwt",
        "bin4_lockwt", "bin5_lockwt", "bin6_lockwt", "bin7_lockwt", "bin8_lockwt", "bin9_lockwt", "bin10_lockwt",
        "bin11_lockwt", "bin12_lockwt", "bin13_lockwt", "bin14_lockwt", "bin15_lockwt",
        "bin1_name", "bin2_name", "bin3_name", "bin4_name", "bin5_name", "bin6_name",
        "bin7_name", "bin8_name", "bin9_name", "bin10_name", "bin11_name", "bin12_name", "bin13_name", "bin14_name", 
        "bin15_name"
    ]
}


def get_dest_tbl(table_name):
    return BZ_TBL.get(table_name)

BZ_TBL: Dict[str, Optional[str]] = {
    "batchqty_pb2t": "jh_bz_batchqty_pb2t",
    # "batchqty_pb6t": "jh_bz_batchqty_pb6t",
    # "batchqty_sb2t": "jh_bz_batchqty_sb2t",
    # "batchqty_sb6t": "jh_bz_batchqty_sb6t",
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
#    "batchqty_pb6t",
#    "batchqty_sb2t",
#    "batchqty_sb6t",
]