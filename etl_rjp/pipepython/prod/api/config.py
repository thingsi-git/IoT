# API_KEY = os.getenv("API_KEY")

CENTRAL_CREDS = {
    "host": "172.16.0.186",
    "database": "ibg_rajpura",
    "user": "postgres",
    "password": "Nmnv@12021976",
    "port": "5432"
}

TABLE_PROC_MAPPING = {
    "batchqtytable1": "sp_upsert_batchqtytable1",
}