import logging

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

from config import API_KEY
from database import ingest_data

# logging.basicConfig(
#     level=logging.INFO,
#     format="%(asctime)s %(levelname)s %(message)s"
# )

logger = logging.getLogger(__name__)

app = FastAPI()


class SyncRequest(BaseModel):
    table_name: str
    batch_id: str
    records: list


@app.post("/api/v1/sync")
def sync_data(
    request: SyncRequest,
    x_api_key: str = Header(...)
):

    if x_api_key != API_KEY:
        raise HTTPException(
            status_code=401,
            detail="Invalid API Key"
        )

    try:

        logger.info(
            "Batch=%s Table=%s Rows=%d",
            request.batch_id,
            request.table_name,
            len(request.records)
        )

        ingest_data(
            request.table_name,
            request.records
        )

        return {
            "status": "SUCCESS",
            "table": request.table_name,
            "batch_id": request.batch_id,
            "rows_received": len(request.records)
        }

    except ValueError as ex:

        raise HTTPException(
            status_code=400,
            detail=str(ex)
        )

    except Exception:

        logger.exception("Unexpected error")

        raise HTTPException(
            status_code=500,
            detail="Internal Server Error"
        )