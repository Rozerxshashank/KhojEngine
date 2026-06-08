from fastapi import FastAPI, HTTPException, BackgroundTasks, Request
from fastapi.responses import JSONResponse
import uuid
import logging
import datetime
import json
import contextvars
from prometheus_fastapi_instrumentator import Instrumentator
from .schemas import BatchIngestRequest, RawKafkaMessage
from .kafka_producer.producer import producer_client
from .database import db

request_id_ctx = contextvars.ContextVar("request_id", default="")

class RequestIdFilter(logging.Filter):
    def filter(self, record):
        record.request_id = request_id_ctx.get()
        return True

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - [Req: %(request_id)s] - %(message)s')
logger = logging.getLogger(__name__)
logger.addFilter(RequestIdFilter())
for handler in logging.root.handlers:
    handler.addFilter(RequestIdFilter())

app = FastAPI(title="Khoj Ingestion Service")

@app.middleware("http")
async def add_request_id(request: Request, call_next):
    req_id = request.headers.get("X-Request-Id", str(uuid.uuid4()))
    request_id_ctx.set(req_id)
    response = await call_next(request)
    response.headers["X-Request-Id"] = req_id
    return response

Instrumentator().instrument(app).expose(app)

@app.on_event("startup")
async def startup():
    await db.connect()

@app.on_event("shutdown")
async def shutdown():
    producer_client.flush()
    await db.disconnect()

@app.get("/health/ready")
async def readiness_check():
    return {"status": "ready", "service": "ingestion-service"}

async def process_batch_background(job_id: str, request: BatchIngestRequest):
    logger.info(json.dumps({"stage": "background_batch_start", "job_id": job_id, "docs": len(request.documents)}))
    processed = 0
    failed = 0
    
    for doc in request.documents:
        try:
            msg = RawKafkaMessage(
                source_type=request.source_type,
                external_id=doc.external_id,
                raw_data=doc.model_dump(),
                ingestion_job_id=job_id
            )
            # By grouping messages this way, we make sure documents from the same source stay in order
            producer_client.produce(
                topic="raw-documents",
                key=request.source_type,
                value=msg.model_dump()
            )
            processed += 1
        except Exception as e:
            logger.error(json.dumps({"stage": "produce_raw", "status": "error", "external_id": doc.external_id, "error": str(e)}))
            failed += 1
            
    producer_client.flush()
    
    # Let's tell the database that this batch is officially queued up
    async with db.pool.acquire() as conn:
        await conn.execute(
            """
            UPDATE ingestion_jobs 
            SET status = $1, processed_docs = $2, failed_docs = $3, completed_at = $4
            WHERE job_id = $5
            """,
            "completed" if failed == 0 else "completed_with_errors",
            processed,
            failed,
            datetime.datetime.now(datetime.timezone.utc),
            uuid.UUID(job_id)
        )
    logger.info(json.dumps({"stage": "background_batch_complete", "job_id": job_id, "processed": processed, "failed": failed}))

@app.post("/internal/batch")
async def ingest_batch(request: BatchIngestRequest, background_tasks: BackgroundTasks):
    job_id = str(uuid.uuid4())
    total_docs = len(request.documents)
    
    logger.info(json.dumps({"stage": "api_receive_batch", "job_id": job_id, "docs": total_docs}))
    
    try:
        async with db.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO ingestion_jobs (job_id, source, status, total_docs)
                VALUES ($1, $2, $3, $4)
                """,
                uuid.UUID(job_id), request.source_type, "running", total_docs
            )
    except Exception as e:
        logger.error(json.dumps({"stage": "db_insert_job", "status": "error", "job_id": job_id, "error": str(e)}))
        raise HTTPException(status_code=500, detail="Database error")
        
    background_tasks.add_task(process_batch_background, job_id, request)
    
    return JSONResponse(status_code=202, content={
        "job_id": job_id,
        "status": "queued",
        "documents_received": total_docs
    })

@app.get("/internal/jobs/{job_id}")
async def get_job_status(job_id: str):
    try:
        parsed_uuid = uuid.UUID(job_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid job_id format")
        
    sql = "SELECT status, total_docs, processed_docs, failed_docs FROM ingestion_jobs WHERE job_id = $1"
    async with db.pool.acquire() as conn:
        row = await conn.fetchrow(sql, parsed_uuid)
        
    if not row:
        raise HTTPException(status_code=404, detail="Job not found")
        
    return {
        "job_id": job_id,
        "status": row["status"],
        "total_docs": row["total_docs"],
        "processed_docs": row["processed_docs"],
        "failed_docs": row["failed_docs"]
    }
