import logging
import json
import uuid
import contextvars
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from prometheus_fastapi_instrumentator import Instrumentator
from fastapi.staticfiles import StaticFiles

from .database import db
from .es_client import es
from .redis_cache import cache
from .routers import search, recommend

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

app = FastAPI(title="Khoj API Service", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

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
    logger.info(json.dumps({"stage": "startup", "status": "started"}))
    await db.connect()
    # Our database clients will connect automatically in the background, but it's always good to have the option to double-check!

@app.on_event("shutdown")
async def shutdown():
    logger.info(json.dumps({"stage": "shutdown", "status": "started"}))
    await db.disconnect()
    await es.close()
    await cache.close()

app.include_router(search.router, prefix="/api/v1", tags=["Search"])
app.include_router(recommend.router, prefix="/api/v1", tags=["Recommend"])

@app.get("/health")
async def health_check():
    return {"status": "ok", "service": "api-service"}

@app.get("/health/ready")
async def readiness_check():
    # This is where we'd add health checks for our databases if we wanted to get fancy
    return {"status": "ready", "service": "api-service"}

app.mount("/", StaticFiles(directory="/app/app/static", html=True), name="static")

