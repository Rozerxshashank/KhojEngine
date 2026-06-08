import asyncpg
import os
import json
import logging

logger = logging.getLogger(__name__)

DB_URL = os.getenv("DB_URL", "postgresql://khoj_user:khoj_password@localhost:5432/khoj")
if DB_URL.startswith("postgresql+asyncpg://"):
    DB_URL = DB_URL.replace("postgresql+asyncpg://", "postgresql://")

class Database:
    def __init__(self):
        self.pool = None

    async def connect(self):
        self.pool = await asyncpg.create_pool(DB_URL, min_size=2, max_size=20)
        logger.info(json.dumps({"stage": "pg_connect", "status": "success", "service": "api-service"}))

    async def disconnect(self):
        if self.pool:
            await self.pool.close()

db = Database()
