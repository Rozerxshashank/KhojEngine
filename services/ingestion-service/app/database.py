import asyncpg
import os
import logging
from contextlib import asynccontextmanager

logger = logging.getLogger(__name__)

DB_URL = os.getenv("DB_URL", "postgresql://khoj_user:khoj_password@localhost:5432/khoj")
# Sometimes the connection string has 'asyncpg+' in it, but our driver just wants 'postgresql://', so we'll clean that up
if DB_URL.startswith("postgresql+asyncpg://"):
    DB_URL = DB_URL.replace("postgresql+asyncpg://", "postgresql://")

class Database:
    def __init__(self):
        self.pool = None

    async def connect(self):
        self.pool = await asyncpg.create_pool(DB_URL, min_size=1, max_size=10)
        logger.info("Connected to database.")

    async def disconnect(self):
        if self.pool:
            await self.pool.close()
            logger.info("Disconnected from database.")

db = Database()
