import asyncpg
import os
import json
import logging
import uuid
from datetime import datetime

logger = logging.getLogger(__name__)

DB_URL = os.getenv("DB_URL", "postgresql://khoj_user:khoj_password@localhost:5432/khoj")
if DB_URL.startswith("postgresql+asyncpg://"):
    DB_URL = DB_URL.replace("postgresql+asyncpg://", "postgresql://")

class PostgresRepository:
    def __init__(self):
        self.pool = None

    async def connect(self):
        self.pool = await asyncpg.create_pool(DB_URL, min_size=2, max_size=20)
        logger.info(json.dumps({"stage": "pg_connect", "status": "success", "message": "Connected to PostgreSQL"}))

    async def disconnect(self):
        if self.pool:
            await self.pool.close()
            logger.info(json.dumps({"stage": "pg_disconnect", "status": "success"}))

    async def bulk_insert(self, docs: list[dict], embeddings: list[list[float]]):
        query = """
            INSERT INTO documents 
            (doc_id, external_id, source, title, body, tags, metadata, content_hash, embedding, created_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (external_id, source) DO NOTHING;
        """
        
        records = []
        for doc, emb in zip(docs, embeddings):
            vec_str = "[" + ",".join(map(str, emb)) + "]"
            doc_uuid = uuid.UUID(doc['doc_id'])
            created_dt = datetime.fromisoformat(doc['created_at'].replace('Z', '+00:00'))
            
            records.append((
                doc_uuid,
                doc['external_id'],
                doc['source'],
                doc['title'],
                doc['body'],
                doc['tags'],
                json.dumps(doc['metadata']),
                doc['content_hash'],
                vec_str,
                created_dt
            ))
            
        # Let's wrap this all in a single transaction so it's all-or-nothing
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(query, records)
                
pg_repo = PostgresRepository()
