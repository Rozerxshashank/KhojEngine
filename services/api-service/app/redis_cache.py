import os
import json
import logging
import redis.asyncio as redis

logger = logging.getLogger(__name__)

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

class RedisCache:
    def __init__(self):
        self.redis = redis.from_url(REDIS_URL, decode_responses=True)
        logger.info(json.dumps({"stage": "redis_connect", "status": "success", "service": "api-service"}))

    async def close(self):
        await self.redis.close()
        
    async def get_json(self, key: str):
        val = await self.redis.get(key)
        if val:
            return json.loads(val)
        return None

    async def set_json(self, key: str, value: dict, ttl: int = 300):
        await self.redis.setex(key, ttl, json.dumps(value))

    async def get_cache_version(self) -> str:
        version = await self.redis.get("global_search_cache_version")
        if not version:
            return "1"
        return str(version)

    async def check_rate_limit(self, api_key: str, limit: int = 1000) -> bool:
        import time
        now = time.time()
        window_start = now - 3600
        key = f"rate_limit:{api_key}"
        
        pipeline = self.redis.pipeline()
        pipeline.zremrangebyscore(key, 0, window_start)
        pipeline.zcard(key)
        pipeline.zadd(key, {str(now): now})
        pipeline.expire(key, 3600)
        results = await pipeline.execute()
        
        current_count = results[1]
        if current_count >= limit:
            return False
        return True

cache = RedisCache()
