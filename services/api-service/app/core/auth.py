from fastapi import Request, HTTPException, Security
from fastapi.security import APIKeyHeader
from ..database import db
from ..redis_cache import cache
import hashlib
import json
import logging

logger = logging.getLogger(__name__)
api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)

async def verify_api_key(request: Request, api_key: str = Security(api_key_header)):
    if not api_key:
        raise HTTPException(status_code=401, detail="Missing API Key")
        
    hashed_key = hashlib.sha256(api_key.encode()).hexdigest()
    
    sql = "SELECT rate_limit, is_active FROM api_keys WHERE api_key_hash = $1"
    async with db.pool.acquire() as conn:
        row = await conn.fetchrow(sql, hashed_key)
        
    if not row or not row["is_active"]:
        logger.warning(json.dumps({"stage": "auth", "status": "failed", "reason": "invalid_or_inactive_key"}))
        raise HTTPException(status_code=401, detail="Invalid API Key")
        
    rate_limit = row["rate_limit"]
    
    # Let's make sure this user isn't spamming us with too many requests
    is_allowed = await cache.check_rate_limit(hashed_key, rate_limit)
    if not is_allowed:
        logger.warning(json.dumps({"stage": "rate_limit", "status": "exceeded", "key_hash": hashed_key}))
        raise HTTPException(status_code=429, detail="Rate limit exceeded")
        
    request.state.api_key_hash = hashed_key
    return hashed_key
