import logging
import json
from fastapi import APIRouter, HTTPException, Depends
from typing import List, Dict, Any
from tenacity import retry, stop_after_attempt, wait_exponential
from ..schemas import SearchRequest, SearchResponse, SearchResultItem, SearchMode
from ..database import db
from ..es_client import es
from ..core.embedder import embedder
from ..redis_cache import cache
from ..core.auth import verify_api_key

logger = logging.getLogger(__name__)
router = APIRouter(dependencies=[Depends(verify_api_key)])

@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=5))
async def keyword_search(query: str, skip: int, top_k: int, sources: List[str] = None) -> List[dict]:
    # We'll search across all active indices just to be safe
    indices = "idx_*"
    if sources:
        indices = ",".join([f"idx_{s}_v1" for s in sources])
        
    es_query = {
        "from": skip,
        "size": top_k,
        "query": {
            "multi_match": {
                "query": query,
                "fields": ["title^2", "body"],
                "fuzziness": "AUTO"
            }
        }
    }
    
    try:
        res = await es.client.search(index=indices, body=es_query)
        hits = res["hits"]["hits"]
        results = []
        for hit in hits:
            source = hit["_source"]
            results.append({
                "doc_id": source.get("doc_id"),
                "external_id": source.get("external_id"),
                "source": source.get("source"),
                "title": source.get("title"),
                "body": source.get("body"),
                "metadata": source.get("metadata", {}),
                "score": hit["_score"]
            })
        return results
    except Exception as e:
        logger.error(json.dumps({"stage": "keyword_search", "error": str(e)}))
        raise e

@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=1, max=5))
async def semantic_search(query_vec: list[float], skip: int, top_k: int, sources: List[str] = None) -> List[dict]:
    vec_str = "[" + ",".join(map(str, query_vec)) + "]"
    
    source_filter = ""
    if sources:
        sources_str = ",".join(f"'{s}'" for s in sources)
        source_filter = f"AND source IN ({sources_str})"
        
    # We use cosine distance here to find the most semantically similar matches
    sql = f"""
        SELECT doc_id, external_id, source, title, body, metadata,
               1 - (embedding <=> $1::vector) AS score
        FROM documents
        WHERE 1=1 {source_filter}
        ORDER BY embedding <=> $1::vector
        LIMIT $2 OFFSET $3
    """
    try:
        async with db.pool.acquire() as conn:
            rows = await conn.fetch(sql, vec_str, top_k, skip)
            
        results = []
        for r in rows:
            results.append({
                "doc_id": str(r["doc_id"]),
                "external_id": r["external_id"],
                "source": r["source"],
                "title": r["title"],
                "body": r["body"],
                "metadata": json.loads(r["metadata"]) if r["metadata"] else {},
                "score": float(r["score"])
            })
        return results
    except Exception as e:
        logger.error(json.dumps({"stage": "semantic_search", "error": str(e)}))
        raise e

def min_max_normalize(results: List[dict]) -> List[dict]:
    if not results:
        return results
    scores = [r["score"] for r in results]
    min_s = min(scores)
    max_s = max(scores)
    
    for r in results:
        if max_s == min_s:
            r["normalized_score"] = 1.0
        else:
            r["normalized_score"] = (r["score"] - min_s) / (max_s - min_s)
    return results

@router.post("/search", response_model=SearchResponse)
async def search(req: SearchRequest):
    cache_version = await cache.get_cache_version()
    cache_key = f"search:v{cache_version}:{req.mode}:{req.query}:{req.skip}:{req.top_k}:{'-'.join(req.source_filters or [])}"
    cached = await cache.get_json(cache_key)
    if cached:
        logger.info(json.dumps({"stage": "search", "cache_hit": True}))
        return cached

    logger.info(json.dumps({"stage": "search", "mode": req.mode, "query": req.query}))
    final_results = []
    
    if req.mode == SearchMode.keyword:
        kw_res = await keyword_search(req.query, req.skip, req.top_k, req.source_filters)
        final_results = [SearchResultItem(**r) for r in kw_res]
        
    elif req.mode == SearchMode.semantic:
        query_vec = embedder.embed_query(req.query)
        sem_res = await semantic_search(query_vec, req.skip, req.top_k, req.source_filters)
        final_results = [SearchResultItem(**r) for r in sem_res]
        
    elif req.mode == SearchMode.hybrid:
        query_vec = embedder.embed_query(req.query)
        kw_res = await keyword_search(req.query, req.skip, req.top_k * 2, req.source_filters)
        sem_res = await semantic_search(query_vec, req.skip, req.top_k * 2, req.source_filters)
        
        # We need to normalize these scores so they're on the same playing field
        kw_norm = min_max_normalize(kw_res)
        sem_norm = min_max_normalize(sem_res)
        
        # Let's blend the scores together, giving a bit more weight to the semantic meaning
        merged = {}
        for r in kw_norm:
            merged[r["doc_id"]] = r
            merged[r["doc_id"]]["hybrid_score"] = r["normalized_score"] * 0.4
            merged[r["doc_id"]]["overlap"] = 1
            
        for r in sem_norm:
            doc_id = r["doc_id"]
            if doc_id in merged:
                merged[doc_id]["hybrid_score"] += r["normalized_score"] * 0.6
                merged[doc_id]["overlap"] += 1
            else:
                merged[doc_id] = r
                merged[doc_id]["hybrid_score"] = r["normalized_score"] * 0.6
                merged[doc_id]["overlap"] = 1
                
        # If a document ranks highly in both keyword and meaning, give it a big boost!
        for doc_id, r in merged.items():
            if r["overlap"] > 1:
                r["hybrid_score"] *= 1.2 # 20% bonus for being in both
                
        # Finally, sort the winners and chop off the rest
        sorted_res = sorted(merged.values(), key=lambda x: x["hybrid_score"], reverse=True)[:req.top_k]
        
        # Package everything up nicely for the user
        final_results = []
        for r in sorted_res:
            r["score"] = r["hybrid_score"]
            final_results.append(SearchResultItem(**r))

    response = {
        "query": req.query,
        "mode": req.mode,
        "total_results": len(final_results),
        "results": [r.model_dump() for r in final_results]
    }
    
    ttl = 10 if len(final_results) == 0 else 300
    await cache.set_json(cache_key, response, ttl=ttl)
    return response
