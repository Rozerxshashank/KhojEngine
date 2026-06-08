import logging
import json
import numpy as np
from fastapi import APIRouter, HTTPException, Depends
from typing import List
from ..schemas import RecommendItemRequest, RecommendContextRequest, SearchResultItem
from ..database import db
from ..core.embedder import embedder
from ..redis_cache import cache
from ..core.auth import verify_api_key

logger = logging.getLogger(__name__)
router = APIRouter(dependencies=[Depends(verify_api_key)])

def compute_mmr(query_embedding: np.ndarray, doc_embeddings: List[np.ndarray], lambda_param: float = 0.5, top_k: int = 10) -> List[int]:
    """
    Compute Maximal Marginal Relevance (MMR) for diversity.
    Returns the indices of the selected documents.
    """
    if not doc_embeddings:
        return []
        
    doc_embeddings_tensor = np.array(doc_embeddings)
    # Let's figure out how similar the documents are to what the user actually asked for
    sim_to_query = np.dot(doc_embeddings_tensor, query_embedding) / (np.linalg.norm(doc_embeddings_tensor, axis=1) * np.linalg.norm(query_embedding))
    
    # We also need to see how similar the documents are to each other to avoid showing repeats
    sim_matrix = np.dot(doc_embeddings_tensor, doc_embeddings_tensor.T) / np.outer(np.linalg.norm(doc_embeddings_tensor, axis=1), np.linalg.norm(doc_embeddings_tensor, axis=1))
    
    selected_indices = []
    unselected_indices = list(range(len(doc_embeddings)))
    
    for _ in range(min(top_k, len(doc_embeddings))):
        if not selected_indices:
            # The top spot always goes to the absolute best match
            mmr_scores = sim_to_query[unselected_indices]
            best_idx = unselected_indices[np.argmax(mmr_scores)]
        else:
            # For the rest, we want a good mix of relevance and variety
            rel_scores = sim_to_query[unselected_indices]
            # Let's check how much this new document overlaps with the ones we've already picked
            sim_to_selected = np.max(sim_matrix[np.ix_(unselected_indices, selected_indices)], axis=1)
            mmr_scores = lambda_param * rel_scores - (1 - lambda_param) * sim_to_selected
            best_idx = unselected_indices[np.argmax(mmr_scores)]
            
        selected_indices.append(best_idx)
        unselected_indices.remove(best_idx)
        
    return selected_indices

async def fetch_vector_by_doc_id(doc_id: str) -> list[float]:
    # Let's grab the numerical vector for this document straight from the database
    sql = "SELECT embedding::text FROM documents WHERE doc_id = $1::uuid LIMIT 1"
    async with db.pool.acquire() as conn:
        row = await conn.fetchrow(sql, doc_id)
        if not row:
            return None
        # Postgres gives us the vector as a text string, so we'll parse it back into a list
        vec_str = row["embedding"].strip("[]")
        return [float(x) for x in vec_str.split(",")]

async def get_candidates(query_vec: list[float], top_k: int, sources: List[str] = None) -> List[dict]:
    # We'll grab a larger pool of candidates first so we have enough variety to choose from
    vec_str = "[" + ",".join(map(str, query_vec)) + "]"
    
    source_filter = ""
    if sources:
        sources_str = ",".join(f"'{s}'" for s in sources)
        source_filter = f"AND source IN ({sources_str})"
        
    sql = f"""
        SELECT doc_id, external_id, source, title, body, metadata, embedding::text,
               1 - (embedding <=> $1::vector) AS score
        FROM documents
        WHERE 1=1 {source_filter}
        ORDER BY embedding <=> $1::vector
        LIMIT $2
    """
    async with db.pool.acquire() as conn:
        rows = await conn.fetch(sql, vec_str, top_k * 3)
        
    results = []
    for r in rows:
        vec = [float(x) for x in r["embedding"].strip("[]").split(",")]
        results.append({
            "doc_id": str(r["doc_id"]),
            "external_id": r["external_id"],
            "source": r["source"],
            "title": r["title"],
            "body": r["body"],
            "metadata": json.loads(r["metadata"]) if r["metadata"] else {},
            "score": float(r["score"]),
            "vector": vec
        })
    return results

@router.post("/recommend/item", response_model=List[SearchResultItem])
async def recommend_item(req: RecommendItemRequest):
    cache_key = f"rec:item:{req.doc_id}:{req.top_k}:{'-'.join(req.source_filters or [])}"
    cached = await cache.get_json(cache_key)
    if cached:
        return cached

    logger.info(json.dumps({"stage": "recommend_item", "doc_id": req.doc_id}))
    
    query_vec = await fetch_vector_by_doc_id(req.doc_id)
    if not query_vec:
        raise HTTPException(status_code=404, detail="Document not found")
        
    candidates = await get_candidates(query_vec, req.top_k, req.source_filters)
    
    # Make sure we don't accidentally recommend the exact document they just read!
    candidates = [c for c in candidates if c["doc_id"] != req.doc_id]
    
    if not candidates:
        return []
        
    # Let's run our algorithm to pick the best, most diverse mix of documents
    doc_embeddings = [c["vector"] for c in candidates]
    selected_indices = compute_mmr(np.array(query_vec), doc_embeddings, lambda_param=0.5, top_k=req.top_k)
    
    final_results = []
    for idx in selected_indices:
        c = candidates[idx]
        del c["vector"] # remove vector from response
        final_results.append(SearchResultItem(**c))
        
    response = [r.model_dump() for r in final_results]
    await cache.set_json(cache_key, response, ttl=600)
    return response

@router.post("/recommend/context", response_model=List[SearchResultItem])
async def recommend_context(req: RecommendContextRequest):
    cache_key = f"rec:ctx:{hash(req.context)}:{req.top_k}:{'-'.join(req.source_filters or [])}"
    cached = await cache.get_json(cache_key)
    if cached:
        return cached
        
    logger.info(json.dumps({"stage": "recommend_context", "context_length": len(req.context)}))
    
    query_vec = embedder.embed_query(req.context)
    candidates = await get_candidates(query_vec, req.top_k, req.source_filters)
    
    if not candidates:
        return []
        
    # Let's run our algorithm to pick the best, most diverse mix of documents
    doc_embeddings = [c["vector"] for c in candidates]
    selected_indices = compute_mmr(np.array(query_vec), doc_embeddings, lambda_param=0.6, top_k=req.top_k)
    
    final_results = []
    for idx in selected_indices:
        c = candidates[idx]
        del c["vector"]
        final_results.append(SearchResultItem(**c))
        
    response = [r.model_dump() for r in final_results]
    await cache.set_json(cache_key, response, ttl=600)
    return response
