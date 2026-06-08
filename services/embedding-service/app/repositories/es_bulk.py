import os
import json
import logging
import asyncio
from elasticsearch import AsyncElasticsearch
from elasticsearch.helpers import async_bulk

logger = logging.getLogger(__name__)

ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")

class ElasticRepository:
    def __init__(self):
        self.es = AsyncElasticsearch(ES_URL)
        logger.info(json.dumps({"stage": "es_connect", "status": "success", "message": f"Initialized AsyncElasticsearch with URL: {ES_URL}"}))

    async def close(self):
        await self.es.close()

    async def bulk_index(self, docs: list[dict], embeddings: list[list[float]]):
        actions = []
        for doc, emb in zip(docs, embeddings):
            index_name = f"idx_{doc['source']}_v1"
            action = {
                "_op_type": "index",
                "_index": index_name,
                "_id": doc["doc_id"],
                "_source": {
                    "doc_id": doc["doc_id"],
                    "external_id": doc["external_id"],
                    "source": doc["source"],
                    "title": doc["title"],
                    "body": doc["body"],
                    "tags": doc["tags"],
                    "metadata": doc["metadata"],
                    "created_at": doc["created_at"],
                    "updated_at": doc["created_at"]
                }
            }
            actions.append(action)

        max_retries = 3
        for attempt in range(max_retries):
            try:
                # Elasticsearch will tell us exactly how many succeeded and if any failed
                success, failed = await async_bulk(self.es, actions, raise_on_error=False, raise_on_exception=False)
                
                if failed:
                    logger.warning(json.dumps({
                        "stage": "es_bulk_index",
                        "status": "partial_failure",
                        "attempt": attempt + 1,
                        "failed_count": len(failed)
                    }))
                    
                    # Let's pull out the stragglers and give them another shot
                    failed_ids = set()
                    for item in failed:
                        op_type = list(item.keys())[0]
                        failed_ids.add(item[op_type].get("_id"))
                    
                    actions = [a for a in actions if a["_id"] in failed_ids]
                    
                    if attempt < max_retries - 1:
                        await asyncio.sleep(2 ** attempt)  # Exponential backoff
                        continue
                    else:
                        raise Exception(f"Failed to index {len(failed)} documents after {max_retries} attempts.")
                
                logger.info(json.dumps({
                    "stage": "es_bulk_index",
                    "status": "success",
                    "indexed_count": success
                }))
                break # Success, break out of retry loop
                
            except Exception as e:
                logger.error(json.dumps({
                    "stage": "es_bulk_index",
                    "status": "error",
                    "attempt": attempt + 1,
                    "error": str(e)
                }))
                if attempt < max_retries - 1:
                    await asyncio.sleep(2 ** attempt)
                else:
                    raise e

es_repo = ElasticRepository()
