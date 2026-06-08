import os
import json
import logging
from elasticsearch import AsyncElasticsearch

logger = logging.getLogger(__name__)

ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")

class ESClient:
    def __init__(self):
        self.client = AsyncElasticsearch(ES_URL)
        logger.info(json.dumps({"stage": "es_connect", "status": "success", "service": "api-service"}))

    async def close(self):
        await self.client.close()

es = ESClient()
