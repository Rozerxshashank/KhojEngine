from pydantic import BaseModel, Field
from typing import Dict, Any, List
from uuid import UUID

class RawDocumentInput(BaseModel):
    external_id: str
    title: str
    body: str = ""
    tags: List[str] = []
    metadata: Dict[str, Any] = {}

class BatchIngestRequest(BaseModel):
    source_type: str = Field(..., description="E.g., jobs_api, news_api, custom")
    documents: List[RawDocumentInput]

class RawKafkaMessage(BaseModel):
    source_type: str
    external_id: str
    raw_data: Dict[str, Any]
    ingestion_job_id: str
