from pydantic import BaseModel, Field
from typing import Dict, Any, List

class ProcessedDocument(BaseModel):
    doc_id: str
    external_id: str
    source: str
    title: str = Field(..., min_length=1)
    body: str
    tags: List[str] = []
    metadata: Dict[str, Any] = {}
    content_hash: str
    created_at: str

class DLQMessage(BaseModel):
    original_message: Dict[str, Any]
    error_type: str
    error_message: str
    service: str
