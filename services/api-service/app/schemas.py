from pydantic import BaseModel, Field
from typing import List, Dict, Any, Optional
from enum import Enum

class SearchMode(str, Enum):
    keyword = "keyword"
    semantic = "semantic"
    hybrid = "hybrid"

class SearchRequest(BaseModel):
    query: str
    mode: SearchMode = SearchMode.hybrid
    top_k: int = Field(10, ge=1, le=100)
    skip: int = Field(0, ge=0)
    source_filters: Optional[List[str]] = None
    tags: Optional[List[str]] = None

class SearchResultItem(BaseModel):
    doc_id: str
    external_id: str
    source: str
    title: str
    body: str
    score: float
    metadata: Dict[str, Any]

class SearchResponse(BaseModel):
    query: str
    mode: SearchMode
    total_results: int
    results: List[SearchResultItem]

class RecommendItemRequest(BaseModel):
    doc_id: str
    top_k: int = Field(10, ge=1, le=100)
    source_filters: Optional[List[str]] = None

class RecommendContextRequest(BaseModel):
    context: str
    top_k: int = Field(10, ge=1, le=100)
    source_filters: Optional[List[str]] = None
