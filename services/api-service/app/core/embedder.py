import os
import logging
from sentence_transformers import SentenceTransformer

logger = logging.getLogger(__name__)

MODEL_NAME = os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2")

class QueryEmbedder:
    def __init__(self):
        logger.info(f"Loading embedding model: {MODEL_NAME} for API Service")
        self.model = SentenceTransformer(MODEL_NAME)

    def embed_query(self, query: str) -> list[float]:
        # Let's ask the model to turn this text into a mathematical vector
        embedding = self.model.encode([query], convert_to_numpy=True)[0]
        return embedding.tolist()

embedder = QueryEmbedder()
