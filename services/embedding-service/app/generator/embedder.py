from sentence_transformers import SentenceTransformer
import os
import logging

logger = logging.getLogger(__name__)

MODEL_NAME = os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2")

class EmbeddingGenerator:
    def __init__(self):
        logger.info(f"Loading embedding model: {MODEL_NAME}")
        self.model = SentenceTransformer(MODEL_NAME)
        logger.info("Model loaded successfully.")

    def generate(self, texts: list[str]) -> list[list[float]]:
        # The model gives us back a nice list of numerical vectors
        embeddings = self.model.encode(texts, convert_to_numpy=True)
        return embeddings.tolist()

embedder = EmbeddingGenerator()
