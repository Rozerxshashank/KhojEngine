# KhojEngine Architecture

KhojEngine is built using a microservices design. This ensures that slow tasks, like generating machine learning embeddings, do not interfere with fast tasks, like serving search results to users.

## Data Flow

```mermaid
graph TD
    User((User / Client))
    API[api-service]
    Ingest[ingestion-service]
    
    Kafka{Apache Kafka}
    TopicRaw[(Topic: raw-documents)]
    TopicProcessed[(Topic: processed-documents)]
    
    Processors[processing-service]
    Embedders[embedding-service]
    
    Postgres[(PostgreSQL)]
    Elasticsearch[(Elasticsearch)]
    Redis[(Redis)]
    
    User -- "Searches" --> API
    User -- "Uploads Data" --> Ingest
    
    Ingest -- "Sends raw data" --> TopicRaw
    
    Processors -- "Reads from" --> TopicRaw
    Processors -- "Sends clean data" --> TopicProcessed
    
    Embedders -- "Reads from" --> TopicProcessed
    Embedders -- "Saves vectors" --> Postgres
    Embedders -- "Saves keywords" --> Elasticsearch
    Embedders -- "Clears cache" --> Redis
    
    API -- "Vector search" --> Postgres
    API -- "Keyword search" --> Elasticsearch
    API -- "Reads/Writes cache" --> Redis
```

## Data Flow Steps

1. **Ingestion**: A user sends a document to the `ingestion-service`. The service immediately pushes the document to the `raw-documents` Kafka topic and returns a tracking ID.
2. **Processing**: The `processing-service` reads from the `raw-documents` topic, cleans the text data, and pushes it to the `processed-documents` Kafka topic.
3. **Embedding**: The `embedding-service` reads from the `processed-documents` topic. It generates a dense vector using a machine learning model.
4. **Storage**: The `embedding-service` saves the vector to PostgreSQL and the raw text to Elasticsearch. It then updates Redis to clear any cached search queries.
5. **Searching**: A user sends a query to the `api-service`. The service checks Redis for a cached answer. If none exists, it searches PostgreSQL and Elasticsearch simultaneously, merges the results, caches them in Redis, and returns the list.

## Services

### api-service
This is the primary interface for search requests. When a query is received, this service queries PostgreSQL and Elasticsearch in parallel. It normalizes and merges the scores to return a final ranked list. It also handles API key validation, enforces rate limits, and caches results to speed up repetitive queries.

### ingestion-service
This service is responsible for receiving new documents. By assigning a tracking ID and pushing the raw payload into a Kafka queue, the system can accept large spikes of data without timing out.

### processing-service
This background worker pulls raw documents from Kafka. It cleans, formats, and validates the text data before passing it along to the next stage in the pipeline.

### embedding-service
This is the machine learning worker. It pulls cleaned documents from Kafka, runs them through the `all-MiniLM-L6-v2` model to generate numerical vectors, and inserts the data into the databases. Finally, it increments a global version key in Redis to invalidate outdated search caches.

## Datastores

### PostgreSQL
Serves as the primary database. It uses the `pgvector` extension to store and index the machine learning embeddings, enabling fast mathematical similarity searches.

### Elasticsearch
Serves as the dedicated keyword search engine. It indexes the raw text of the documents to support exact matching and fuzzy text searches.

### Redis
Acts as the caching and state management layer. It temporarily stores the results of complex search queries, tracks user request counts for rate limiting, and manages the global cache version.

### Kafka
Acts as the central message broker. It reliably transports documents between the ingestion, processing, and embedding services, ensuring no data is lost if a service restarts.

## Design Decisions

This distributed design was chosen to maximize reliability. Generating machine learning embeddings requires significant computational power and time. If the API attempted to generate vectors while a user waited, the system would easily crash under heavy traffic. By utilizing Kafka and background workers, the API remains highly responsive while the heavy workloads are processed steadily in the background.
