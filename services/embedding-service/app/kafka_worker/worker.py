import os
import json
import logging
import asyncio
import redis.asyncio as redis_async
from concurrent.futures import ThreadPoolExecutor
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from ..generator.embedder import embedder
from ..repositories.pg_bulk import pg_repo
from ..repositories.es_bulk import es_repo

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
CONSUMER_GROUP_ID = os.getenv("CONSUMER_GROUP_ID", "embedding-generators")

class EmbeddingWorker:
    def __init__(self):
        conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': CONSUMER_GROUP_ID,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False
        }
        self.consumer = Consumer(conf)
        
        prod_conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'client.id': 'embedding-service-producer',
            'acks': 'all',
            'retries': 3
        }
        self.producer = Producer(prod_conf)
        self.consumer.subscribe(['processed-documents'])
        self.executor = ThreadPoolExecutor(max_workers=1)
        
        redis_url = os.getenv("REDIS_URL", "redis://redis:6379/0")
        self.redis_client = redis_async.from_url(redis_url)

    def send_to_dlq(self, original_msg: dict, error_msg: str, stage: str):
        dlq_msg = {
            "original_message": original_msg,
            "error_type": "EMBEDDING_PIPELINE_ERROR",
            "error_message": error_msg,
            "stage": stage,
            "service": "embedding-service"
        }
        self.producer.produce('dead-letter-queue', value=json.dumps(dlq_msg).encode('utf-8'))
        self.producer.poll(0)
        logger.error(json.dumps({
            "stage": "dlq_dispatch",
            "status": "success",
            "doc_id": original_msg.get("doc_id"),
            "error": error_msg
        }))

    async def process_batch(self, messages: list):
        if not messages:
            return

        docs = []
        texts_to_embed = []
        raw_msgs = []
        
        for msg in messages:
            try:
                doc = json.loads(msg.value().decode('utf-8'))
                docs.append(doc)
                raw_msgs.append(doc)
                text = doc.get('title', '') + ". " + doc.get('body', '')
                texts_to_embed.append(text)
            except Exception as e:
                logger.error(json.dumps({"stage": "json_parse", "status": "error", "error": str(e)}))

        if not docs:
            return

        try:
            logger.info(json.dumps({"stage": "generate_embeddings", "status": "started", "batch_size": len(docs)}))
            loop = asyncio.get_running_loop()
            embeddings = await loop.run_in_executor(self.executor, embedder.generate, texts_to_embed)
            logger.info(json.dumps({"stage": "generate_embeddings", "status": "success", "batch_size": len(docs)}))

            # Time to securely drop all these new vectors into Postgres
            max_db_retries = 3
            db_success = False
            for attempt in range(max_db_retries):
                try:
                    await pg_repo.bulk_insert(docs, embeddings)
                    db_success = True
                    logger.info(json.dumps({"stage": "pg_bulk_insert", "status": "success", "batch_size": len(docs)}))
                    break
                except Exception as e:
                    logger.warning(json.dumps({"stage": "pg_bulk_insert", "status": "error", "attempt": attempt+1, "error": str(e)}))
                    await asyncio.sleep(2 ** attempt)

            if not db_success:
                raise Exception("PostgreSQL bulk insert failed after retries")

            # And we'll fire the raw text over to Elasticsearch for our keyword searches
            es_success = False
            for attempt in range(max_db_retries):
                try:
                    await es_repo.bulk_index(docs, embeddings)
                    es_success = True
                    break
                except Exception as e:
                    logger.warning(json.dumps({"stage": "es_bulk_index", "status": "error", "attempt": attempt+1, "error": str(e)}))
                    await asyncio.sleep(2 ** attempt)

            if not es_success:
                raise Exception("Elasticsearch bulk index failed after retries")
                
            # We just added new data, so let's invalidate the global cache so users don't see stale results
            try:
                await self.redis_client.incr("global_search_cache_version")
                logger.info(json.dumps({"stage": "cache_invalidation", "status": "success"}))
            except Exception as e:
                logger.error(json.dumps({"stage": "cache_invalidation", "status": "error", "error": str(e)}))

        except Exception as e:
            logger.error(json.dumps({"stage": "batch_processing", "status": "fatal_error", "error": str(e)}))
            for doc in docs:
                self.send_to_dlq(doc, str(e), "batch_processing")

    async def run(self):
        logger.info(json.dumps({"stage": "startup", "status": "success", "message": "Starting embedding-service Kafka consumer"}))
        await pg_repo.connect()
        
        try:
            loop = asyncio.get_running_loop()
            while True:
                # We'll grab chunks of up to 50 documents at a time to keep things moving quickly
                messages = await loop.run_in_executor(self.executor, self.consumer.consume, 50, 1.0)
                
                valid_messages = []
                for msg in messages:
                    if msg.error():
                        if msg.error().code() != KafkaError._PARTITION_EOF:
                            logger.error(json.dumps({"stage": "kafka_consume", "status": "error", "error": str(msg.error())}))
                        continue
                    valid_messages.append(msg)
                
                if valid_messages:
                    await self.process_batch(valid_messages)
                    
                    # We only tell Kafka we're done *after* everything is safely stored or logged as an error
                    try:
                        self.consumer.commit(asynchronous=False)
                        logger.info(json.dumps({"stage": "kafka_commit", "status": "success", "messages": len(valid_messages)}))
                    except KafkaException as e:
                        logger.error(json.dumps({"stage": "kafka_commit", "status": "error", "error": str(e)}))
                
        except asyncio.CancelledError:
            logger.info(json.dumps({"stage": "shutdown", "status": "initiated"}))
        finally:
            self.consumer.close()
            self.producer.flush()
            await pg_repo.disconnect()
            await es_repo.close()
            await self.redis_client.aclose()
