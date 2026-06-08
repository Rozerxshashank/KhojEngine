import os
import json
import uuid
import hashlib
import datetime
import logging
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from ..schemas import ProcessedDocument, DLQMessage
from ..cleaners.cleaner import DocumentCleaner

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
CONSUMER_GROUP_ID = os.getenv("CONSUMER_GROUP_ID", "document-processors")

class ProcessingWorker:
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
            'client.id': 'processing-service-producer',
            'acks': 'all',
            'retries': 3
        }
        self.producer = Producer(prod_conf)
        
        self.consumer.subscribe(['raw-documents'])

    def send_to_dlq(self, original_msg: dict, error_msg: str):
        dlq_msg = DLQMessage(
            original_message=original_msg,
            error_type="PROCESSING_ERROR",
            error_message=error_msg,
            service="processing-service"
        )
        self.producer.produce('dead-letter-queue', value=json.dumps(dlq_msg.model_dump()).encode('utf-8'))
        self.producer.poll(0)
        logger.error(json.dumps({
            "stage": "dlq_dispatch",
            "status": "success",
            "doc_id": original_msg.get("external_id"),
            "error": error_msg
        }))

    def process_message(self, msg_value: str) -> bool:
        try:
            raw_msg = json.loads(msg_value)
        except Exception as e:
            logger.error(json.dumps({"stage": "json_parse", "status": "error", "error": str(e)}))
            return False

        external_id = raw_msg.get("external_id")
        try:
            raw_data = raw_msg.get("raw_data", {})
            title = DocumentCleaner.clean(raw_data.get("title", ""))
            body = DocumentCleaner.clean(raw_data.get("body", ""))
            
            if not title:
                raise ValueError("Title is empty after cleaning")
                
            content_hash = hashlib.md5((title + body).encode('utf-8')).hexdigest()
            doc_id = str(uuid.uuid4())
            
            processed = ProcessedDocument(
                doc_id=doc_id,
                external_id=external_id,
                source=raw_msg.get("source_type"),
                title=title,
                body=body,
                tags=raw_data.get("tags", []),
                metadata=raw_data.get("metadata", {}),
                content_hash=content_hash,
                created_at=datetime.datetime.now(datetime.timezone.utc).isoformat()
            )
            
            self.producer.produce(
                'processed-documents',
                key=processed.source.encode('utf-8'),
                value=json.dumps(processed.model_dump()).encode('utf-8')
            )
            self.producer.poll(0)
            logger.info(json.dumps({
                "stage": "processing",
                "status": "success",
                "doc_id": doc_id,
                "external_id": external_id
            }))
            return True
            
        except Exception as e:
            logger.error(json.dumps({
                "stage": "processing",
                "status": "error",
                "external_id": external_id,
                "error": str(e)
            }))
            self.send_to_dlq(raw_msg, str(e))
            return False

    def run(self):
        logger.info(json.dumps({"stage": "startup", "status": "success", "message": "Starting processing-service Kafka consumer"}))
        try:
            while True:
                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        logger.error(json.dumps({"stage": "kafka_consume", "status": "error", "error": str(msg.error())}))
                        continue
                
                value = msg.value().decode('utf-8')
                self.process_message(value)
                
                try:
                    self.consumer.commit(asynchronous=False)
                except KafkaException as e:
                    logger.error(json.dumps({"stage": "kafka_commit", "status": "error", "error": str(e)}))
                
        except KeyboardInterrupt:
            logger.info(json.dumps({"stage": "shutdown", "status": "initiated"}))
        finally:
            self.consumer.close()
            self.producer.flush()
