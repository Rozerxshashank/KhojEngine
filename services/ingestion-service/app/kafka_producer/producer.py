import json
import logging
import os
from confluent_kafka import Producer

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result.
        Triggered by poll() or flush(). """
    if err is not None:
        logger.error(f'Message delivery failed: {err}')
    else:
        logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')

class KafkaProducerClient:
    def __init__(self):
        conf = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'client.id': 'ingestion-service-producer',
            'message.timeout.ms': 10000,
            'retries': 3,
            'retry.backoff.ms': 1000,
            'acks': 'all'
        }
        self.producer = Producer(conf)

    def produce(self, topic: str, key: str, value: dict):
        try:
            self.producer.produce(
                topic=topic,
                key=key.encode('utf-8') if key else None,
                value=json.dumps(value).encode('utf-8'),
                callback=delivery_report
            )
            self.producer.poll(0)
        except Exception as e:
            logger.error(f"Error producing to Kafka: {e}")
            raise e

    def flush(self):
        self.producer.flush()

producer_client = KafkaProducerClient()
