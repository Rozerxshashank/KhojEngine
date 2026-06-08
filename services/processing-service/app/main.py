import logging
from app.kafka_worker.worker import ProcessingWorker

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

if __name__ == "__main__":
    worker = ProcessingWorker()
    worker.run()
