import time,random
import os
import logging
from logging.handlers import RotatingFileHandler
from ..producer.kafka_config import create_producer

BASE_DIR = "/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/kafka_stream/logs"
LOG_FILE = os.path.join(BASE_DIR, "payment.log")

logger = logging.getLogger("payment_logger")
logger.setLevel(logging.INFO)

formatter = logging.Formatter(
    fmt="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

file_handler = RotatingFileHandler(LOG_FILE, maxBytes=5_000_000, backupCount=3)
file_handler.setFormatter(formatter)

console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)

if not logger.handlers:
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)



def stream_payment_events(purchase_events,payment_events):
    producer=create_producer()
    purchase_events=purchase_events
    payment_events=payment_events


    try:
        for event in payment_events:
            producer.send("payment_event",value=event)
            logger.info(f"Sent Payment Event: {event['payment_id']}")
            time.sleep(random.uniform(1,3))
        producer.flush()
    except Exception as e:
        logger.error(f"Error sending Payment Events: {e}")
    
    finally:
        logger.info("Closing Producer.....")
        producer.close()

if __name__=="__main__":
    stream_payment_events()