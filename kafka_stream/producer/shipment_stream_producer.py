import time,random
import os
import logging
from logging.handlers import RotatingFileHandler
from ..producer.kafka_config import create_producer
from ..producer.kafka_config import create_producer
from ..data_generator.clickstream import generate_click_event
from ..data_generator.purchase_events import generate_purchase_events
from ..data_generator.payment_events import generate_payment_events
from ..data_generator.shipment_events import generate_shipment_events

BASE_DIR = "/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/kafka_stream/logs"
LOG_FILE = os.path.join(BASE_DIR, "shipment.log")

logger = logging.getLogger("shipment_logger")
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

def stream_shipment_events(payment_events,shipment_events):
    producer=create_producer()
    payment_events=payment_events
    shipment_events=shipment_events

    try:
        for event in shipment_events:
            producer.send("shipment_event", value=event)
            logger.info(f"Sent Shipment Event: {event['shipment_id']}")
            time.sleep(random.uniform(2,5))
        producer.flush()

    except Exception as e:
        logger.error(f"Error Sending Shipment Events: {e}")

    finally:
        logger.info("Closing Producer.....")
        producer.close()


if __name__=="__main__":
    click_events=generate_click_event()
    purchase_events=generate_purchase_events(click_events)
    payment_events=generate_payment_events(purchase_events)
    shipment_events=generate_shipment_events(payment_events)
    stream_shipment_events(payment_events,shipment_events)


# click_events=generate_click_event()
# purchase_events=generate_purchase_events(click_events)
# payment_events=generate_payment_events(purchase_events)
# shipment_events=generate_shipment_events(payment_events)
# stream_shipment_events(payment_events,shipment_events)