from ..producer.kafka_config import create_producer
from ..data_generator.clickstream import generate_click_event
import time,random
import logging
from logging.handlers import RotatingFileHandler
import os
from ..producer.kafka_config import create_producer



BASE_DIR = "/home/vivekpanthi/DataEngineering/e_commerce_transaction_real_time_processing/kafka_stream/logs"
LOG_FILE = os.path.join(BASE_DIR, "click.log")

logger = logging.getLogger("click_logger")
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

def stream_click_events(click_event):
    producer=create_producer()
    click_events=click_event
    try:
        for click in click_events:
            producer.send("click_event", value=click)
            logger.info(f"sent click: {click['event_id']}")
            time.sleep(random.uniform(0.3,1.5))
        #Ensure all message are sent
        producer.flush()

    except Exception as e:
        logger.error(f"Error sending click events : {e}")

    finally:
        logger.info("Closing producer...... ")
        producer.close()


if __name__ =="__main__":
     click_events=generate_click_event()
     stream_click_events(click_events)

# click_events=generate_click_event()
# stream_click_events(click_events)