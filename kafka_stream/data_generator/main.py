from clickstream import generate_click_event
from purchase_events import generate_purchase_events
from payment_events import generate_payment_events
from shipment_events import generate_shipment_events
import time

if __name__== "__main__":
    click_events=generate_click_event()
    purchase_events = generate_purchase_events(click_events)
    payment_events= generate_payment_events(purchase_events)
    shipment_events=generate_shipment_events(payment_events)
    for event in shipment_events:
        print(f"{event}")
        time.sleep(1)