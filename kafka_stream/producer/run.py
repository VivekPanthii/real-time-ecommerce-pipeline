from kafka_stream.producer.click_stream_producer import stream_click_events
from kafka_stream.data_generator.clickstream import generate_click_event
from kafka_stream.data_generator.purchase_events import generate_purchase_events
from kafka_stream.data_generator.payment_events import generate_payment_events
from kafka_stream.data_generator.shipment_events import generate_shipment_events
from kafka_stream.producer.purchase_stream_producer import stream_purchase_events
from kafka_stream.producer.payment_stream_producer import stream_payment_events
from kafka_stream.producer.shipment_stream_producer import stream_shipment_events
from multiprocessing import Process


if __name__=="__main__":
    click_events=generate_click_event()
    purchase_events=generate_purchase_events(click_events)
    payment_events=generate_payment_events(purchase_events)
    shipment_events=generate_shipment_events(payment_events)
    processes=[
        Process(target=stream_click_events,args=(click_events,)),
        Process(target=stream_purchase_events,args=(purchase_events,)),
        Process(target=stream_payment_events,args=(purchase_events,payment_events)),
        Process(target=stream_shipment_events,args=(payment_events,shipment_events))
        ]
    
    for p in processes:
        p.start()

    for p in processes:
        p.join()
