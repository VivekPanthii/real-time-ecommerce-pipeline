from .utils import random_user, random_products, pick_store, random_session, fake
import random,uuid
from datetime import datetime,timedelta

def generate_purchase_events(click_events):
    purchase_event=[]

    for event in click_events:
        session_id=event["session_id"]
        user_id=event["user_id"]
        transaction_id=str(uuid.uuid4())
        store_location=event["store_location"]
        product=random_products()
        quantity=random.randint(1,6)
        price=product["price"]
        order_value=round(quantity*price,2)
        fraud_label= "fraud" if quantity>5 and random.random()<0.5 else None
        purchase_event.append({
                "transaction_id": transaction_id,
                "event_time": (datetime.now()+timedelta(minutes=random.randint(1, 10))).isoformat(),
                "user_id": user_id,
                "session_id": session_id,
                "product_id": event["product_id"],
                "category": event["category"],
                "quantity": quantity,
                "price": price,
                "order_value": order_value,
                "currency": "NPR",
                "billing_country": "Nepal",
                "shipping_country": "Nepal",
                "ip_address": event["ip_address"],
                "device_type": event["device_type"],
                "user_agent": event["user_agent"],
                "store_location": store_location,
                "fraud_label": fraud_label
        })

    return purchase_event