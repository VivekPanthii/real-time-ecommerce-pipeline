from .utils import random_user, random_products, pick_store, random_session, fake
import uuid, random
from datetime import datetime,timedelta


def generate_click_event(n=100): #for large data add more was beforen=200
    click_events=[]
    for _ in range(n):
        user_id=random_user()
        session_id=random_session()
        # sessions[session_id]=user_id
        event_time=datetime.now()+timedelta(seconds=random.randint(5, 60))
        store=pick_store()
        for _ in range(random.randint(0,2)):  #Session for individual user ,set(3,10)
            product=random_products()
            click_events.append(
                {
                    "event_id": str(uuid.uuid4()),
                    "event_time":event_time.isoformat(),
                    "user_id":user_id,
                    "session_id":session_id,
                    "event_type":random.choice(["product_view", "add_to_cart", "search"]),
                    "product_id":product["product_id"],
                    "category":product["category"],
                    "page_url":f"/products/{product['product_id']}",
                    "referrer_page": "/home/",
                    "device_type": random.choice(["mobile","desktop","tablet"]),
                    "ip_address": fake.ipv4(),
                    "user_agent": fake.user_agent(),
                    "store_location":store
                }
            )
    return click_events
