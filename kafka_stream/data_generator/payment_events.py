
from datetime import datetime,timedelta
import random, uuid

def generate_payment_events(purchase_event):
    payment_events=[]
    status=random.choices(["success","failed"], weights=[0.85,0.15],k=1)[0]
    for purchase in purchase_event:
        if random.random()>0.02:
            continue
        payment_events.append(
            {
                "payment_id":str(uuid.uuid4()),
                "event_time":(datetime.now()+timedelta(seconds=random.randint(10, 120))).isoformat(),
                "transaction_id":purchase["transaction_id"],
                "user_id":purchase["user_id"],
                "amount": purchase["order_value"],
                "currency": "NPR",
                "payment_method":random.choice(["credit_card","khalti","esewa","wallet","IME Pay"]),
                "payment_status":status,
                "failure_reason": "insufficient_funds" if status!="success" else None,
                "ip_address":purchase["ip_address"],
                "device_type":purchase["device_type"],
                "user_agent":purchase["user_agent"],
                "billing_country":"Nepal",
                "store_location":purchase["store_location"]
            }
        )

    return payment_events
