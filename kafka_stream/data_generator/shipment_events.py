import uuid,random
from datetime import datetime,timedelta


def generate_shipment_events(payment_event):
    shipment=[]
    
    for payment in payment_event:

        if payment["payment_status"]!="success":
            continue

        shipment.append(
            {
                "shipment_id":str(uuid.uuid4()),
                "event_time":(datetime.now()+timedelta(minutes=random.randint(1,2))).isoformat(),
                "transaction_id":payment["transaction_id"],
                "user_id":payment["user_id"],
                "carrier":random.choice(["Pathao", "Daraz", "Yango","Courier"]),
                "status":random.choice(["shipped","in_transit","delivered"]),
                "estimated_delivery":(datetime.now()+timedelta(days=random.randint(3,7))).isoformat(),
                "actual_delivery":None,
                "tracking_number": str(uuid.uuid4()),
                "shipping_country":"Nepal",
                "billing_country":payment["billing_country"],
                "store_location":payment["store_location"]
            }
        )
    return shipment
