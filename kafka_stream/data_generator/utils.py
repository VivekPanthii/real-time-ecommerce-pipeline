from faker import Faker
import random
import uuid
from datetime import datetime
from faker import Faker

fake=Faker()


store_location=[
    "Baluwatar","Maharajgunj","Kalanki","New Road",
    "Putalisadak","Thapathali","Koteshwor","Gongabu","Chabahil"
]
def random_user():
    return random.choice([f"user_{id}" for id in range(0,500)])


def random_products():
    return random.choice([{
            "product_id":f"product_{i}",
            "category":random.choice(["Electronics", "Groceries", "Clothing", "Home Appliance", "Toys"]),
            "price":round(random.uniform(500,5000),2)
    }
        for i in range(1,51)
    ])


def pick_store():
    weights=[15,15,10,10,10,10,10,10,10]
    return random.choices(store_location,weights=weights,k=1)[0]


def random_session():
    return str(uuid.uuid4())