"""
Χρήστες του Online Boutique σε φάσεις (ερώτημα 3, εκδοχή microservices).

Η συμπεριφορά κάθε χρήστη είναι η ίδια με τον load generator του Online Boutique
(αρχική σελίδα, προϊόντα, καλάθι, αγορά, με αναμονή 1-10 s ανάμεσα στις ενέργειες).
Το ΠΛΗΘΟΣ των χρηστών στον χρόνο ορίζεται από ένα σενάριο JSON, όπως στον generator της ουράς:
    {"seed": 42, "spawn_rate": 50,
     "phases": [{"name": "low", "duration": 120, "users": 50},
                {"name": "ramp_down", "duration": 180, "from": 400, "to": 50}, ...]}
Με σταθερό seed οι τυχαίες επιλογές (προϊόντα, νόμισμα, στοιχεία αγοράς) επαναλαμβάνονται.
"""
import datetime
import json
import os
import random

from faker import Faker
from locust import FastHttpUser, LoadTestShape, TaskSet, between

SCENARIO = json.load(open(os.getenv("SCENARIO", "/scenario/scenario.json")))
random.seed(SCENARIO.get("seed", 42))
Faker.seed(SCENARIO.get("seed", 42))
fake = Faker()

products = ['0PUK6V6EV0', '1YMWWN1N4O', '2ZYFJ3GM2N', '66VCHSJNUP', '6E92ZMYYFZ',
            '9SIQT8TOJO', 'L9ECAV7KIM', 'LS4PSXUNUM', 'OLJCESPC7Z']


def index(l):
    l.client.get("/")


def setCurrency(l):
    l.client.post("/setCurrency", {'currency_code': random.choice(['EUR', 'USD', 'JPY', 'CAD', 'GBP', 'TRY'])})


def browseProduct(l):
    l.client.get("/product/" + random.choice(products))


def viewCart(l):
    l.client.get("/cart")


def addToCart(l):
    product = random.choice(products)
    l.client.get("/product/" + product)
    l.client.post("/cart", {'product_id': product, 'quantity': random.randint(1, 10)})


def checkout(l):
    addToCart(l)
    year = datetime.datetime.now().year + 1
    l.client.post("/cart/checkout", {
        'email': fake.email(), 'street_address': fake.street_address(), 'zip_code': fake.zipcode(),
        'city': fake.city(), 'state': fake.state_abbr(), 'country': fake.country(),
        'credit_card_number': fake.credit_card_number(card_type="visa"),
        'credit_card_expiration_month': random.randint(1, 12),
        'credit_card_expiration_year': random.randint(year, year + 70),
        'credit_card_cvv': f"{random.randint(100, 999)}",
    })


class UserBehavior(TaskSet):
    def on_start(self):
        index(self)

    tasks = {index: 1, setCurrency: 2, browseProduct: 10, addToCart: 2, viewCart: 3, checkout: 1}


class WebsiteUser(FastHttpUser):
    tasks = [UserBehavior]
    wait_time = between(1, 10)


def users_at(t):
    """Πόσοι χρήστες πρέπει να είναι ενεργοί τη χρονική στιγμή t (s από την αρχή). None = τέλος."""
    start = 0.0
    for ph in SCENARIO["phases"]:
        if t < start + ph["duration"]:
            if "users" in ph:
                return int(ph["users"]), ph.get("spawn_rate", SCENARIO.get("spawn_rate", 50))
            frac = (t - start) / ph["duration"]
            u = ph["from"] + (ph["to"] - ph["from"]) * frac
            return int(round(u)), ph.get("spawn_rate", SCENARIO.get("spawn_rate", 50))
        start += ph["duration"]
    return None


class PhasedShape(LoadTestShape):
    def tick(self):
        res = users_at(self.get_run_time())
        if res is None:
            return None
        users, rate = res
        return users, rate
