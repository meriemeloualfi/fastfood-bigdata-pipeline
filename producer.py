#!/usr/bin/env python3
"""Générateur FastFood.ma. Modes : restaurants | file | kafka"""
import argparse, json, os, random, time
from datetime import datetime, timedelta, timezone

CITIES = {
    "Casablanca": ("CAS", 33.5731, -7.5898),
    "Rabat": ("RAB", 34.0209, -6.8416),
    "Marrakech": ("MAR", 31.6295, -7.9811),
    "Tanger": ("TAN", 35.7595, -5.8340),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "poulet", "sandwich", "healthy"]
RESTO_PATH = "data/restaurants.json"
OUT_PATH = "data/orders_history.jsonl"
LATE_RATE, DUP_RATE, CANCEL_RATE = 0.05, 0.02, 0.07


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def make_restaurants(path=RESTO_PATH, n=200):
    """Écrit 200 restaurants, un objet JSON par ligne."""
    random.seed(42)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for i in range(1, n + 1):
            city = random.choices(list(CITIES), weights=[40, 25, 20, 15])[0]
            _, lat, lon = CITIES[city]
            cat = random.choice(CATEGORIES)
            f.write(json.dumps({
                "restaurant_id": f"R-{i:03d}",
                "name": f"{cat.capitalize()} House {i}",
                "city": city,
                "category": cat,
                "latitude": round(lat + random.uniform(-0.05, 0.05), 5),
                "longitude": round(lon + random.uniform(-0.05, 0.05), 5),
            }, ensure_ascii=False) + "\n")
    print(f"{n} restaurants écrits dans {path}")


def load_restaurants(path=RESTO_PATH):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def new_order(num, restos):
    r = random.choice(restos)
    code = CITIES[r["city"]][0]
    return {
        "order_id": f"ORD-{num:07d}",
        "restaurant_id": r["restaurant_id"],
        "customer_id": f"C-{random.randint(1, 9000):05d}",
        "city": r["city"],
        "amount_mad": round(random.uniform(30, 300), 2),
        "items_count": random.randint(1, 8),
        "distance_km": round(random.uniform(0.5, 12), 1),
        "courier_id": f"L-{code}-{random.randint(1, 15):02d}",
    }


def make_event(order, status, t, late=False):
    if late:  # événement en retard : jusqu'à 15 min
        t = t - timedelta(minutes=random.uniform(1, 15))
    e = dict(order)
    e["status"] = status
    e["event_time"] = iso(t)
    return e


def gen_file(n, path=OUT_PATH):
    """n = nombre de commandes. Chaque commande produit 2 à 3 événements."""
    random.seed(7)
    restos = load_restaurants()
    start = datetime(2026, 11, 1, 8, 0, 0, tzinfo=timezone.utc)
    timeline = []
    for i in range(1, n + 1):
        o = new_order(i, restos)
        t = start + timedelta(seconds=i * 2 + random.uniform(0, 2))
        steps = [("CREATED", t)]
        if random.random() < CANCEL_RATE:
            steps.append(("CANCELLED", t + timedelta(minutes=random.uniform(1, 5))))
        else:
            t2 = t + timedelta(minutes=random.uniform(5, 15))
            steps.append(("PICKED_UP", t2))
            steps.append(("DELIVERED", t2 + timedelta(minutes=random.uniform(10, 30))))
        for st, ts in steps:
            timeline.append((ts, o, st))
    timeline.sort(key=lambda x: x[0])

    os.makedirs(os.path.dirname(path), exist_ok=True)
    count = 0
    with open(path, "w", encoding="utf-8") as f:
        for ts, o, st in timeline:
            line = json.dumps(make_event(o, st, ts, late=random.random() < LATE_RATE))
            f.write(line + "\n")
            count += 1
            if random.random() < DUP_RATE:  # doublon : même order_id et même status
                f.write(line + "\n")
                count += 1
    print(f"{n} commandes -> {count} événements écrits dans {path}")


def run_kafka(rate, bootstrap, topic="orders"):
    from kafka import KafkaProducer  # pip install kafka-python
    p = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
    )
    restos = load_restaurants()
    flow = ["CREATED", "PICKED_UP", "DELIVERED"]
    pending, num = {}, 0
    print(f"Envoi de {rate} événements/s vers {topic} (Ctrl+C pour arrêter)")
    while True:
        if not pending or random.random() < 0.4:
            num += 1
            o = new_order(num, restos)
            pending[o["order_id"]] = [o, 0]
            oid = o["order_id"]
        else:
            oid = random.choice(list(pending))
        o, idx = pending[oid]
        status = "CANCELLED" if idx == 1 and random.random() < CANCEL_RATE else flow[idx]
        e = make_event(o, status, datetime.now(timezone.utc), late=random.random() < LATE_RATE)
        p.send(topic, key=oid, value=e)
        if random.random() < DUP_RATE:
            p.send(topic, key=oid, value=e)
        pending[oid][1] += 1
        if status in ("DELIVERED", "CANCELLED"):
            del pending[oid]
        time.sleep(1 / rate)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["restaurants", "file", "kafka"], required=True)
    ap.add_argument("--n", type=int, default=50000)
    ap.add_argument("--rate", type=int, default=20)
    ap.add_argument("--bootstrap", default="kafka:9092")
    a = ap.parse_args()
    if a.mode == "restaurants":
        make_restaurants()
    elif a.mode == "file":
        gen_file(a.n)
    else:
        run_kafka(a.rate, a.bootstrap)