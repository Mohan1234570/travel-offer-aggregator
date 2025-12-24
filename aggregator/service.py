from kafka import KafkaConsumer
import json, time
from collections import defaultdict

consumer = KafkaConsumer(
    "search-results",
    bootstrap_servers="kafka:9092",
    value_deserializer=lambda v: json.loads(v.decode()),
    group_id="aggregator"
)

offers = defaultdict(list)

def dedup(items):
    seen = set()
    out = []
    for i in items:
        k = (i["price"], i["duration"])
        if k not in seen:
            seen.add(k)
            out.append(i)
    return out

def rank(items):
    return sorted(items, key=lambda x: (x["price"], -x["rating"], x["duration"]))

for msg in consumer:
    o = msg.value
    offers[o["search_id"]].append(o)
    print(rank(dedup(offers[o["search_id"]])))
