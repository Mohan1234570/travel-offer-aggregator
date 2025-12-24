from kafka import KafkaConsumer, KafkaProducer
import json, random, time

consumer = KafkaConsumer(
    "search-requests",
    bootstrap_servers="kafka:9092",
    value_deserializer=lambda v: json.loads(v.decode()),
    group_id="python-provider"
)

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode()
)

for msg in consumer:
    sid = msg.value["search_id"]
    time.sleep(1)
    producer.send("search-results", {
        "search_id": sid,
        "provider": "PythonFlights",
        "price": random.randint(4000,7000),
        "duration": random.randint(120,200),
        "rating": round(random.uniform(3.5,5.0),1)
    })
