from fastapi import FastAPI
from kafka import KafkaProducer
import json, uuid

app = FastAPI()

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode()
)

@app.post("/search")
async def search(payload: dict):
    search_id = str(uuid.uuid4())
    producer.send("search-requests", {"search_id": search_id, "payload": payload})
    return {"search_id": search_id, "status": "dispatched"}
