from fastapi import FastAPI , HTTPException
import redis.asyncio as aioredis
from pydantic import BaseModel
import socket
import uuid
from datetime import datetime
import json
from aiokafka import AIOKafkaProducer

app = FastAPI(title="Kafka_Lab")
redis_client = aioredis.from_url("redis://localhost:6379", decode_responses=True)

class Message(BaseModel):
    message: str
    key: str
    mode: str

@app.get("/")
def read_root():
    return {"status": "fastapi is running"}


@app.get("/stats")
async def get_stats():
    http_received = await redis_client.get("messages:http:received") or 0
    kafka_produced = await redis_client.get("messages:kafka:produced") or 0
    kafka_consumed = await redis_client.get("messages:kafka:consumed") or 0

    worker_keys = await redis_client.keys("worker:last_seen:*")
    workers_status = {}
    for key in worker_keys:
        worker_id = key.split(":")[-1]
        last_seen_time = await redis_client.get(key)
        workers_status[worker_id] = last_seen_time

    return {
        "counters": {
            "messages_http_received": int(http_received),
            "messages_kafka_produced": int(kafka_produced),
            "messages_kafka_consumed": int(kafka_consumed)
        },
        "workers_alive": workers_status
    }

@app.post("/send")
async def send_message(payload: Message):
    if payload.mode == "terminal":
        print(f"[LOG] Mode: terminal | Key: {payload.key} | Message: {payload.message}")
        return {"status": "success", "detail": "Printed to terminal log"}

    elif payload.mode == "tcp":
        try:
            client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            client_socket.connect(("127.0.0.1", 9005))

            bytes_to_send = payload.message.encode('utf-8')
            client_socket.sendall(bytes_to_send)
            client_socket.close()

            return {"status": "success", "detail": "Message forwarded via TCP to port 9005"}

        except Exception as e:
            return {"status": "error", "detail": f"TCP connection failed: {str(e)}"}

    elif payload.mode == "kafka":
        try:

            await redis_client.incr("messages:http:received")

            kafka_data = {
                "messageId": str(uuid.uuid4()),
                "message": payload.message,
                "key": payload.key,
                "createdAt": datetime.utcnow().isoformat()
            }
            producer = AIOKafkaProducer(bootstrap_servers='localhost:9092')
            await producer.start()

            serialized_value = json.dumps(kafka_data).encode('utf-8')
            serialized_key = payload.key.encode('utf-8')

            await producer.send_and_wait(
                topic="lab.messages",
                value=serialized_value,
                key=serialized_key
            )
            await producer.stop()
            await redis_client.incr("messages:kafka:produced")
            return {
                "status": "success",
                "detail": "Message successfully published to Kafka topic lab.messages",
                "data_sent": kafka_data
            }

        except Exception as e:
            return {"status": "error", "detail": f"Kafka production failed: {str(e)}"}

    return {"status": "ignored", "detail": f"Mode {payload.mode} is not implemented yet"}


