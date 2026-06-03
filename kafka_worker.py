import asyncio
import sys
from aiokafka import AIOKafkaConsumer
import redis.asyncio as aioredis
from datetime import datetime

redis_client = aioredis.from_url("redis://localhost:6379", decode_responses=True)


async def send_heartbeat(worker_id: str):
    while True:
        try:
            current_time = datetime.now().strftime("%H:%M:%S")

            await redis_client.set(f"worker:last_seen:{worker_id}", current_time)
        except Exception as e:
            print(f"⚠️ Heartbeat error: {e}")
        await asyncio.sleep(5)



async def main():
    worker_id = sys.argv[1] if len(sys.argv) > 1 else "worker-A"
    print(f"* starting kafka worker id :{worker_id}")

    asyncio.create_task(send_heartbeat(worker_id))

    consumer = AIOKafkaConsumer(
        "lab.messages",
        bootstrap_servers= 'localhost:9092',
        group_id= "printer-group",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    print(f"[{worker_id}] Successfully connected to Kafka and joined 'printer-group'. Ready to consume!")

    try:
        async for message in consumer:

            await redis_client.incr("messages:kafka:consumed")

            message_body = message.value.decode('utf-8')

            message_key = message.key.decode('utf-8') if message.key  else "None"

            print(
                f"\n[RECEIVE] worker={worker_id} partition={message.partition} offset={message.offset} key={message_key} message={message_body}")


            if "crash" in  message_body .lower():
                print(f"💥 [CRASH TRIGGER] Worker {worker_id} is crashing web-server intentionally BEFORE commit! 💀")
                # sys.exit(1)

            print(f"⚙️ [PROCESSING] Processing message smoothly...")
            await asyncio.sleep(1)

            await consumer.commit()
            print(f"✅ [COMMIT] Offset {message.offset} successfully committed to Kafka for partition {message.partition}.")

    except SystemExit:
        raise
    except Exception as e:
        print(f"[{worker_id}] Error: {e}")

    finally:
        await consumer.stop()
if __name__ == "__main__":
    asyncio.run(main())








