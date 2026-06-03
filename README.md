# Distributed Event-Driven Messaging System

A robust, scalable, and distributed event-driven system designed to handle asynchronous message processing. This project demonstrates the decoupling of a high-performance web API from heavy background consumers using Apache Kafka as a reliable message broker and Redis as a centralized, real-time monitoring scoreboard.

---

## 🗺️ Process Diagram & Architecture Flow

The system architecture and the lifecycle of a message follow this distributed path:

```text
[ User / Client ]
       │  (HTTP POST /send)
       ▼
 ┌───────────────┐       1. Record HTTP Recv       ┌───────────────┐
 │  FastAPI API  ├────────────────────────────────►│  Redis Server │
 └───────┬───────┘                                 │               │
         │                                         │ - Counters    │
         │ 2. Produce Message                      │ - Heartbeats  │
         ▼                                         │               │
 ┌───────────────┐                                 │               │
 │  Apache Kafka │                                 │               │
 │  (Broker)     │                                 │               │
 └───────┬───────┘                                 │               │
         │                                         │               │
         │ 3. Consume (Partition Assigned)         │               │
         ▼                                         │               │
 ┌───────────────┐                                 │               │
 │ Kafka Worker  ├────────────────────────────────►│               │
 │ (Consumer)    │       4. Record Kafka Consumed  └───────────────┘
 └───────────────┘          & Worker Heartbeat



 Architectural Breakdown:
Client Request: The client sends a payload via HTTP POST to the FastAPI backend.

FastAPI Web Server: Validates the payload, asynchronously increments the messages:http:received counter in Redis, and immediately publishes the message to the Kafka topic (lab.messages). It then returns a success response to the client without blocking.

Apache Kafka: Acts as a durable, fault-tolerant buffer, storing messages on disk across partitioned topics.

Kafka Worker Pool: Consumers grouped under printer-group parallelly fetch messages from assigned partitions, execute processing logic, update metrics/heartbeats in Redis, and commit offsets back to Kafka upon successful completion.

Telemetry Scoreboard: Redis tracks live telemetry data, allowing the /stats endpoint to serve immediate system health metrics.

🛠️ Tech Stack
Backend Framework: FastAPI (Python 3.10+)

Asynchronous Drivers: aiokafka, redis (aioredis)

Message Broker: Apache Kafka (with Zookeeper)

In-Memory Store: Redis

Containerization: Docker & Docker Compose

🚀 Getting Started & Installation
1. Environment Setup
Clone the repository and ensure Docker is running on your machine.

2. Infrastructure Deployment
Spin up the Kafka and Redis infrastructure using Docker Compose:

Bash
docker compose up -d
3. Install Python Dependencies
Create a virtual environment and install the required asynchronous packages:

Bash
python -m venv venv
source venv/bin/activate  # On Windows use: venv\Scripts\activate
pip install fastapi uvicorn aiokafka redis pydantic
4. Running the Application
Open separate terminal screens to spin up the distributed components:

Start the Web Server:

Bash
uvicorn main:main_app --reload --port 8000
Start Worker Node A:

Bash
python kafka_worker.py worker-A
Start Worker Node B (For Load Balancing):

Bash
python kafka_worker.py worker-B
📊 Verification & API Endpoints
Produce a Message
Bash
curl -X POST "http://localhost:8000/send" \
     -H "Content-Type: application/json" \
     -d '{"message": "Hello Architecture", "key": "user-100", "mode": "kafka"}'
Inspect Live Metrics
Navigate to http://localhost:8000/stats to view the global scoreboard managed by Redis:

JSON
{
  "counters": {
    "messages_http_received": 5,
    "messages_kafka_produced": 5,
    "messages_kafka_consumed": 5
  },
  "workers_alive": {
    "worker-A": "13:44:33",
    "worker-B": "13:44:35"
  }
}
Inspect via Redis CLI
Bash
docker exec -it kafka_lab_redis redis-cli
127.0.0.1:6379> KEYS *
127.0.0.1:6379> GET messages:kafka:consumed
🧠 Architectural Q&A (Deep Dive)
1. What is the limitation of printing directly in the FastAPI terminal?
Printing directly inside the web server forces synchronous blocking behavior if any complex processing or formatting is involved. Furthermore, it introduces a Single Point of Failure (SPOF); messages live solely in volatile memory, meaning any application crash or power loss results in permanent data destruction. It also prohibits horizontal scaling.

2. What improves and what remains problematic when communicating via raw TCP?
Improvements: Separation of concerns is achieved. The web server shifts the processing load to an external process, freeing its threads to accept new HTTP requests.

Remaining Problems: It creates a tight coupling dependency. If the target TCP socket is offline or slow, the web server fails instantly (Connection Refused). Raw TCP lacks a built-in buffer mechanism; a spike in traffic will overflow the receiving process and drop packets.

3. What does Kafka bring that a simple TCP connection lacks?
Kafka introduces an intermediate, asynchronous storage abstraction layer. It guarantees Decoupling (producers and consumers never know about each other), Persistence (messages are safely committed to disk), and Buffering/Replayability (consumers can pull data at their own pace and re-read historical logs by shifting offsets).

4. What exact problem does a Consumer Group solve?
It inherently solves Horizontal Scalability and Load Balancing. By subscribing multiple workers under the same group_id, Kafka automatically orchestrates partition assignment. This ensures that work is distributed evenly and no two workers process duplicate messages, maximizing parallel compute power.

5. When does a Rebalance occur?
A rebalance is triggered by Kafka whenever the topology of a consumer group changes:

A new worker joins the group.

An active worker gracefully leaves or abruptly crashes.

A worker fails to send a background heartbeat within the session_timeout window due to a blocked main thread.

6. Why did a failure to commit cause the message to reappear?
Kafka tracks a consumer group's progress via Offsets. When a message is read, Kafka expects an explicit confirmation (commit). If a worker executes the logic but crashes before committing, Kafka assumes the message was never successfully processed. Upon restart or rebalance, the consumer is assigned the old uncommitted offset, leading to re-delivery.

7. Why is a worker idempotent design necessary?
In distributed environments, network partitions or pre-commit failures make At-least-once delivery inevitable. Since Kafka may deliver the same message twice, the worker must be Idempotent—it must track processed message IDs (e.g., via a unique UUID) to ensure that processing a duplicate payload multiple times results in a single, identical state change without corrupting data.

8. Why is the Message Key crucial in Kafka?
Keys determine routing via a hashing algorithm. All messages sharing the same key are guaranteed to land on the exact same partition. Because Kafka only guarantees strict chronological ordering within a single partition, using keys ensures that sequential state updates for a specific entity (e.g., a single user account) are processed sequentially, preventing race conditions.

9. Are consumed messages immediately deleted from Kafka?
No. Kafka is a persistent log, not a transient queue. Messages remain on disk regardless of whether they have been consumed by 0 or 100 workers. Deletion is governed strictly by the topic's Retention Policy, which can be time-based (e.g., delete after 7 days) or size-based (e.g., delete when partition exceeds 50GB).

10. What specific role did Redis play in this project?
Redis acted as a centralized, high-performance Scoreboard and Telemetry Layer. It did not broker messages, but served as a lightweight, in-memory repository where independent web layers and background workers recorded live atomic metrics (counters) and periodic heartbeats (last_seen) to facilitate zero-latency monitoring.

11. Which parts of this system could be moved to another machine?
Every single component. Because all connections are established via network layers (TCP/IP strings and host ports), FastAPI, the Kafka brokers, the Redis instance, and individual Worker instances can all reside on physically separate servers across a cluster or cloud environment without modifying core logic.

12. To make the API faster, which tasks should be async and which should move to workers?
Keep Async on API: Lightweight tasks requiring fast execution like request payload validation, pushing data to the network buffer via producer.send_and_wait(), and firing atomic statistical increments to Redis.

Move to Workers: Any operation that blocks execution or introduces unpredictable latency, including sending emails/SMS notifications, processing data streams, writing heavy batch transactions to persistent relational databases (like PostgreSQL), or handling computational image/file manipulation.
