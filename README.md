# Logistics-Gateway: Distributed Telemetry System
[![Technology: Kafka](https://img.shields.io/badge/Streaming-Apache_Kafka-black?style=flat-square&logo=apachekafka)](https://kafka.apache.org/)
[![Language: Python](https://img.shields.io/badge/Language-Python_3.9+-blue?style=flat-square&logo=python)](https://www.python.org/)
[![Infrastructure: Docker](https://img.shields.io/badge/Infrastructure-Docker-blue?style=flat-square&logo=docker)](https://www.docker.com/)

## 1. Executive Summary
The **Logistics-Gateway** is a distributed event-streaming prototype designed to handle real-time vehicle telemetry. The system demonstrates the use of a **commit-log architecture** to ensure data persistence, horizontal scalability via consumer groups, and strict message ordering through keyed partitioning.

---

## 2. System Architecture
The system follows a decoupled producer-consumer pattern mediated by a Kafka broker.



### 2.1 Topology
* **Topic:** `telemetry.raw`
    * **Partitions:** 3 (The unit of parallelism)
    * **Replication Factor:** 1 (Optimized for development cluster)
* **Producer:** Emulates vehicle IoT sensors using keyed messaging for ordering guarantees.
* **Consumer Group:** `logistics-monitoring-group` (Implements the competing consumers pattern).

### 2.2 Data Schema
All events are serialized as JSON payloads:
```json
{
  "truck_id": "string",
  "speed": "integer",
  "status": "string",
  "timestamp": "long"
}
```
## 3. Technical Implementation Details
### 3.1 Deterministic Partitioning (Keyed Messaging)
To maintain temporal consistency, we utilize the truck_id as the message key.

Engineering Decision: By hashing the key, Kafka ensures that all telemetry for a specific vehicle is routed to the same partition. This guarantees that updates are processed in the exact order they were generated, preventing "race conditions" where an older location update could overwrite a newer one.

### 3.2 Resilience & Error Handling
Offset Commitment: The consumer utilizes auto.offset.reset: earliest. This ensures that if the service is offline, it will "catch up" by reading from the last committed checkpoint upon restart.

Exception Shielding (Poison Pill): Implemented a try-except wrapper around the JSON deserializer. This prevents a "Crash Loop" where a single malformed message stops the entire consumer group.

Rebalancing: The system leverages Kafka's group coordinator to automatically redistribute partitions when consumer instances scale up or fail.

## 4. Operational Guide
### 4.1 Infrastructure Provisioning
The environment is containerized via Docker.

Bash
## Start Broker and Zookeeper
docker-compose up -d

## Create the telemetry topic with 3 partitions
docker exec -it <container_name_or_id> kafka-topics --bootstrap-server localhost:9092 --create --topic telemetry.raw --partitions 3 --replication-factor 1
### 4.2 Running the Services
Producer: python producer.py (Simulates multiple trucks sending telemetry).

Consumers: Run python consumer.py in multiple terminals to observe horizontal scaling.

## 5. Performance Observations
Scalability: With 3 partitions, the system successfully supports up to 3 concurrent consumers in a single group.

Fault Tolerance: On consumer failure, the broker successfully reassigns orphaned partitions to healthy members within the heartbeat timeout period.

Persistence: Data is retained on disk according to the broker's retention policy, allowing for historical re-processing.

## 6. Future Roadmap
[ ] Dead Letter Queue (DLQ): Route malformed JSON to a telemetry.failed topic for offline inspection.

[ ] Protobuf Integration: Replace JSON with Protocol Buffers for reduced payload size and schema evolution.

[ ] Stream Analytics: Implement windowed averages using KSQL to detect erratic driving patterns.

Developed by Natan Telles