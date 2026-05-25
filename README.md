# Kafka Learning Project 🚀

A simple Java project to understand how Apache Kafka works — no Spring, just the raw Kafka client.

## Project Structure

```
kafka/
├── docker-compose.yml              ← Starts Kafka + optional UI
├── pom.xml                         ← Maven build file
└── src/main/java/com/example/kafka/
    ├── config/
    │   └── KafkaConfig.java        ← Broker address, topic name, group ID
    ├── producer/
    │   └── SimpleProducer.java     ← Sends 10 messages to Kafka
    └── consumer/
        └── SimpleConsumer.java     ← Reads messages from Kafka (poll loop)
```

## Core Concepts Covered

| Concept | Where to look |
|---|---|
| Producer config & serializers | `SimpleProducer.java` lines 20-32 |
| ProducerRecord (topic/key/value) | `SimpleProducer.java` lines 50-55 |
| Async send + callback | `SimpleProducer.java` lines 58-67 |
| Keys → partition routing | `SimpleProducer.java` line 46 |
| Consumer config & deserializers | `SimpleConsumer.java` lines 21-40 |
| `auto.offset.reset` | `SimpleConsumer.java` line 36 |
| poll() loop | `SimpleConsumer.java` lines 65-82 |
| Manual vs auto offset commit | `SimpleConsumer.java` line 13 (`MANUAL_COMMIT`) |
| Graceful shutdown (wakeup) | `SimpleConsumer.java` lines 54-60 |

---

## Step 1 — Start Kafka with Docker

```bash
# Install Docker if not already installed
sudo apt update && sudo apt install -y docker.io docker-compose
sudo systemctl start docker
sudo usermod -aG docker $USER   # optional: run docker without sudo (re-login after)

# Start Kafka
cd /home/user/kafka
docker-compose up -d

# Verify Kafka is running
docker ps
docker logs kafka --tail 20
```

Kafka UI (optional) → open http://localhost:8080 in your browser.

---

## Step 2 — Build the Project

```bash
cd /home/user/kafka
mvn clean package -q
```

---

## Step 3 — Run the Consumer (Terminal 1)

Start the consumer FIRST so it's ready to receive messages.

```bash
java -cp "target/libs/*:target/kafka-demo-1.0-SNAPSHOT.jar" \
     com.example.kafka.consumer.SimpleConsumer
```

You'll see it waiting: `No new messages... waiting`

---

## Step 4 — Run the Producer (Terminal 2)

Open a second terminal and run:

```bash
cd /home/user/kafka
java -cp "target/libs/*:target/kafka-demo-1.0-SNAPSHOT.jar" \
     com.example.kafka.producer.SimpleProducer
```

Watch Terminal 1 — messages will appear as they are produced!

---

## Experiments to Try

### 1. Replay messages (restart consumer from beginning)
Stop the consumer, then restart with a new group ID:
```bash
# Edit KafkaConfig.java — change GROUP_ID to "demo-group-2"
# Then rebuild and restart the consumer
mvn package -q && java -cp "target/libs/*:target/kafka-demo-1.0-SNAPSHOT.jar" \
     com.example.kafka.consumer.SimpleConsumer
```
It will replay all 10 messages from the start!

### 2. Try manual offset commit
In `SimpleConsumer.java`, change line 13 to:
```java
private static final boolean MANUAL_COMMIT = true;
```
Rebuild and run — notice the `Offsets committed manually` log after each batch.

### 3. Inspect partitions via Kafka CLI
```bash
# List topics
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 --list

# Describe our topic (see partitions & leader)
docker exec kafka kafka-topics \
  --bootstrap-server localhost:9092 --describe --topic learning-kafka

# Read messages directly from the CLI
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic learning-kafka --from-beginning
```

### 4. See consumer group offsets
```bash
docker exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group demo-group
```
The `LAG` column shows how many messages behind the consumer is.

---

## Stop Kafka

```bash
docker-compose down
```
