# Mafka Broker

A minimal log-based message broker (Kafka-style) built with Spring Boot. Supports topics, partitions, produce/consume over HTTP, and persistent file storage.

## Requirements

- Java 17+
- Maven (or use the included wrapper)

## Run

```bash
# Windows (CMD or PowerShell)
mvnw.cmd spring-boot:run

# Linux / macOS
./mvnw spring-boot:run
```

Server starts at **http://localhost:8080**.

## API

### Create topic

```http
POST /topics?name=orders&partitions=3
```

### Produce message

```http
POST /produce
Content-Type: application/json

{
  "topic": "orders",
  "key": "order1",
  "value": "created"
}
```

Returns the offset (long).

### Consume messages

```http
GET /consume?topic=orders&partition=0&offset=0
```

Returns a list of message strings (offset|timestamp|key|value per line).

## Shell commands (throughput tests)

If you run with Spring Shell, you get an interactive prompt. Useful commands:

- **throughput** – Sequential write then read test.  
  `throughput writes 1000 partitions 3 runs 5`
- **throughput-concurrent** – Producer and consumer run at the same time for N seconds.  
  `throughput-concurrent durationSec 10 partitions 3`
- **exit** or **Ctrl+C** – Exit the shell.

## Project layout

- `controller/` – REST: topics, produce, consume
- `service/` – Broker, storage, partitions, topic metadata
- `shell/` – Throughput test commands
- `modal/` – Request/response models

Data is stored under `mafka_data/<topic>/partition-<n>.log` (append-only logs).
