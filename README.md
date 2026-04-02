# kafkatx — Kafka Transactions Demo with Spring Boot

A minimal Spring Boot application demonstrating **Kafka producer transactions** — how messages are atomically committed or rolled back, how offsets behave, and how to observe the difference using Kafka UI.

---

## What This Project Does

On startup, `MyService.sendStuff()` runs and:

1. Sends `"Hello"` to `newTopic222`
2. Waits 60 seconds
3. Sends `"Hello2"` to `newTopic222`
4. Waits 60 seconds
5. Sends `"Hello3"` to `newTopic222`
6. Throws a `RuntimeException` — simulating a failure

Because the method is annotated with `@Transactional` and a `KafkaTransactionManager` is wired in, **all three messages are rolled back**. None are visible to `read_committed` consumers.

The 60-second sleeps are intentional — they let you open Kafka UI during the transaction and observe the messages in-flight (uncommitted) using `read_uncommitted` isolation level.

---

## Architecture

```
┌──────────────────────────────────┐
│         Spring Boot App          │
│                                  │
│  CommandLineRunner               │
│       └─▶ MyService              │
│              └─▶ KafkaTemplate   │
│                    │             │
│          KafkaTransactionManager │
│          (wraps @Transactional)  │
└──────────────┬───────────────────┘
               │ PLAINTEXT :9092
               ▼
┌──────────────────────────────────┐
│         Kafka Broker (KRaft)     │
│                                  │
│  Topic: newTopic222              │
│  Transaction Coordinator         │  ◀─── lives here, inside the broker
└──────────────────────────────────┘
               │ INTERNAL :29092
               ▼
┌──────────────────────────────────┐
│           Kafka UI               │
│   http://localhost:8080          │
└──────────────────────────────────┘
```

---

## Where Does the Transaction Coordinator Live?

**Inside the Kafka broker** — not in your Java application.

When a producer is configured with a `transactional.id`, Kafka assigns it to a **Transaction Coordinator**: a special component that runs as part of a broker. It is responsible for:

| Responsibility | Details |
|---|---|
| Registering the transaction | When `beginTransaction()` is called |
| Tracking which partitions are involved | As messages are sent to topics |
| Writing to `__transaction_state` | An internal Kafka topic that durably stores transaction state |
| Committing or aborting | When the producer calls `commitTransaction()` or `abortTransaction()` |

The coordinator is selected deterministically based on the `transactional.id`:

```
coordinatorPartition = hash(transactional.id) % numPartitionsOf(__transaction_state)
```

The broker that leads that partition **is** the Transaction Coordinator for your producer.

### What your Java app actually does

Your app holds only a **producer-side transaction handle**. The sequence is:

```
Producer (Java)                     Transaction Coordinator (Kafka Broker)
─────────────────                   ──────────────────────────────────────
initTransactions()          ──▶     Register transactional.id
beginTransaction()          ──▶     Open transaction, assign PID + epoch
send("Hello")               ──▶     Buffer in broker, mark partition in tx
send("Hello2")              ──▶     Buffer in broker
send("Hello3")              ──▶     Buffer in broker
abortTransaction()          ──▶     Write ABORT marker to all partitions
                                    Consumers with read_committed skip them
```

On `RuntimeException`, Spring's `KafkaTransactionManager` calls `abortTransaction()` on your behalf.

---

## Offset Behaviour After Rollback

Kafka offsets are **always sequential and never reused**, even for aborted messages:

```
offset 0 → "Hello"        ← aborted, hidden from read_committed consumers
offset 1 → "Hello2"       ← aborted, hidden from read_committed consumers
offset 2 → "Hello3"       ← aborted, hidden from read_committed consumers
offset 3 → next message   ← read_committed consumer sees this at offset 3
```

This is why `read_uncommitted` is useful for debugging — you see the full log including gaps caused by aborted transactions.

---

## Isolation Levels

| Level | Sees aborted messages? | Use case |
|---|---|---|
| `read_committed` | No | Production consumers |
| `read_uncommitted` | Yes (as aborted) | Debugging, observability |

---

## Stack

- Java 21
- Spring Boot
- Spring Kafka (`KafkaTemplate`, `KafkaTransactionManager`)
- Apache Kafka (KRaft mode, no Zookeeper)
- Kafka UI (provectuslabs/kafka-ui)
- Docker Compose

---

## Running Locally

### Prerequisites

- Docker Desktop
- Java 21+
- Maven

### Start infrastructure

```bash
docker compose up -d
```

- Kafka broker: `localhost:9092`
- Kafka UI: `http://localhost:8080`

### Run the app

```bash
./mvnw spring-boot:run
```

The app connects to `localhost:9092`, sends three messages inside a transaction, then rolls back after ~2 minutes.

---

## Observing the Transaction in Kafka UI

1. Open `http://localhost:8080`
2. Go to **Topics** → `newTopic222` → **Messages**
3. Set **Isolation Level** to `read_uncommitted`
4. During the 60-second sleep windows you will see `"Hello"` and `"Hello2"` appear as in-flight (uncommitted) messages
5. After the `RuntimeException` fires, switch to `read_committed` — the messages disappear (aborted)
6. Offsets remain, creating gaps in the `read_committed` view

---

## Key Configuration

### `KafkaSetupConfiguration.java`

```java
ProducerConfig.TRANSACTIONAL_ID_CONFIG, "mydemotx"
```

This single property enables transactional mode on the producer. Without it, `@Transactional` has no effect on Kafka — messages are sent immediately and permanently.

### `KafkaTransactionManager`

Bridges Spring's `@Transactional` AOP with Kafka's native transaction API. When the annotated method throws, Spring calls `abortTransaction()` on the Kafka producer automatically.

---

## Project Structure

```
src/
├── main/
│   ├── java/com/elzakaria/kafkatx/
│   │   ├── KafkatxApplication.java          # Spring Boot entry point
│   │   ├── KafkaSetupConfiguration.java     # ProducerFactory, KafkaTemplate, KafkaTransactionManager
│   │   └── TestRun.java                     # CommandLineRunner + transactional MyService
│   └── resources/
│       └── application.properties
compose.yaml                                 # Kafka (KRaft) + Kafka UI
```