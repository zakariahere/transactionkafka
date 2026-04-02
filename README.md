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

## Kafka Internal Topics for Transactions

Kafka uses two internal topics behind the scenes when transactions are in play. You can see them in Kafka UI under **Topics** — they are prefixed with `__`.

### `__transaction_state`

This is the **Transaction Coordinator's journal**. Every state change of a transaction is durably written here:

| Event | What gets written |
|---|---|
| `initTransactions()` | Producer registered with its `transactional.id`, PID, and epoch |
| `beginTransaction()` | Transaction opened |
| Messages sent | Which topic-partitions are enrolled in the transaction |
| `commitTransaction()` | `COMMIT` marker written |
| `abortTransaction()` | `ABORT` marker written |

It has **50 partitions by default**. The specific partition that owns your producer is determined by:

```
partition = hash(transactional.id) % 50
```

The broker leading that partition **is** your Transaction Coordinator.

> In Kafka UI you can browse `__transaction_state` but its content is binary/internal — not human-readable directly.

### `__consumer_offsets`

Stores committed consumer group offsets. Not strictly transaction-specific, but relevant here because `read_committed` consumers only advance their offset past messages once the transaction they belong to is **committed or aborted** — they wait on the `__transaction_state` to confirm the outcome before surfacing the next offset.

### Visualised together

```
Producer                Broker
────────                ──────────────────────────────────────────
send("Hello")    ──▶   write to newTopic222 partition
                        write enrollment to __transaction_state

RuntimeException ──▶   abortTransaction()
                        write ABORT to __transaction_state
                        write ABORT marker to newTopic222

Consumer (read_committed)
  reads __transaction_state → sees ABORT → skips offsets 0,1,2
  resumes at offset 3
```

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

## Transaction Timeout — Watch Out

This is one of the most dangerous misconfiguration traps in Kafka transactions.

### `transaction.timeout.ms` (producer-side)

Set via `ProducerConfig.TRANSACTION_TIMEOUT_CONFIG`. **Default: 60,000 ms (1 minute).**

This is the maximum time the Transaction Coordinator will wait for the producer to commit or abort before it **automatically aborts the transaction on your behalf**. If your business logic inside a `@Transactional` method takes longer than this, Kafka silently aborts mid-flight — even if your producer is still alive and sending messages.

**Why this demo is affected:** `sendStuff()` sleeps for 2× 60 seconds (~2 minutes total). With the default timeout, the broker aborts the transaction after the first 60 seconds — before `"Hello2"` is even sent.

### `transaction.max.timeout.ms` (broker-side)

**Default: 900,000 ms (15 minutes).** The broker hard cap. Any producer requesting a `transaction.timeout.ms` above this value will be **rejected at `initTransactions()` time** with an error.

The absolute maximum value the broker will ever accept is `Integer.MAX_VALUE` ms (~24.8 days) — but setting it that high is extremely dangerous as stuck transactions would hold open offsets and block `read_committed` consumers for days.

### Safe configuration guidelines

| Scenario | Recommended timeout |
|---|---|
| Fast producers (normal case) | 60,000 ms (default) |
| Slow business logic / batch processing | Set explicitly, e.g. 300,000 ms |
| This demo (2× 60s sleeps) | At least 150,000 ms |
| Never do this | Blindly setting `Integer.MAX_VALUE` |

```java
// In KafkaSetupConfiguration.java — set this if your transaction takes > 1 minute
ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 300_000 // 5 minutes
```

> **Rule of thumb:** set `transaction.timeout.ms` to slightly longer than your worst-case transaction duration, and keep `transaction.max.timeout.ms` on the broker as tight as your use case allows.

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