# Kafka Rider Updates Demo (Node.js)

A minimal Node.js application built with [KafkaJS](https://kafka.js.org/) (`^2.2.4`) that demonstrates core **Apache Kafka** concepts—topics, partitions, producers, consumers, and consumer groups—through an interactive rider location-update stream.

---

## What is Apache Kafka?

**Apache Kafka** is an open-source, distributed event-streaming platform designed for high-throughput, fault-tolerant, real-time data pipelines and event-driven systems. Instead of services communicating directly in tightly coupled request/response calls, applications publish streams of events (messages) to Kafka, and other applications read and process those events independently.

### Core Concepts

| Concept | Description |
| :--- | :--- |
| **Broker** | A single Kafka server that stores events and serves producer/consumer requests. Multiple brokers form a **cluster**. |
| **Topic** | A named category or feed to which events are published (similar to a log or table name). |
| **Partition** | An ordered, immutable sequence of records inside a topic. Topics are split into partitions to enable parallel processing and horizontal scaling. |
| **Offset** | A unique sequential ID assigned to each message within a partition. Consumers track offsets to know which messages have already been read. |
| **Producer** | A client application that writes (publishes) messages to a Kafka topic. |
| **Consumer** | A client application that reads (subscribes to) messages from one or more topics. |
| **Consumer Group** | A set of consumers sharing a `groupId` that cooperate to read a topic. Each partition is consumed by **at most one consumer per group**, allowing load balancing within a group and independent fan-out across different groups. |
| **Message Key** | An optional identifier attached to a message used for ordering and routing messages to partitions. |
| **KRaft / ZooKeeper** | Kafka's metadata coordination layer. Modern Kafka uses **KRaft** (built-in Raft consensus) and no longer requires Apache ZooKeeper. |

### How Those Concepts Map to This Project

| Kafka Concept | Value / Location in This Repo |
| :--- | :--- |
| Broker address | `localhost:9092` ([client.js](./client.js)) |
| Client ID | `my-node-app` ([client.js](./client.js)) |
| Topic | `rider-updates` ([admin.js](./admin.js)) |
| Partitions | `2` — Partition `0` for `"north"`, Partition `1` for all other locations ([producer.js](./producer.js)) |
| Message key | `"location-update"` ([producer.js](./producer.js)) |
| Message payload | JSON: `{ "name": "<riderName>", "location": "<location>" }` |
| Consumer group | Passed as CLI argument `process.argv[2]` ([consumer.js](./consumer.js)) |
| Offset reset policy | `fromBeginning: true` (reads existing messages from the start for a new group) |

---

## Architecture

```mermaid
flowchart LR
    P["Producer CLI<br/>(producer.js)"] -->|location == 'north'| P0["Partition 0<br/>(rider-updates)"]
    P -->|other locations| P1["Partition 1<br/>(rider-updates)"]

    subgraph Topic["Kafka Broker (localhost:9092)"]
        P0
        P1
    end

    P0 --> C1["Consumer Group A<br/>(e.g., user-1)"]
    P1 --> C1
    P0 --> C2["Consumer Group B<br/>(e.g., analytics)"]
    P1 --> C2
```

- **Same consumer group**: Start two consumers with the same `groupId` (e.g., `user-1`). Kafka assigns Partition `0` to one consumer and Partition `1` to the other, splitting the workload.
- **Different consumer groups**: Start consumers with different `groupId` values (e.g., `user-1` and `analytics`). Each group receives **all** messages independently.

---

## Project Structure

```text
Kafka/
├── .gitignore          # Files and folders excluded from Git
├── README.md           # Project documentation and Kafka overview
├── package.json        # Project metadata and KafkaJS dependency
├── package-lock.json   # Locked dependency tree for reproducible installs
├── client.js           # Shared KafkaJS client configuration
├── admin.js            # Creates the "rider-updates" topic with 2 partitions
├── producer.js         # Interactive CLI producer reading rider updates from stdin
└── consumer.js         # Consumer subscribing to "rider-updates" for a given group ID
```

### File Details

- **[client.js](./client.js)** — Initializes and exports a single `Kafka` instance from `kafkajs` configured with `clientId: "my-node-app"` and `brokers: ["localhost:9092"]`.
- **[admin.js](./admin.js)** — Uses `kafka.admin()` to create the `rider-updates` topic with `numPartitions: 2`, then disconnects.
- **[producer.js](./producer.js)** — Opens an interactive `readline` prompt (`> `). Each line is parsed as `<riderName> <location>`. Messages with location `north` (case-insensitive) are sent to partition `0`; all other locations go to partition `1`. Closing stdin (`Ctrl+C` / `Ctrl+D`) disconnects the producer.
- **[consumer.js](./consumer.js)** — Takes a `groupId` from `process.argv[2]`, connects to Kafka, subscribes to `rider-updates` with `fromBeginning: true`, and logs each message as:
  ```text
  <group>: [rider-updates]: PART:<partition>: {"name":"...","location":"..."}
  ```

---

## Prerequisites

- **Node.js** (v14+ recommended) and **npm**
- **Apache Kafka** running locally on `localhost:9092` (e.g., via Docker)

---

## Quick Start

### 1. Start a Local Kafka Broker (Docker)

Run a single-node Kafka broker in KRaft mode:

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
```

### 2. Install Dependencies

```bash
npm install
```

### 3. Create the Topic

```bash
node admin.js
```

This creates the `rider-updates` topic with `2` partitions.

### 4. Start Consumer(s)

Open a terminal and pass a consumer group ID as the argument:

```bash
node consumer.js user-1
```

To observe **load balancing**, open a second terminal with the same group ID:

```bash
node consumer.js user-1
```

To observe **pub/sub broadcasting**, open a terminal with a different group ID:

```bash
node consumer.js analytics
```

### 5. Start the Producer and Send Messages

Open another terminal:

```bash
node producer.js
```

At the `> ` prompt, enter a rider name and location separated by a space:

```text
> alice north
> bob south
> charlie east
```

Example output in the consumer terminal:

```text
user-1: [rider-updates]: PART:0: {"name":"alice","location":"north"}
user-1: [rider-updates]: PART:1: {"name":"bob","location":"south"}
user-1: [rider-updates]: PART:1: {"name":"charlie","location":"east"}
```

Notice that `alice north` is routed to **PART:0**, while `bob south` and `charlie east` are routed to **PART:1**.

---

## Stopping & Cleanup

- Stop the producer/consumer processes with `Ctrl+C`.
- Stop and remove the Docker container when done:
  ```bash
  docker stop kafka && docker rm kafka
  ```

---

## Notes & Known Quirks

- **`admin.js`**: `admin.connect()` is called without `await`, which can cause a race condition on slower connections (and its log line contains a minor typo: `"Adming Connection Success..."`). Awaiting `await admin.connect()` is recommended if you run into connection issues.
- **`producer.js`**: Expects input in `<riderName> <location>` format. Submitting an empty line or omitting the location will throw a `TypeError` because `location` is `undefined`.
- **`consumer.js`**: Requires a consumer group ID as a command-line argument (e.g., `node consumer.js user-1`).
- **`package.json`**: The `"main"` field defaults to `"index.js"`, which does not exist in this repository. Run `admin.js`, `consumer.js`, and `producer.js` directly with `node`.
