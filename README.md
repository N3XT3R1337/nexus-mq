<p align="center">
  <img src="https://capsule-render.vercel.app/api?type=waving&color=0:0a0a0f,50:6366f1,100:22d3ee&height=220&section=header&text=NEXUS-MQ&fontSize=80&fontColor=ffffff&fontAlignY=35&desc=Distributed%20Message%20Queue%20Engine&descSize=20&descAlignY=55&animation=fadeIn" width="100%" alt="Nexus-MQ Banner"/>
</p>

<p align="center">
  <a href="https://github.com/N3XT3R1337/nexus-mq">
    <img src="https://readme-typing-svg.herokuapp.com?font=JetBrains+Mono&weight=700&size=24&duration=3000&pause=1000&color=6366F1&center=true&vCenter=true&multiline=true&repeat=true&width=700&height=80&lines=Exactly-Once+Delivery+%E2%80%A2+Raft+Consensus;Partition+Rebalancing+%E2%80%A2+Zero+Dependencies" alt="Typing SVG"/>
  </a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"/>
  <img src="https://img.shields.io/badge/Vue.js-3.4+-4FC08D?style=for-the-badge&logo=vuedotjs&logoColor=white" alt="Vue.js"/>
  <img src="https://img.shields.io/badge/TypeScript-5.0+-3178C6?style=for-the-badge&logo=typescript&logoColor=white" alt="TypeScript"/>
  <img src="https://img.shields.io/badge/FastAPI-0.104+-009688?style=for-the-badge&logo=fastapi&logoColor=white" alt="FastAPI"/>
  <img src="https://img.shields.io/badge/Docker-Ready-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker"/>
  <img src="https://img.shields.io/badge/License-MIT-22d3ee?style=for-the-badge" alt="License"/>
</p>

<br/>

<table align="center">
  <tr>
    <td align="center"><b>🔥 10,000+</b><br/><sub>Lines of Code</sub></td>
    <td align="center"><b>⚡ 100K+</b><br/><sub>Messages/sec</sub></td>
    <td align="center"><b>🎯 Exactly-Once</b><br/><sub>Delivery Guarantee</sub></td>
    <td align="center"><b>🔄 Raft</b><br/><sub>Consensus Protocol</sub></td>
    <td align="center"><b>🧪 60+</b><br/><sub>Test Cases</sub></td>
    <td align="center"><b>📦 Zero</b><br/><sub>External MQ Deps</sub></td>
  </tr>
</table>

<br/>

> **Nexus-MQ** is a production-grade distributed message queue built entirely from scratch in Python. No Kafka, no RabbitMQ — just raw asyncio TCP, binary protocols, and Raft consensus. Designed for high throughput, exactly-once delivery, and operational simplicity.

---

## 📑 Table of Contents

- [Features](#-features)
- [Architecture](#-architecture)
- [Quick Start](#-quick-start)
- [Project Structure](#-project-structure)
- [Tech Stack](#-tech-stack)
- [Configuration](#-configuration)
- [API Reference](#-api-reference)
- [Dashboard](#-dashboard)
- [Testing](#-testing)
- [Docker Deployment](#-docker-deployment)
- [License](#-license)

---

## ✨ Features

<table>
  <tr>
    <td width="50%">
      <h3>🏗️ Core Engine</h3>
      <ul>
        <li><b>Append-Only Commit Log</b> — Binary segment files with CRC32 checksums, sparse indexing, and automatic rotation</li>
        <li><b>Partitioned Topics</b> — Configurable partition count with round-robin and key-based distribution</li>
        <li><b>Binary Wire Protocol</b> — Custom framed TCP protocol with magic bytes, correlation IDs, and msgpack serialization</li>
        <li><b>Log Compaction</b> — Key-based compaction, tombstone handling, and time/size retention policies</li>
      </ul>
    </td>
    <td width="50%">
      <h3>🤝 Consensus & Clustering</h3>
      <ul>
        <li><b>Raft Leader Election</b> — Full Raft implementation with term management, pre-vote protocol, and leadership transfer</li>
        <li><b>Log Replication</b> — Leader-to-follower replication with ISR tracking and high watermark advancement</li>
        <li><b>Failure Detection</b> — Phi-accrual failure detector with health history tracking</li>
        <li><b>Cluster Membership</b> — Dynamic join/leave with Raft-based membership changes</li>
      </ul>
    </td>
  </tr>
  <tr>
    <td width="50%">
      <h3>📤 Producer</h3>
      <ul>
        <li><b>Record Batching</b> — Configurable batch size and linger time for throughput optimization</li>
        <li><b>Compression</b> — zlib compression with multiple levels (fast, balanced, best)</li>
        <li><b>Idempotent Delivery</b> — Producer IDs and sequence numbers for exactly-once semantics</li>
        <li><b>Automatic Retries</b> — Exponential backoff with jitter for transient failures</li>
      </ul>
    </td>
    <td width="50%">
      <h3>📥 Consumer</h3>
      <ul>
        <li><b>Consumer Groups</b> — Cooperative rebalancing with sticky partition assignment</li>
        <li><b>Offset Management</b> — Auto-commit and manual commit to internal __consumer_offsets topic</li>
        <li><b>Delivery Modes</b> — At-most-once, at-least-once, and exactly-once delivery guarantees</li>
        <li><b>Session Management</b> — Heartbeat-based membership with configurable timeouts</li>
      </ul>
    </td>
  </tr>
  <tr>
    <td width="50%">
      <h3>🛡️ Reliability</h3>
      <ul>
        <li><b>Dead Letter Queue</b> — Automatic DLQ routing after configurable retry attempts</li>
        <li><b>Retry Policies</b> — Exponential, linear, and fixed-delay retry with circuit breaker</li>
        <li><b>Backpressure</b> — Token bucket and sliding window rate limiting with flow control</li>
        <li><b>Message Redrive</b> — Replay DLQ messages back to original topics</li>
      </ul>
    </td>
    <td width="50%">
      <h3>📊 Observability</h3>
      <ul>
        <li><b>Real-Time Metrics</b> — Messages/sec, p99 latency, consumer lag, replication lag</li>
        <li><b>Admin REST API</b> — Full CRUD for topics, consumer groups, brokers, and DLQ</li>
        <li><b>Vue 3 Dashboard</b> — Live cluster visualization with throughput and lag charts</li>
        <li><b>Prometheus Export</b> — Native Prometheus metrics endpoint</li>
      </ul>
    </td>
  </tr>
</table>

---

## 🏛️ Architecture

<details>
<summary><b>Click to expand system architecture</b></summary>
<br/>

```mermaid
graph TB
    subgraph Producers
        P1[Producer 1]
        P2[Producer 2]
        P3[Producer N]
    end

    subgraph Nexus-MQ Cluster
        subgraph Broker1[Broker 1 - Leader]
            B1_RAFT[Raft Node]
            B1_CTRL[Controller]
            B1_TOPIC[Topic Manager]
            B1_PART[Partitions]
            B1_LOG[Commit Log]
            B1_IDX[Index]
        end

        subgraph Broker2[Broker 2 - Follower]
            B2_RAFT[Raft Node]
            B2_REPL[Replication]
            B2_PART[Partitions]
            B2_LOG[Commit Log]
        end

        subgraph Broker3[Broker 3 - Follower]
            B3_RAFT[Raft Node]
            B3_REPL[Replication]
            B3_PART[Partitions]
            B3_LOG[Commit Log]
        end

        B1_RAFT <-->|Raft Consensus| B2_RAFT
        B1_RAFT <-->|Raft Consensus| B3_RAFT
        B2_RAFT <-->|Raft Consensus| B3_RAFT

        B1_PART -->|Replicate| B2_REPL
        B1_PART -->|Replicate| B3_REPL
    end

    subgraph Infrastructure
        BP[Backpressure Controller]
        DLQ[Dead Letter Queue]
        MET[Metrics Collector]
        ADMIN[Admin API - FastAPI]
        DASH[Vue 3 Dashboard]
    end

    subgraph Consumers
        subgraph CG1[Consumer Group A]
            C1[Consumer 1]
            C2[Consumer 2]
        end
        subgraph CG2[Consumer Group B]
            C3[Consumer 3]
            C4[Consumer 4]
        end
    end

    P1 & P2 & P3 -->|Binary TCP Protocol| Broker1
    Broker1 --> BP
    Broker1 --> DLQ
    Broker1 --> MET
    MET --> ADMIN
    ADMIN --> DASH
    Broker1 -->|Fetch| CG1 & CG2

    style Broker1 fill:#6366f1,stroke:#4f46e5,color:#fff
    style Broker2 fill:#1e1b4b,stroke:#6366f1,color:#c7d2fe
    style Broker3 fill:#1e1b4b,stroke:#6366f1,color:#c7d2fe
    style DASH fill:#22d3ee,stroke:#06b6d4,color:#000
    style DLQ fill:#ef4444,stroke:#dc2626,color:#fff
    style BP fill:#f59e0b,stroke:#d97706,color:#000
```

```mermaid
sequenceDiagram
    participant P as Producer
    participant B as Broker (Leader)
    participant R as Replica
    participant C as Consumer

    P->>B: ProduceRequest (batch + compression)
    B->>B: Append to Commit Log
    B->>B: CRC32 Checksum
    B->>R: Replicate (AppendEntries)
    R-->>B: ACK
    B->>B: Advance High Watermark
    B-->>P: ProduceResponse (offset)

    C->>B: FetchRequest (offset, max_bytes)
    B-->>C: FetchResponse (records)
    C->>B: OffsetCommit
    B-->>C: OffsetCommitResponse
```

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> Candidate: Election Timeout
    Candidate --> Leader: Majority Votes
    Candidate --> Follower: Higher Term
    Candidate --> Candidate: Split Vote (Retry)
    Leader --> Follower: Higher Term Discovered
    Leader --> [*]: Shutdown
    Follower --> [*]: Shutdown
```

</details>

---

## 🚀 Quick Start

```bash
# Clone and install
pip install -e ".[dev]"

# Start a 3-node cluster
make run-cluster

# Open the dashboard
cd frontend && npm install && npm run dev
```

---

## 📁 Project Structure

```
nexus-mq/
├── nexus_mq/
│   ├── __init__.py
│   ├── cli.py                    # CLI entry point
│   ├── config.py                 # Configuration management
│   ├── protocol/
│   │   ├── frames.py             # Binary TCP frame protocol
│   │   ├── codec.py              # Message serialization + compression
│   │   ├── commands.py           # Request/Response definitions
│   │   └── serialization.py      # Wire format helpers
│   ├── storage/
│   │   ├── segment.py            # Append-only log segments
│   │   ├── commit_log.py         # Commit log with segment management
│   │   ├── index.py              # Sparse offset + time index
│   │   └── compaction.py         # Log compaction + retention
│   ├── consensus/
│   │   ├── raft.py               # Raft consensus protocol
│   │   ├── state_machine.py      # Replicated state machine
│   │   ├── log.py                # Raft log entries
│   │   └── election.py           # Leader election manager
│   ├── broker/
│   │   ├── server.py             # TCP broker server
│   │   ├── partition.py          # Partition management
│   │   ├── topic.py              # Topic management
│   │   ├── replication.py        # Data replication engine
│   │   └── controller.py         # Cluster controller
│   ├── producer/
│   │   ├── client.py             # Producer client
│   │   ├── batcher.py            # Record batching
│   │   ├── compressor.py         # Compression engine
│   │   └── idempotent.py         # Exactly-once producer
│   ├── consumer/
│   │   ├── client.py             # Consumer client
│   │   ├── group.py              # Consumer group coordination
│   │   ├── rebalance.py          # Cooperative rebalancing
│   │   ├── offset.py             # Offset management
│   │   └── delivery.py           # Delivery guarantees
│   ├── backpressure/
│   │   ├── flow_control.py       # Flow control engine
│   │   └── rate_limiter.py       # Token bucket + sliding window
│   ├── dlq/
│   │   ├── dead_letter.py        # Dead letter queue
│   │   └── retry.py              # Retry policies + circuit breaker
│   ├── metrics/
│   │   ├── collector.py          # Metrics collection
│   │   ├── reporter.py           # Prometheus + JSON reporting
│   │   └── histogram.py          # HDR histogram implementation
│   ├── admin/
│   │   ├── api.py                # FastAPI admin application
│   │   ├── routes.py             # REST API endpoints
│   │   └── schemas.py            # Pydantic models
│   └── cluster/
│       ├── membership.py         # Cluster membership
│       ├── health.py             # Health checking + phi-accrual
│       └── metadata.py           # Cluster metadata store
├── frontend/
│   ├── src/
│   │   ├── main.ts
│   │   ├── App.vue
│   │   ├── router/index.ts
│   │   ├── stores/
│   │   ├── views/
│   │   │   ├── DashboardView.vue
│   │   │   ├── TopicsView.vue
│   │   │   ├── TopicDetailView.vue
│   │   │   ├── ConsumersView.vue
│   │   │   ├── BrokersView.vue
│   │   │   └── DLQView.vue
│   │   ├── components/
│   │   ├── api/client.ts
│   │   └── types/index.ts
│   ├── package.json
│   ├── vite.config.ts
│   └── tsconfig.json
├── tests/
│   ├── test_protocol.py
│   ├── test_storage.py
│   ├── test_consensus.py
│   ├── test_broker.py
│   ├── test_producer.py
│   ├── test_consumer.py
│   ├── test_backpressure.py
│   ├── test_dlq.py
│   ├── test_metrics.py
│   ├── test_admin.py
│   ├── test_integration.py
│   └── test_chaos.py
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── pyproject.toml
├── requirements.txt
└── README.md
```

---

## 🛠️ Tech Stack

<p align="center">
  <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"/>
  <img src="https://img.shields.io/badge/AsyncIO-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="AsyncIO"/>
  <img src="https://img.shields.io/badge/FastAPI-009688?style=for-the-badge&logo=fastapi&logoColor=white" alt="FastAPI"/>
  <img src="https://img.shields.io/badge/Pydantic-E92063?style=for-the-badge&logo=pydantic&logoColor=white" alt="Pydantic"/>
  <img src="https://img.shields.io/badge/Vue.js_3-4FC08D?style=for-the-badge&logo=vuedotjs&logoColor=white" alt="Vue 3"/>
  <img src="https://img.shields.io/badge/TypeScript-3178C6?style=for-the-badge&logo=typescript&logoColor=white" alt="TypeScript"/>
  <img src="https://img.shields.io/badge/Vite-646CFF?style=for-the-badge&logo=vite&logoColor=white" alt="Vite"/>
  <img src="https://img.shields.io/badge/Chart.js-FF6384?style=for-the-badge&logo=chartdotjs&logoColor=white" alt="Chart.js"/>
  <img src="https://img.shields.io/badge/Pinia-FFD859?style=for-the-badge&logo=vuedotjs&logoColor=black" alt="Pinia"/>
  <img src="https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker"/>
  <img src="https://img.shields.io/badge/Prometheus-E6522C?style=for-the-badge&logo=prometheus&logoColor=white" alt="Prometheus"/>
  <img src="https://img.shields.io/badge/MsgPack-FF6600?style=for-the-badge" alt="MsgPack"/>
</p>

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Consensus** | Custom Raft (asyncio) | Leader election, log replication |
| **Transport** | asyncio TCP | Binary framed wire protocol |
| **Storage** | Binary segments + sparse index | Append-only commit log with CRC32 |
| **Serialization** | msgpack + zlib | Message encoding and compression |
| **Admin API** | FastAPI + Pydantic | RESTful management interface |
| **Frontend** | Vue 3 + TypeScript + Vite | Real-time cluster dashboard |
| **Charts** | Chart.js + vue-chartjs | Throughput and lag visualization |
| **State** | Pinia | Frontend state management |
| **Metrics** | Custom + Prometheus | Counters, gauges, histograms |
| **Container** | Docker + Compose | Multi-broker deployment |

---

## ⚙️ Configuration

All configuration via environment variables with `NEXUS_` prefix:

| Variable | Default | Description |
|----------|---------|-------------|
| `NEXUS_NODE_ID` | `1` | Unique broker node identifier |
| `NEXUS_HOST` | `0.0.0.0` | Bind address |
| `NEXUS_PORT` | `9400` | TCP broker port |
| `NEXUS_ADMIN_PORT` | `8400` | Admin API port |
| `NEXUS_DATA_DIR` | `./data` | Data directory for segments |
| `NEXUS_CLUSTER_PEERS` | `` | Comma-separated peer addresses |
| `NEXUS_REPLICATION_FACTOR` | `3` | Default replication factor |
| `NEXUS_NUM_PARTITIONS` | `8` | Default partitions per topic |
| `NEXUS_SEGMENT_SIZE_MB` | `64` | Max segment file size |
| `NEXUS_DLQ_MAX_RETRIES` | `5` | Retries before DLQ routing |
| `NEXUS_BATCH_SIZE` | `1000` | Producer batch size |
| `NEXUS_BATCH_LINGER_MS` | `50` | Producer batch linger time |
| `NEXUS_COMPRESSION` | `zlib` | Compression algorithm |
| `NEXUS_BACKPRESSURE_HIGH_WATERMARK` | `10000` | Flow control high watermark |
| `NEXUS_BACKPRESSURE_LOW_WATERMARK` | `5000` | Flow control low watermark |

---

## 📡 API Reference

### Topics

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/v1/topics` | Create a new topic |
| `GET` | `/api/v1/topics` | List all topics |
| `GET` | `/api/v1/topics/{name}` | Describe topic details |
| `DELETE` | `/api/v1/topics/{name}` | Delete a topic |
| `GET` | `/api/v1/topics/{name}/partitions` | List topic partitions |

### Brokers

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/v1/brokers` | List all brokers |
| `GET` | `/api/v1/brokers/{id}` | Broker details |

### Consumer Groups

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/v1/consumers` | List consumer groups |
| `GET` | `/api/v1/consumers/{group}` | Describe consumer group |
| `GET` | `/api/v1/consumers/{group}/lag` | Consumer lag per partition |

### Metrics

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/v1/metrics` | Full metrics snapshot |
| `GET` | `/api/v1/metrics/throughput` | Messages/sec in and out |
| `GET` | `/api/v1/metrics/latency` | p50, p95, p99 latency |

### Dead Letter Queue

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/v1/dlq/{topic}` | Browse DLQ messages |
| `POST` | `/api/v1/dlq/{topic}/redrive` | Redrive messages to source |

---

## 🖥️ Dashboard

The Vue 3 dashboard provides real-time visibility into your Nexus-MQ cluster:

- **Cluster Overview** — Broker status, topic count, total partitions, throughput
- **Topic Browser** — Create, inspect, and delete topics with partition details
- **Consumer Lag** — Per-group, per-partition lag visualization with Chart.js
- **Broker Health** — Node status, leader/follower indicators, resource usage
- **DLQ Browser** — Inspect failed messages and trigger redrive operations
- **Live Metrics** — WebSocket-powered real-time throughput and latency charts

```bash
cd frontend
npm install
npm run dev    # Development at http://localhost:5173
npm run build  # Production build
```

---

## 🧪 Testing

```bash
# Run all tests
make test

# Run with coverage
make test-cov

# Run specific test modules
pytest tests/test_protocol.py -v
pytest tests/test_chaos.py -v

# Run chaos tests (broker failure simulation)
pytest tests/test_chaos.py -v -k "chaos"
```

**Test Coverage:**
- Protocol: frame encoding/decoding, codec, serialization
- Storage: segment I/O, commit log, index, compaction
- Consensus: Raft election, log replication, state machine
- Broker: server, partition, topic, replication, controller
- Producer: batching, compression, idempotent delivery
- Consumer: groups, rebalancing, offset management, delivery
- Backpressure: flow control, rate limiting
- DLQ: dead letter routing, retry policies
- Metrics: collectors, histograms, reporters
- Admin API: all REST endpoints
- Integration: end-to-end produce/consume flows
- Chaos: broker failure, network partition, leader election under stress

---

## 🐳 Docker Deployment

```bash
# Build and start a 3-node cluster
docker-compose up -d

# View logs
docker-compose logs -f nexus-broker-1

# Scale brokers
docker-compose up -d --scale nexus-broker=5

# Teardown
docker-compose down -v
```

---

<p align="center">
  <img src="https://capsule-render.vercel.app/api?type=waving&color=0:0a0a0f,50:6366f1,100:22d3ee&height=120&section=footer" width="100%" alt="Footer"/>
</p>

<p align="center">
  Built with 💜 by <a href="https://github.com/N3XT3R1337"><b>panaceya</b></a>
</p>

<p align="center">
  <a href="https://github.com/N3XT3R1337">
    <img src="https://img.shields.io/badge/GitHub-N3XT3R1337-6366f1?style=for-the-badge&logo=github&logoColor=white" alt="GitHub"/>
  </a>
</p>
