[README.md](https://github.com/user-attachments/files/30044242/README.md)
# Aether Stream: High-Throughput Distributed Event Ingestion & Processing Pipeline

[![Go Version](https://img.shields.io/badge/Golang-1.22-00ADD8?style=for-the-badge&logo=go)](https://golang.org)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-7.5.0-black?style=for-the-badge&logo=apachekafka)](https://kafka.apache.org)
[![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?style=for-the-badge&logo=docker)](https://www.docker.com)
[![WebSockets](https://img.shields.io/badge/WebSockets-Real--Time-orange?style=for-the-badge&logo=websocket)](https://developer.mozilla.org/en-US/docs/Web/API/WebSockets_API)
[![License](https://img.shields.io/badge/License-MIT-green?style=for-the-badge)](https://opensource.org/licenses/MIT)

A recruiter-grade, high-performance distributed event streaming microservice project built with **Go**, **Apache Kafka**, and **Docker**, featuring an enterprise-level **real-time operations dashboard UI**.

---

### 🔗 Live Project Demo
👉 **[Live System Operations Dashboard](https://aetherstream.dev)** *(Configure this link to point to your live hosted instance, e.g., on AWS EC2, DigitalOcean, or Fly.io)*

---

## 🏗️ System Architecture & Data Flow

```mermaid
sequenceDiagram
    autonumber
    actor User as Operations User
    participant Producer as Producer Service (Go)
    participant Broker as Kafka Broker (Port 9092)
    participant Group as Consumer Group (Dynamic Threads)
    participant UI as Web Dashboard (WebSockets)

    User->>Producer: Set Emission Interval / Inject Faults
    loop Ingestion Loop
        Producer->>Producer: Auto-generate simulated telemetry/transaction
        Note over Producer: Compute SHA-256 Checksum Signature & Sequence ID
        Producer->>Broker: WriteMessage (Key: device/account ID)
    end
    
    Broker->>Group: Consume Message (Balanced Partitions)
    Note over Group: Validate Checksum Signature
    Note over Group: Audit Sequence IDs (Gap/Loss/Duplicate Audit)
    Note over Group: Boundary Rule Violations (Anomalies)
    
    Group->>UI: Broadcast payload metadata & alerts via WS Hub
    UI->>User: Renders live SVG packet flows, throughput charts & logs
```

---

## 🌟 Key Engineering Highlights

*   **Dynamic Workload Scaling (Kafka Rebalancing)**: Demonstrates Kafka's consumer group protocol. Users can scale Go reader threads (1 to 3) directly from the UI. Log outputs are color-coded per consumer thread, showcasing partition rebalancing live.
*   **Cryptographic Data Validation**: Prevents MITM tampering and corrupted payloads by re-calculating SHA-256 signatures on the consumer node and matching them against the sender's checksum.
*   **Sequence Integrity Auditing**: Detects packet loss and network duplicate events by maintaining sliding state indexes per transmitter (sensors/bank accounts) to flag missing sequence slots.
*   **Kafka Cluster Metadata Inspector**: Queries broker metadata partitions and leaders, exposing offset ranges, replica mappings, and In-Sync Replicas (ISRs) on a live grid.
*   **Responsive SVG Flow Animations**: Dashed connector paths are calculated dynamically in JavaScript based on viewport coordinates. Glowing packet particles float along connection paths, with velocities binding directly to throughput rates.
*   **Schema Governance**: Demonstrates standard enterprise patterns by displaying JSON schemas for Telemetry and Transaction event types.
*   **Zero-Host Dependencies**: Utilizing multi-stage Docker builds compiling Go code inside isolated environments, preventing the host machine from requiring Go or GCC compilers.

---

## 📂 Repository Layout

```
├── go.mod                     # Go module scope and dependencies
├── docker-compose.yml         # Container orchestration configuration
├── Dockerfile.producer        # Multi-stage docker script for producer
├── Dockerfile.consumer        # Multi-stage docker script for consumer & UI
├── cmd/
│   ├── producer/
│   │   └── main.go            # Producer microservice entrypoint
│   └── consumer/
│       └── main.go            # Consumer service & WebSocket hub
├── pkg/
│   ├── kafka/
│   │   └── client.go          # Topic creation and connection wrapper
│   └── models/
│       └── event.go           # Event structures & verification algorithms
└── web/
    ├── index.html             # Dashboard markup layout
    ├── style.css              # Glassmorphic futuristic stylesheet
    └── app.js                 # WebSocket client & SVG calculators
```

---

## 🔌 API Documentation

### Ingest Custom Event
Allows third-party systems to inject events directly into the pipeline.
*   **Endpoint**: `POST http://localhost:8081/api/events`
*   **Payload Schema**:
```json
{
  "type": "telemetry",
  "device_id": "sensor-delta",
  "temperature": 92.4,
  "humidity": 14.8
}
```

### Configure Simulator
Control simulation velocity and activate fault injections.
*   **Endpoint**: `POST http://localhost:8081/api/simulator`
*   **Payload Schema**:
```json
{
  "running": true,
  "interval_ms": 500,
  "event_type_mix": "both",
  "corrupt_rate": 0.15,
  "gap_rate": 0.10,
  "anomaly_rate": 0.20
}
```

### Scale Consumer Group
Increase or decrease consumer group members on-the-fly.
*   **Endpoint**: `POST http://localhost:8080/api/consumer/scale`
*   **Payload Schema**:
```json
{
  "scale": 3
}
```

---

## 🚀 Deployment Guide

### Running Locally (Quickstart)
1.  Clone this repository:
    ```bash
    git clone https://github.com/yourusername/distributed-event-streamer.git
    cd distributed-event-streamer
    ```
2.  Boot the docker cluster:
    ```bash
    docker compose up --build
    ```
3.  Open `http://localhost:8080` in your web browser.

### Hosting a Live Demo for Recruiters
To generate a **live portfolio link** (`https://aetherstream.yourdomain.com`), deploy the container cluster to a cloud server:
1.  **DigitalOcean / AWS EC2**:
    *   Create a basic Linux Droplet/VM (2GB RAM minimum to run Kafka).
    *   Install Docker and Docker Compose.
    *   Clone your repo and run `docker compose up -d --build`.
2.  **Reverse Proxy & SSL**:
    *   Configure **Nginx** or **Caddy** to forward traffic from port `80` / `443` to `http://localhost:8080`.
    *   Use **Let's Encrypt** (via Certbot) to obtain free SSL certificates.
    *   Make sure to configure WebSocket mapping in Nginx (`Proxy-Upgrade` headers) so the live feed runs over secure WebSockets (`wss://`).
