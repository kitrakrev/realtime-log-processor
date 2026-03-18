# Real-Time Log Processing Pipeline

<div align="center">

```
╔═══════════════════════════════════════════════════════════════════════╗
║                                                                       ║
║     ██╗      ██████╗  ██████╗     ██████╗ ██╗██████╗ ███████╗         ║
║     ██║     ██╔═══██╗██╔════╝     ██╔══██╗██║██╔══██╗██╔════╝         ║
║     ██║     ██║   ██║██║  ███╗    ██████╔╝██║██████╔╝█████╗           ║
║     ██║     ██║   ██║██║   ██║    ██╔═══╝ ██║██╔═══╝ ██╔══╝           ║
║     ███████╗╚██████╔╝╚██████╔╝    ██║     ██║██║     ███████╗         ║
║     ╚══════╝ ╚═════╝  ╚═════╝     ╚═╝     ╚═╝╚═╝     ╚══════╝         ║
║                                                                       ║
║     Distributed log ingestion, stream processing, and analytics       ║
║     with Kafka, Faust, Spark, and OpenTelemetry                       ║
║                                                                       ║
╚═══════════════════════════════════════════════════════════════════════╝
```

[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=flat-square&logo=python)](https://python.org)
[![Kafka](https://img.shields.io/badge/Kafka-Streaming-231F20?style=flat-square&logo=apachekafka)](https://kafka.apache.org)
[![Spark](https://img.shields.io/badge/Spark-Batch-E25A1C?style=flat-square&logo=apachespark)](https://spark.apache.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-Query_Layer-009688?style=flat-square&logo=fastapi)](https://fastapi.tiangolo.com)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker)](https://docker.com)

</div>

---

## 🎯 What is this? (Beginner Friendly)
Imagine an e-commerce platform that needs to track every click, search, and purchase in real-time. This project is a **Real-Time Log Processing Pipeline** that ingests massive amounts of data, processes it on the fly, and securely stores it for analytics. It can even take voice logs, convert the audio to text, and process that alongside regular text data!

![Architecture Animation](https://raw.githubusercontent.com/karthikraja/log-pipeline/main/docs/assets/architecture.gif)
*Note: The GIF above illustrates how raw logs stream into Kafka, get enriched by Faust, aggregated by Spark, and finally queried via a FastAPI service.*

---

## Architecture

```mermaid
flowchart TB
    subgraph Producers["📤 Log Producers"]
        direction LR
        LP[Log Producer<br/>Structured JSON]
        VP[Voice Producer<br/>MLX Whisper STT]
    end

    subgraph Kafka["📨 Apache Kafka"]
        direction LR
        T1[logs.raw]
        T2[logs.voice.raw]
        T3[logs.processed]
        T4[logs.aggregated]
        T5[traces.spans]
        DLQ[logs.dlq ☠️]
    end

    subgraph StreamProc["⚡ Faust Stream Processing"]
        direction TB
        LA[Log Agent<br/>Enrich + Normalize]
        AA[Aggregation Agent<br/>1m · 5m · 60m windows]
        VA[Voice Agent<br/>Transcription processing]
    end

    subgraph BatchProc["🔄 Spark Batch Processing"]
        direction LR
        DR[Daily Rollup]
        WR[Weekly Rollup]
        HR[Historical Re-aggregation]
    end

    subgraph Storage["💾 PostgreSQL"]
        direction LR
        LT[logs table]
        AGG[log_aggregations]
        TS[trace_spans]
    end

    subgraph QueryLayer["🔍 FastAPI Query Layer"]
        direction LR
        R1[GET /api/logs]
        R2[GET /api/metrics]
        R3[GET /api/traces]
        R4[GET /health]
    end

    subgraph Observability["📊 Observability Stack"]
        direction LR
        OC[OTel Collector]
        PROM[Prometheus]
        GRAF[Grafana]
    end

    LP --> T1
    VP --> T2
    T1 --> LA
    T2 --> VA
    LA --> T3
    LA -->|3 retries failed| DLQ
    T3 --> AA
    AA --> T4
    T4 --> Storage

    T3 --> BatchProc
    BatchProc --> Storage

    Storage --> QueryLayer

    StreamProc -->|Traces| OC
    QueryLayer -->|Metrics| OC
    OC --> PROM --> GRAF

    style Producers fill:#e1f5fe,stroke:#0288d1
    style Kafka fill:#fff3e0,stroke:#f57c00
    style StreamProc fill:#e8f5e9,stroke:#388e3c
    style BatchProc fill:#f3e5f5,stroke:#7b1fa2
    style Storage fill:#fce4ec,stroke:#c62828
    style QueryLayer fill:#e0f7fa,stroke:#00838f
    style Observability fill:#e0f2f1,stroke:#00695c
```

## Data Flow

```mermaid
sequenceDiagram
    participant P as Producer
    participant K as Kafka
    participant F as Faust
    participant S as Spark
    participant DB as PostgreSQL
    participant API as FastAPI
    participant C as Client

    Note over P,C: Real-time Stream Path
    P->>K: Publish log (logs.raw)
    K->>F: Consume raw log
    F->>F: Enrich (level, service, timestamp)
    F->>K: Publish (logs.processed)
    F->>F: Window aggregation (1m/5m/60m)
    F->>K: Publish (logs.aggregated)
    F->>DB: Batch write via PostgreSQL sink

    Note over P,C: Batch Aggregation Path
    S->>DB: Read processed logs (JDBC)
    S->>S: Daily/Weekly rollup
    S->>DB: Write aggregated metrics

    Note over P,C: Query Path
    C->>API: GET /api/logs?level=ERROR
    API->>DB: SELECT with filters
    DB-->>API: Result set
    API-->>C: JSON response

    Note over P,C: Voice Log Path
    P->>P: MLX Whisper transcribe
    P->>K: Publish (logs.voice.raw)
    K->>F: Voice agent processes
    F->>DB: Store transcription
```

## Project Structure

```
log-pipeline/
├── producer/
│   ├── log_producer.py          # Async Kafka producer with batching
│   ├── voice_producer.py        # Voice/audio log producer (MLX Whisper)
│   ├── schemas.py               # Pydantic models (LogMessage, VoiceLogMessage)
│   └── tests/test_producer.py   # Producer + schema tests
├── streaming/
│   ├── faust_app.py             # Faust app with 6 topic definitions
│   ├── agents/
│   │   ├── log_agent.py         # Raw log enrichment + DLQ routing
│   │   └── aggregation_agent.py # Windowed aggregation (tumbling windows)
│   ├── sinks/
│   │   ├── console_sink.py      # Development console output
│   │   └── postgres_sink.py     # Batched PostgreSQL writes
│   └── tests/test_agents.py     # Stream agent tests
├── batch/
│   ├── spark_job.py             # Daily/weekly rollups + historical re-agg
│   ├── spark_config.py          # Spark session configuration
│   └── tests/test_spark_job.py  # Spark config tests
├── api/
│   ├── main.py                  # FastAPI app with SQLAlchemy sessions
│   ├── models.py                # Pydantic response models
│   ├── routes/
│   │   ├── health.py            # Health check with DB connectivity
│   │   ├── logs.py              # Log query (level, service, time filters)
│   │   ├── metrics.py           # Aggregation metrics (window filters)
│   │   └── traces.py            # Distributed trace queries
│   └── tests/test_routes.py     # API route tests
├── otel/
│   ├── collector_config.yaml    # OTel Collector pipeline config
│   ├── instrumentation.py       # OTel SDK setup + auto-instrumentation
│   └── exporters.py             # Kafka + Prometheus exporters
├── voice/
│   ├── transcriber.py           # Audio → text transcription engine
│   ├── provider.py              # MLX/OpenAI Whisper provider abstraction
│   └── tests/test_transcriber.py
├── db/
│   ├── init.sql                 # Schema: logs, log_aggregations, trace_spans
│   ├── models.py                # SQLAlchemy ORM models
│   └── migrations/              # Alembic schema versioning
├── tests/
│   ├── test_integration.py      # Producer → Kafka → Faust → PG pipeline
│   ├── test_load.py             # Locust: sustained throughput
│   └── test_stress.py           # Locust: spike + recovery
├── deployments/
│   ├── kafka/server.properties  # Kafka broker config
│   └── spark/spark-defaults.conf
├── docker-compose.yml           # Kafka + Faust + PostgreSQL + API
├── docker-compose.spark.yml     # + Spark master/worker
├── docker-compose.monitoring.yml # + OTel + Prometheus + Grafana
├── Dockerfile.faust             # Faust stream worker
├── Dockerfile.api               # FastAPI query service
├── Dockerfile.spark             # Spark batch jobs
├── Makefile
└── pyproject.toml
```

## Quick Start

```bash
# Start core stack: Kafka + Faust + PostgreSQL + API
make up

# Produce sample logs
make produce

# Query logs
curl http://localhost:8000/api/logs?level=ERROR

# Start with Spark batch processing
make up-spark

# Start with full monitoring
make up-monitoring
```

## Voice Log Ingestion

```mermaid
flowchart LR
    subgraph Input
        A[🎤 Audio File]
    end

    subgraph Detection["Provider Selection"]
        B{Apple Silicon<br/>+ MLX?}
    end

    subgraph Providers
        C[MLX Whisper<br/>Local inference]
        D[OpenAI Whisper<br/>API fallback]
    end

    subgraph Output
        E[📝 Transcription<br/>+ metadata]
        F[📨 Kafka<br/>logs.voice.raw]
    end

    A --> B
    B -->|Yes| C
    B -->|No / VOICE_PROVIDER=api| D
    C --> E
    D --> E
    C -->|Inference failure| D
    E --> F

    style Input fill:#e1f5fe
    style Detection fill:#fff3e0
    style Providers fill:#e8f5e9
    style Output fill:#f3e5f5
```

**Provider selection** (`VOICE_PROVIDER` env var):
- `auto` (default) — Detect Apple Silicon + MLX, fallback to API
- `local` — Force MLX Whisper (fails if unavailable)
- `api` — Force OpenAI Whisper API

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/logs?level=&service=&from=&to=` | Query logs with filters |
| `GET` | `/api/metrics?window=5m&service=` | Aggregated metrics by window |
| `GET` | `/api/traces?trace_id=` | Distributed trace lookup |
| `GET` | `/api/traces?service=llm-eval&from=&to=` | Trace search by service |
| `GET` | `/health` | Service health + DB status |
| `GET` | `/metrics` | Prometheus scrape endpoint |

## Makefile Targets

```bash
make up               # Kafka + Faust + PostgreSQL + API
make up-spark         # + Spark master/worker
make up-monitoring    # + OTel Collector + Prometheus + Grafana
make down             # Tear down everything
make produce          # Run log producer (sample data)
make produce-voice    # Run voice producer (sample audio)
make stream           # Run Faust standalone
make spark-job        # Run Spark batch aggregation
make api              # Run FastAPI standalone
make test             # Unit tests (pytest)
make test-load        # Locust: sustained throughput
make test-stress      # Locust: spike + recovery
make dev              # Faust + API with auto-reload
make seed             # Produce sample log data
make migrate          # Alembic migrations
make lint             # ruff + mypy
```

## Error Handling & Retry Strategy

```mermaid
flowchart TD
    subgraph Kafka
        MSG[Incoming Message]
        DLQ[Dead Letter Queue<br/>logs.dlq]
    end

    subgraph Processing
        P1{Parse OK?}
        P2{Process OK?}
        R[Retry<br/>3 attempts]
    end

    subgraph Recovery
        CP[Checkpoint Recovery]
        RW[Reprocess Window]
    end

    MSG --> P1
    P1 -->|Yes| P2
    P1 -->|No| DLQ
    P2 -->|Yes| DB[(PostgreSQL)]
    P2 -->|No| R
    R -->|< 3 retries| P2
    R -->|≥ 3 retries| DLQ

    CP --> RW --> DB

    style Kafka fill:#fff3e0
    style Processing fill:#e8f5e9
    style Recovery fill:#e1f5fe
```

| Component | Strategy |
|-----------|----------|
| **Kafka** | Dead-letter queue after 3 retries |
| **Faust/Spark** | Checkpoint-based recovery, window reprocessing |
| **PostgreSQL** | Connection pool + exponential backoff (max 5) |
| **API** | Structured errors `{"error", "code", "trace_id"}` |
| **Voice** | Failed audio → DLQ with metadata for manual review |

## Observability

```mermaid
flowchart LR
    subgraph Services
        F[Faust Worker]
        A[FastAPI]
        S[Spark Job]
    end

    subgraph Collector["OTel Collector"]
        RX[OTLP Receiver<br/>gRPC :4317 · HTTP :4318]
        PR[Batch Processor]
    end

    subgraph Backends
        K[Kafka<br/>traces.spans]
        P[Prometheus<br/>:9090]
        G[Grafana<br/>:3000]
    end

    F & A & S -->|OTel SDK| RX
    RX --> PR
    PR --> K & P
    P --> G

    style Services fill:#e8f5e9
    style Collector fill:#fff3e0
    style Backends fill:#e1f5fe
```

## License

MIT
