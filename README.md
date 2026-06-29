# Log Aggregation & Observability Pipeline

A distributed log ingestion and observability pipeline that collects logs from multiple services, normalizes and enriches them, streams them through Kafka, and surfaces metrics and alerts through a queryable dashboard.

## Architecture

```mermaid
graph LR
    A[Service A] -->|structured logs| K
    B[Service B] -->|structured logs| K
    C[Service C] -->|structured logs| K

    K[Kafka<br/>log-events topic]

    K --> P[Log Processor<br/>Python]
    P -->|parse + enrich| ES[(Elasticsearch)]
    P -->|emit metrics| PR[Prometheus]
    PR --> GR[Grafana<br/>Dashboard]
    ES --> KI[Kibana<br/>Log Search]
    P -->|threshold breach| AL[Alertmanager<br/>PagerDuty / Slack]

    style K fill:#ef4444,color:#fff
    style P fill:#3b82f6,color:#fff
    style ES fill:#f59e0b,color:#fff
    style GR fill:#f97316,color:#fff
```

## How It Works

1. **Services emit** structured JSON logs over stdout or a sidecar agent (Filebeat / Fluentd)
2. **Kafka** buffers the log stream — decouples producers from the processing pipeline and handles bursts
3. **Log Processor** (Python consumer) parses raw logs, normalizes fields (timestamp, level, service, trace_id), enriches with geo/version metadata
4. **Elasticsearch** indexes processed logs for full-text search and retention
5. **Prometheus** scrapes derived counters (error rate, latency percentiles) exposed by the processor
6. **Grafana** visualizes metrics; **Alertmanager** fires on threshold breaches (error rate >1%, p99 >500ms)

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Message Bus | Apache Kafka |
| Log Processing | Python (kafka-python, structlog) |
| Storage | Elasticsearch |
| Metrics | Prometheus |
| Visualization | Grafana + Kibana |
| Alerting | Alertmanager |
| Ingestion Agent | Filebeat |

## Project Structure

```
log-observability-pipeline/
├── producer/          # Sample services that emit structured logs
├── processor/         # Python Kafka consumer + enrichment logic
├── config/
│   ├── prometheus.yml
│   ├── alertmanager.yml
│   └── grafana/       # Provisioned dashboards as JSON
├── docker-compose.yml
└── README.md
```

## Key Features

- Schema validation on ingest — malformed logs routed to a dead-letter topic
- Distributed tracing correlation via `trace_id` field
- Auto-alerting on error rate spikes and latency degradation
- Log retention policy (hot: 7 days ES, cold: S3 archive)
- Grafana dashboards provisioned as code (no manual setup)
