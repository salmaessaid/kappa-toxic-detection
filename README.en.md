# Kappa Toxic Detection

[Documentation française](README.md)

## Project Overview

This project classifies English comments in a real-time streaming pipeline. Users can submit a comment from Streamlit and follow the prediction by event ID. The UI surfaces the model version, label, categories and score, while Kibana shows the indexed stream. Kafka supports replay, and Spark ML V3 is the default model.

## Objectives

Demonstrate how a Kappa architecture validates, scores and indexes events. Make the model version and event ID visible so an operator can trace individual predictions and compare model versions during replay.

## Key Features

- Validate and route incoming events to Kafka topics for accepted and rejected messages.
- Score comments with Spark ML and display the resulting label, categories and model version.
- Inspect predictions and event history in Streamlit or filter by event ID and model version in Kibana.
- Replay retained events and update the existing Elasticsearch document for each event ID.

## Technical Architecture

```mermaid
flowchart LR
    UI[Streamlit submission] --> Raw[Kafka raw events]
    Producer[Event producer] --> Raw
    Raw --> Validation[NiFi validation]
    Validation -->|Valid| Valid[Kafka valid events]
    Validation -->|Rejected| Rejected[Kafka rejected events]
    Valid --> Spark[Spark Structured Streaming and Spark ML]
    Spark --> Index[Elasticsearch]
    Index --> UI2[Streamlit results]
    Index --> Kibana[Kibana dashboard]
```

## Technologies Used

| Technology | Role |
| --- | --- |
| Apache Kafka and Apache NiFi | Durable event topics, validation and routing |
| Spark Structured Streaming and Spark ML | Micro-batch text classification |
| Elasticsearch and Kibana | Prediction indexing and exploration |
| Python and Streamlit | Demo UI, producer, model study and tests |
| Docker Compose | Local service orchestration |

## Project Structure

| Location | Contents |
| --- | --- |
| `kafka/`, `nifi/`, `spark/` | Event schema, producer, routing and streaming inference |
| `elasticsearch/`, `kibana/`, `streamlit_ui/` | Prediction index, dashboard and demo UI |
| `ml/`, `models/` | Model training, saved versions and study artifacts |
| `scripts/`, `tests/`, `docs/` | Setup, replay, verification and technical documentation |

## Installation & Usage

Install Git and Docker Desktop with the WSL 2 backend, start Docker and allow approximately 8 GB of memory. From a PowerShell prompt at the repository root, run the project scripts.

```powershell
Set-ExecutionPolicy -Scope Process Bypass -Force
$env:TOXICITY_MODEL_VERSION = 'v3'
.\scripts\start.ps1
.\scripts\status.ps1
```

The startup script creates a local `.env` from `.env.example` when needed. The repository includes model artifacts for V1, V2 and V3. Downloading the Jigsaw training data is only needed to reproduce training. Open [Streamlit](http://localhost:8501) and submit a sample. Use the resulting event ID to find it in the [Kibana dashboard](http://localhost:5601/app/dashboards#/view/toxicity-dashboard).

## Verification

```powershell
.\scripts\test.ps1
docker compose cp .\tests\streamlit_e2e.py "streamlit:/app/streamlit_e2e.py"
docker compose exec -T streamlit python /app/streamlit_e2e.py --expected-model v3
```

## Model Study

The [model comparison chart](docs/toxicity-v3-comparison.png) and [V3 study](docs/model-study-v3.md) document the evaluation. The classifier can produce false positives and false negatives. Its training data and demo input checks target English-language text. The [French guide](README.md) includes training commands, version rollback, replay and the browser demo.

## Contributors & Personal Contributions

The repository history credits Salma ES-SAID. The [commit history](https://github.com/salmaessaid/kappa-toxic-detection/commits/main/) records the project implementation. Training uses the separately distributed Jigsaw Toxic Comment Classification dataset, credited in the [French documentation](README.md).
