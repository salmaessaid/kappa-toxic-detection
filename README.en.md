# Kappa Toxic Detection

[Documentation française](README.md)

This project classifies English comments in a real-time streaming pipeline. Users can submit a comment from Streamlit and follow the prediction by event ID. The UI surfaces the model version, label, categories and score, while Kibana shows the indexed stream. Kafka supports replay, and Spark ML V3 is the default model.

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

## Run the demo on Windows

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

The [model comparison](docs/toxicity-v3-comparison.png) is an existing project artifact. See the [full French documentation](README.md) for the model study, training steps, replay controls and browser demo. The classifier can produce false positives and false negatives. Its training data and the demo input checks target English-language text.
