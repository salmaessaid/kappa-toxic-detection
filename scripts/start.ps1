$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
function Run {
    param([string]$Cmd)
    Invoke-Expression $Cmd
    if ($LASTEXITCODE -ne 0) { throw "Echec de la commande : $Cmd" }
}


docker version --format "{{.Server.Version}}" | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Docker Desktop n est pas demarre." }
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
$streamJson = docker compose --profile stream config --format json spark-stream
if ($LASTEXITCODE -ne 0) { throw "Impossible de lire la configuration Spark." }
$modelVersion = ($streamJson | Out-String | ConvertFrom-Json).services.'spark-stream'.environment.TOXICITY_MODEL_VERSION
if ($modelVersion -cnotmatch '^v[123]$' -or -not (Test-Path -LiteralPath "models/toxicity_$modelVersion/metadata")) {
    throw "Modele configure introuvable. Verifiez TOXICITY_MODEL_VERSION (v1, v2 ou v3) et le dossier models."
}
$appImage = docker image ls kappa-toxic-app:1.0 --format "{{.ID}}"
if ($LASTEXITCODE -ne 0) { throw "Impossible de lire les images Docker." }
if (-not $appImage) { Run "docker compose build tools" }
Run "docker compose up -d --wait kafka elasticsearch nifi kibana"
foreach ($t in Get-Content kafka\topics.txt) {
    if ($t.Trim()) { Run "docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $($t.Trim()) --partitions 1 --replication-factor 1" }
}
Run "docker compose run --rm tools python scripts/init_services.py"
Run "docker compose --profile stream up -d --no-build spark-stream"
Run "docker compose up -d --build --wait streamlit"
Write-Host "Streamlit : http://localhost:8501  Kibana : http://localhost:5601  NiFi : http://localhost:8085/nifi"
