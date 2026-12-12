$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
function Run {
    param([string]$Cmd)
    Invoke-Expression $Cmd
    if ($LASTEXITCODE -ne 0) { throw "Echec de la commande : $Cmd" }
}

if (-not (Test-Path data\train.csv)) { throw "data\train.csv absent : voir README (Dataset)." }
Run "docker compose build tools"
Run "docker compose --profile stream stop spark-stream"
Run "docker compose run --rm tools python ml/prepare_data.py"
Run "docker compose run --rm tools python ml/train.py"
Run "docker compose run --rm tools python ml/evaluate.py"
