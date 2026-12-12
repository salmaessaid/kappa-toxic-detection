$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
function Run {
    param([string]$Cmd)
    Invoke-Expression $Cmd
    if ($LASTEXITCODE -ne 0) { throw "Echec de la commande : $Cmd" }
}

if (-not (Test-Path .env)) { Copy-Item .env.example .env }
Run "docker compose build tools"
Run "docker compose run --rm tools python ml/download.py"
