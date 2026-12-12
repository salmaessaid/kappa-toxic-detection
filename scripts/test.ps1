$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
function Run {
    param([string]$Cmd)
    Invoke-Expression $Cmd
    if ($LASTEXITCODE -ne 0) { throw "Echec de la commande : $Cmd" }
}

Run "docker compose run --rm tools python tests/test_preprocess.py"
Run "docker compose run --rm tools python tests/e2e.py"
