param([switch]$Reset)
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
function Run {
    param([string]$Cmd)
    Invoke-Expression $Cmd
    if ($LASTEXITCODE -ne 0) { throw "Echec de la commande : $Cmd" }
}

if ($Reset) {
    $a = Read-Host "Supprimer TOUTES les donnees Kafka/Elasticsearch/checkpoints ? (oui/non)"
    if ($a -ne "oui") { exit 0 }
    Run "docker compose --profile stream --profile tools down -v"
} else {
    Run "docker compose --profile stream --profile tools down"
}
