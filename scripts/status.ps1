$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
function Run {
    param([string]$Cmd)
    Invoke-Expression $Cmd
    if ($LASTEXITCODE -ne 0) { throw "Echec de la commande : $Cmd" }
}

docker compose --profile stream ps
Write-Host ""
foreach ($u in "http://localhost:8501/_stcore/health", "http://localhost:9200/_cluster/health", "http://localhost:5601/api/status", "http://localhost:8085/nifi-api/system-diagnostics", "http://localhost:4040") {
    try { Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 $u | Out-Null; Write-Host "OK      $u" } catch { Write-Host "ABSENT  $u" }
}
try { (Invoke-RestMethod "http://localhost:9200/toxicity-messages/_count").count | ForEach-Object { Write-Host "Messages indexes : $_" } } catch {}
