param([ValidatePattern('^replay-v[123]-[0-9a-f]{32}$')][string]$Checkpoint)

$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)

$running = docker compose --profile stream ps --status running -q spark-stream
if ($LASTEXITCODE -ne 0 -or -not $running) { throw "Demarrez d'abord le service spark-stream." }
$version = docker compose --profile stream exec -T spark-stream printenv TOXICITY_MODEL_VERSION
if ($LASTEXITCODE -ne 0 -or $version -cnotmatch '^v[123]$') {
    throw "Le conteneur Spark doit provenir de la configuration qui declare TOXICITY_MODEL_VERSION."
}
if (-not $Checkpoint) {
    $Checkpoint = "replay-$version-$([guid]::NewGuid().ToString('N'))"
} elseif (-not $Checkpoint.StartsWith("replay-$version-")) {
    throw "Ce checkpoint correspond a une autre version du modele."
}
Write-Host "Rejeu $version avec le checkpoint $Checkpoint."
docker compose --profile stream stop spark-stream
if ($LASTEXITCODE -ne 0) { throw "Arret du flux impossible." }

try {
    $replayArgs = @('compose','--profile','stream','run','--rm','--no-deps',
        '-e',"TOXICITY_MODEL_VERSION=$version",'-e',"TOXICITY_CHECKPOINT=$Checkpoint",
        '-e','TOXICITY_REPLAY=1','spark-stream')
    docker @replayArgs
    if ($LASTEXITCODE -ne 0) {
        throw "Rejeu interrompu. Reprenez avec .\scripts\replay.ps1 -Checkpoint $Checkpoint."
    }
} finally {
    docker compose --profile stream start spark-stream
    if ($LASTEXITCODE -ne 0) { throw "Impossible de relancer le flux principal." }
}
