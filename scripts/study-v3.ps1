param([Parameter(Mandatory)][ValidateSet('prepare','train','evaluate')][string]$Task)

$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
docker compose run --rm --no-deps -e "PYSPARK_SUBMIT_ARGS=--driver-memory 2g --conf spark.ui.showConsoleProgress=false pyspark-shell" tools python ml/study_v3.py $Task
if ($LASTEXITCODE -ne 0) { throw "Echec de l'etape $Task." }
