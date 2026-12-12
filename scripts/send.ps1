param([int]$Count = 50, [double]$Delay = 0.5, [string]$Text = "", [string]$Csv = "")
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
function Run {
    param([string]$Cmd)
    Invoke-Expression $Cmd
    if ($LASTEXITCODE -ne 0) { throw "Echec de la commande : $Cmd" }
}

$cmd = "docker compose run --rm tools python kafka/producer.py --count $Count --delay $Delay"
if ($Text) { $cmd += " --text `"$Text`"" }
if ($Csv) { $cmd += " --csv $Csv" }
Run $cmd
