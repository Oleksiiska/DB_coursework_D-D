#Requires -Version 5.1
<#
.SYNOPSIS
    Скільки шардів обслуговують дані: 1, 2 або 3 без перебудови кластера (етап E).
.DESCRIPTION
    Запускає tools.zones у контейнері: перепризначає зони ключа розподілу шардам і
    чекає, поки балансувальник перенесе фрагменти колекцій пригод і активності.
    Порядок заміру «1 вузол проти 3»: очистити пригоди (scripts\purge.ps1 --kind adventure),
    scripts\zones.ps1 set --shards 1, scripts\long-run.ps1 run --minutes 10 --label 1-shard,
    те саме для --shards 2 і 3, порівняти звіти logs\long-run\.
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\zones.ps1 status
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\zones.ps1 set --shards 1
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\zones.ps1 set --shards 3
#>

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

& docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm tools tools.zones @args
$code = $LASTEXITCODE
if ($code -ne 0) { Write-Host "Перепризначення зон не завершилося (код $code). Журнал: logs\zones.log" -ForegroundColor Red }
exit $code
