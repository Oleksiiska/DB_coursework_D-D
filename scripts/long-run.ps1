#Requires -Version 5.1
<#
.SYNOPSIS
    Довгий замір швидкості запису (етап E): падіння з часом, пауза й старт, прогноз обсягу.
.DESCRIPTION
    Запускає tools.long_run у контейнері з тим самим образом, що й система, у мережі
    кластера: задає цільову швидкість генерації, що --interval секунд записує швидкість
    запису, тривалість пакета в кожному сховищі, глибину черги й розмір сховищ, а
    наприкінці будує звіт logs\long-run\<мітка>-<час>.md і графік .svg. Кластер,
    генератор і процес запису мають працювати (scripts\start.ps1). Параметри
    передаються засобу без змін (перелік — run --help).
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\long-run.ps1 run --minutes 30 --rate 5000
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\long-run.ps1 run --minutes 40 --rate 5000 --pause-at 15 --pause-minutes 3 --label pause
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\long-run.ps1 report logs/long-run/baseline-20261201-1830.csv
#>

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

& docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm tools tools.long_run @args
$code = $LASTEXITCODE
if ($code -ne 0) { Write-Host "Замір завершився з помилкою (код $code). Журнал: logs\long-run.log" -ForegroundColor Red }
exit $code
