#Requires -Version 5.1
<#
.SYNOPSIS
    Перебудова проекцій з першоджерела (етап 21): пошуковий індекс, граф, ClickHouse.
.DESCRIPTION
    MongoDB — першоджерело; Elasticsearch, Neo4j і ClickHouse — проекції, які
    будуються з нього. Якщо том проекції втрачено або дані в ній пошкоджено, її не
    відновлюють з резервної копії, а будують заново (ризики R7–R9, docs\RISKS.md):
      index      — пошуковий індекс (tools.rebuild --target index)
      graph      — граф (tools.rebuild --target graph)
      clickhouse — стовпцеве сховище: analytics-sync зупиняється, стан потоку змін
                   скидається, після запуску процес завантажує пригоди заново
      all        — усе перелічене
    Запис у проекції ідемпотентний, тож перебудову можна перервати й повторити; нові
    документи тим часом пишуться звичайним шляхом.
.PARAMETER Kind
    Лише ці види документів для index і graph (adventure, monster, encounter, ...).
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\rebuild.ps1 -Target index
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\rebuild.ps1 -Target clickhouse
#>
param([Parameter(Mandatory = $true)][ValidateSet('index', 'graph', 'clickhouse', 'all')][string]$Target,
      [string[]]$Kind = @())

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

$files = @('-f', 'docker-compose.cluster.yml', '-f', 'docker-compose.tools.yml')
$code = 0
if ($Target -in @('index', 'graph', 'all')) {
    $arguments = @()
    if ($Target -ne 'all') { $arguments += @('--target', $Target) }
    foreach ($k in $Kind) { $arguments += @('--kind', $k) }
    & docker compose @files run --rm --no-deps tools tools.rebuild @arguments
    $code = $LASTEXITCODE
}
if ($Target -in @('clickhouse', 'all') -and $code -eq 0) {
    & docker compose -f docker-compose.cluster.yml stop analytics-sync
    # процес зупинено щойно, тож його стан у кеші ще не встиг зникнути — --force
    & docker compose @files run --rm --no-deps tools tools.migrate analytics-reset --force
    $code = $LASTEXITCODE
    & docker compose -f docker-compose.cluster.yml start analytics-sync
    if ($code -eq 0) { Write-Host 'analytics-sync завантажує пригоди заново; хід — сторінка «Система».' -ForegroundColor Green }
}
exit $code
