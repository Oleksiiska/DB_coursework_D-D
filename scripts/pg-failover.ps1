#Requires -Version 5.1
<#
.SYNOPSIS
    Реплікація PostgreSQL (етап 21): стан вузлів і ручне підвищення standby.
.DESCRIPTION
    Вузли postgres і postgres-replica працюють як primary і standby з потоковою
    реплікацією (docker\postgres\ha-entrypoint.sh). Автоматичного перемикання немає
    свідомо: з двома вузлами без третього арбітра автоматика не відрізнить падіння
    primary від розриву мережі й могла б зробити два primary (розщеплення). Тому
    рішення ухвалює оператор:
      status  — хто primary, хто standby, відставання реплікації;
      promote — підвищити standby, якщо primary недоступний (якщо доступний —
                відмова: це було б розщеплення). Застосунок сам переходить на новий
                primary (адреса з обома вузлами, target_session_attrs=read-write).
    Старий primary після запуску (docker compose start <вузол>) бачить, що інший
    вузол уже primary, перемотує свої дані pg_rewind і стає standby.
    Те саме робить кнопка «Підвищити standby» на сторінці «Система».
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\pg-failover.ps1 status
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\pg-failover.ps1 promote
#>
param([Parameter(Position = 0)][ValidateSet('status', 'promote')][string]$Mode = 'status')

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

$files = @('-f', 'docker-compose.cluster.yml', '-f', 'docker-compose.tools.yml')
if ($Mode -eq 'promote') {
    & docker compose @files run --rm --no-deps tools tools.drill promote
    $code = $LASTEXITCODE
    if ($code -eq 3) { Write-Host 'Підвищення відхилено — див. причину вище.' -ForegroundColor Yellow }
}
& docker compose @files run --rm --no-deps tools tools.drill state
if ($Mode -eq 'promote') { exit $code }
exit $LASTEXITCODE
