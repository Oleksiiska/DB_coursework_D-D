#Requires -Version 5.1
<#
.SYNOPSIS
    Резервні копії первинних даних і відновлення з них (етап 21).
.DESCRIPTION
    Копіюються лише першоджерела: MongoDB (каталог пригод, монстрів, сесій) і
    PostgreSQL (користувачі, лайки, відгуки). Elasticsearch, Neo4j і ClickHouse —
    проекції: після відновлення їх перебудовують з MongoDB (scripts\rebuild.ps1),
    а не копіюють. Копії — у backups\<назва>\ разом із кількістю документів.
      MongoDB:    mongodump через mongos з зупиненим балансувальником; відновлення —
                  у наявні шардовані колекції без видалення: відсутні документи
                  додаються, наявні (новіші) лишаються.
      PostgreSQL: pg_dump з standby; відновлення — на primary однією транзакцією
                  з заміною таблиць вмістом копії.
    Під час відновлення процеси застосунку зупиняються й запускаються після нього.
.PARAMETER Name
    Назва копії (типово — дата й час).
.PARAMETER Restore
    Відновити з копії -Name (з підтвердженням).
.PARAMETER Only
    mongo або postgres — лише одне сховище.
.PARAMETER Rebuild
    Після відновлення MongoDB перебудувати пошуковий індекс і граф.
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\backup.ps1
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\backup.ps1 -Restore -Name 20261214-120000 -Rebuild
#>
param([string]$Name = '', [switch]$Restore, [ValidateSet('all', 'mongo', 'postgres')][string]$Only = 'all',
      [switch]$Rebuild)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

$files = @('-f', 'docker-compose.cluster.yml', '-f', 'docker-compose.tools.yml')
$app = @('api', 'ingest-worker', 'generator', 'reader', 'csv-loader', 'crawler', 'analytics-sync')
New-Item -ItemType Directory -Force -Path 'backups' | Out-Null

function Invoke-Backup([string]$Service, [string[]]$Arguments) {
    & docker compose @files run --rm --no-deps $Service @Arguments
    if ($LASTEXITCODE -ne 0) { throw "$Service $($Arguments -join ' '): код $LASTEXITCODE" }
}

if (-not $Restore) {
    if (-not $Name) { $Name = Get-Date -Format 'yyyyMMdd-HHmmss' }
    if ($Only -in @('all', 'mongo')) { Invoke-Backup 'backup-mongo' @('backup', $Name) }
    if ($Only -in @('all', 'postgres')) { Invoke-Backup 'backup-postgres' @('backup', $Name) }
    Write-Host "Копію збережено: backups\$Name" -ForegroundColor Green
    exit 0
}

if (-not $Name) {
    Write-Host 'Вкажіть копію: -Name <назва>. Наявні:' -ForegroundColor Red
    Get-ChildItem -Directory 'backups' | Sort-Object Name | ForEach-Object { "  $($_.Name)" }
    exit 2
}
if (-not (Test-Path -LiteralPath "backups\$Name")) { Write-Host "Немає копії backups\$Name" -ForegroundColor Red; exit 2 }
$answer = Read-Host "Відновити дані з backups\$Name ($Only)? Процеси застосунку буде зупинено. Введіть RESTORE"
if ($answer -cne 'RESTORE') { Write-Host 'Скасовано.'; exit 0 }

& docker compose -f docker-compose.cluster.yml stop @app
try {
    if ($Only -in @('all', 'postgres')) { Invoke-Backup 'backup-postgres' @('restore', $Name) }
    if ($Only -in @('all', 'mongo')) { Invoke-Backup 'backup-mongo' @('restore', $Name) }
} finally {
    # генератор і краулер запускаються лише якщо були увімкнені — їх повертає scripts\start.ps1
    & docker compose -f docker-compose.cluster.yml start api ingest-worker reader analytics-sync
}
if ($Rebuild -and $Only -in @('all', 'mongo')) {
    & docker compose @files run --rm --no-deps tools tools.rebuild
}
Write-Host "Відновлено з backups\$Name. Генератор і краулер: scripts\start.ps1" -ForegroundColor Green
