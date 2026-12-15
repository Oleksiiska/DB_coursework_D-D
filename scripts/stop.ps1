#Requires -Version 5.1
<#
.SYNOPSIS
    Зупинка системи. За замовчуванням контейнери видаляються, а дані лишаються в томах.
.PARAMETER Pause
    Лише зупинити контейнери (docker compose stop): найшвидший повторний старт.
.PARAMETER Wipe
    Видалити й дані сховищ (томи MongoDB з репліками, PostgreSQL, ClickHouse,
    Elasticsearch, Neo4j, Redis): наступний запуск почнеться з порожніх сховищ.
    Налаштування наборів реплік у .env скидаються: наступний запуск — по одному
    вузлу в наборі, як уперше (набори по 3 вузли — знову scripts\replicas.ps1 on).
    Резервна копія перед цим — scripts\backup.ps1.
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\stop.ps1
#>
param([switch]$Pause, [switch]$Wipe)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

# --profile replicas: додаткові вузли наборів реплік зупиняються разом з усім, навіть
# якщо профіль уже прибрано з .env
function Invoke-Compose {
    & docker compose -f docker-compose.cluster.yml --profile replicas @args
    if ($LASTEXITCODE -ne 0) { throw "docker compose $($args -join ' ') завершився з кодом $LASTEXITCODE" }
}

# Після -Wipe томів вузлів b і c немає: налаштування наборів реплік — до одного вузла
function Reset-ReplicaSettings {
    if (-not (Test-Path -LiteralPath '.env')) { return }
    $lines = @(Get-Content -LiteralPath '.env' -Encoding UTF8)
    $kept = @($lines | Where-Object { $_ -notmatch '^\s*(MONGO_REPLICAS|MONGO_REPLICAS_SHRINK|MONGO_REPLICAS_FORCE|COMPOSE_PROFILES)\s*=' })
    if ($kept.Count -eq $lines.Count) { return }
    [System.IO.File]::WriteAllLines((Join-Path (Get-Location) '.env'), [string[]]$kept, (New-Object System.Text.UTF8Encoding($false)))
    Write-Host 'Налаштування наборів реплік у .env скинуто: наступний запуск — по одному вузлу в наборі.'
}

if ($Pause -and $Wipe) { Write-Host 'Оберіть щось одне: -Pause або -Wipe.' -ForegroundColor Red; exit 2 }
if ($Wipe) {
    $answer = Read-Host 'Видалити всі дані сховищ? Для підтвердження введіть WIPE'
    if ($answer -cne 'WIPE') { Write-Host 'Скасовано.'; exit 0 }
    Invoke-Compose down -v -t 60
    Reset-ReplicaSettings
    Write-Host 'Контейнери й дані видалено.' -ForegroundColor Green
} elseif ($Pause) {
    Invoke-Compose stop -t 60
    Write-Host 'Контейнери зупинено; продовжити: docker compose -f docker-compose.cluster.yml start' -ForegroundColor Green
} else {
    Invoke-Compose down -t 60
    Write-Host 'Контейнери видалено, дані збережено; наступний запуск: scripts\start.ps1' -ForegroundColor Green
}
Write-Host "Щоб звільнити пам’ять, закрийте й Docker Desktop: значок у треї → Quit Docker Desktop."
