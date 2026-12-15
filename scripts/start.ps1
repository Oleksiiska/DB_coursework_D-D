#Requires -Version 5.1
<#
.SYNOPSIS
    Запуск повної системи (docker-compose.cluster.yml) і відкриття веб-інтерфейсу.
.DESCRIPTION
    Піднімає всі контейнери у фоні, чекає, доки API почне відповідати, і відкриває
    сторінку в браузері. Порт API береться зі змінної середовища API_PORT або з
    файлу .env (за замовчуванням 8000).
.PARAMETER Build
    Перезібрати образ застосунку — після оновлення коду.
.PARAMETER NoCrawler
    Не запускати краулер itch.io (повний обхід триває години й потребує інтернету).
.PARAMETER NoBrowser
    Не відкривати браузер.
.PARAMETER Replicas
    Набори реплік MongoDB по 3 вузли (етап 21): ще два вузли сервера конфігурації й
    кожного шарду. Налаштування зберігається в .env, тож наступні запуски теж з
    репліками; повернення до одного вузла — scripts\replicas.ps1 off. Потрібно
    ~3 ГБ пам'яті понад звичайну конфігурацію (Docker Desktop: 10+ ГБ у .wslconfig).
    Нові вузли копіюють дані по черзі, і застосунок стартує після копіювання: на
    наявних великих даних краще scripts\replicas.ps1 on (з перевіркою обсягу).
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\start.ps1 -Build
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\start.ps1 -Replicas
#>
param([switch]$Build, [switch]$NoCrawler, [switch]$NoBrowser, [switch]$Replicas)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

function Invoke-Compose {
    & docker compose -f docker-compose.cluster.yml @args
    if ($LASTEXITCODE -ne 0) { throw "docker compose $($args -join ' ') завершився з кодом $LASTEXITCODE" }
}

function Get-Setting([string]$Name, [string]$Default) {
    $value = [Environment]::GetEnvironmentVariable($Name)
    if ($value) { return $value }
    if (Test-Path -LiteralPath '.env') {
        foreach ($line in Get-Content -LiteralPath '.env') {
            if ($line -match "^\s*$Name\s*=\s*(\S+)") { return $Matches[1] }
        }
    }
    return $Default
}

# Значення в .env — UTF-8 без BOM, як його читає docker compose
function Set-EnvSetting([string]$Name, [string]$Value) {
    $lines = @()
    if (Test-Path -LiteralPath '.env') { $lines = @(Get-Content -LiteralPath '.env' -Encoding UTF8) }
    $lines = @($lines | Where-Object { $_ -notmatch "^\s*$Name\s*=" })
    if ($Value) { $lines += "$Name=$Value" }
    [System.IO.File]::WriteAllLines((Join-Path (Get-Location) '.env'), [string[]]$lines, (New-Object System.Text.UTF8Encoding($false)))
}

if ($Replicas) {
    Set-EnvSetting 'MONGO_REPLICAS' '3'
    Set-EnvSetting 'COMPOSE_PROFILES' 'replicas'
    $env:MONGO_REPLICAS = '3'
    $env:COMPOSE_PROFILES = 'replicas'
    Write-Host 'Набори реплік по 3 вузли (збережено в .env); mongo-init додасть вузли по одному, застосунок стартує після копіювання даних.' -ForegroundColor Cyan
}

$upArgs = @('up', '-d')
if ($Build) { $upArgs += '--build' }
if ($NoCrawler) { $upArgs += @('--scale', 'crawler=0') }
try {
    Invoke-Compose @upArgs
} catch {
    Write-Host $_ -ForegroundColor Red
    Write-Host 'Якщо порт зайнятий, задайте інший у файлі .env: MONGOS_PORT=27018 або API_PORT=8080.' -ForegroundColor Yellow
    exit 1
}

$url = "http://127.0.0.1:$(Get-Setting 'API_PORT' '8000')"
Write-Host "Очікування API на $url ..."
$deadline = (Get-Date).AddMinutes(5)
while ((Get-Date) -lt $deadline) {
    try {
        Invoke-RestMethod -Uri "$url/api/health/live" -TimeoutSec 5 | Out-Null
        Write-Host "Систему запущено: $url (вузли й відмови — $url/#/system)" -ForegroundColor Green
        if (-not $NoBrowser) { Start-Process $url }
        exit 0
    } catch {
        Start-Sleep -Seconds 3
    }
}
Write-Host 'API не відповідає 5 хв. Журнал: docker compose -f docker-compose.cluster.yml logs api' -ForegroundColor Red
exit 1
