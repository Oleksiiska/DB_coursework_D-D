#Requires -Version 5.1
<#
.SYNOPSIS
    Реплікація документного сховища (етап 21): набори реплік по 3 вузли або по 1.
.DESCRIPTION
    on     — до сервера конфігурації й кожного шарду додаються ще два вузли (профіль
             replicas у docker-compose.cluster.yml); mongo-init додає їх у набори реплік
             по одному, чекаючи на початкову синхронізацію. Запис підтверджується
             більшістю вузлів (w: majority), тож втрата первинного вузла не губить
             підтверджених записів, а нові вибори тривають ~10 с.
    off    — повернення до одного вузла: первинним стає основний вузол набору, решта
             виключаються з набору, зупиняються, а їхні томи (копії даних) видаляються.
    status — стан наборів реплік і вузлів PostgreSQL.
    Налаштування зберігаються у файлі .env (MONGO_REPLICAS, COMPOSE_PROFILES), тож
    наступні scripts\start.ps1 і docker compose бачать ту саму топологію.
    Пам'ять: кожен додатковий вузол — ~0,3–0,5 ГБ (кеш WiredTiger 0,25 ГБ); вісім
    додаткових — ~3 ГБ. На машині з 16 ГБ і Docker Desktop з лімітом 8+ ГБ — достатньо.
.PARAMETER Force
    Для off: якщо в наборі вже немає більшості (вузли b і c зупинено чи втрачено),
    набір примусово переводиться на один вузол (reconfig force) — останній засіб.
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\replicas.ps1 on
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\replicas.ps1 off
#>
param([Parameter(Mandatory = $true, Position = 0)][ValidateSet('on', 'off', 'status')][string]$Mode, [switch]$Force)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

$extra = @('mongo-config-b', 'mongo-config-c', 'mongo-shard-1b', 'mongo-shard-1c', 'mongo-shard-2b', 'mongo-shard-2c',
           'mongo-shard-3b', 'mongo-shard-3c')

function Invoke-Compose {
    & docker compose -f docker-compose.cluster.yml @args
    if ($LASTEXITCODE -ne 0) { throw "docker compose $($args -join ' ') завершився з кодом $LASTEXITCODE" }
}

# Значення в .env: порожнє — рядок видаляється. Файл — UTF-8 без BOM (так його читає docker compose)
function Set-EnvSetting([string]$Name, [string]$Value) {
    $lines = @()
    if (Test-Path -LiteralPath '.env') { $lines = @(Get-Content -LiteralPath '.env' -Encoding UTF8) }
    $lines = @($lines | Where-Object { $_ -notmatch "^\s*$Name\s*=" })
    if ($Value) { $lines += "$Name=$Value" }
    [System.IO.File]::WriteAllLines((Join-Path (Get-Location) '.env'), [string[]]$lines, (New-Object System.Text.UTF8Encoding($false)))
    Set-Item -Path "Env:$Name" -Value $Value -ErrorAction SilentlyContinue
    if (-not $Value) { Remove-Item -Path "Env:$Name" -ErrorAction SilentlyContinue }
}

# Повторний запуск mongo-init і очікування його завершення
function Invoke-MongoInit {
    Invoke-Compose up -d --force-recreate --no-deps mongo-init
    $id = (& docker compose -f docker-compose.cluster.yml ps -a -q mongo-init | Select-Object -First 1)
    Write-Host 'mongo-init переналаштовує набори реплік (додавання вузла чекає на його синхронізацію)...'
    $code = [int](& docker wait $id)
    & docker logs --tail 40 $id
    if ($code -ne 0) { throw "mongo-init завершився з кодом $code — див. вище" }
}

function Show-Status {
    & docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm --no-deps tools tools.drill state
}

switch ($Mode) {
    'status' { Show-Status; exit $LASTEXITCODE }
    'on' {
        Set-EnvSetting 'MONGO_REPLICAS' '3'
        Set-EnvSetting 'COMPOSE_PROFILES' 'replicas'
        Set-EnvSetting 'MONGO_REPLICAS_SHRINK' ''
        Set-EnvSetting 'MONGO_REPLICAS_FORCE' ''
        Write-Host 'Запуск додаткових вузлів...' -ForegroundColor Cyan
        Invoke-Compose up -d --no-recreate @extra
        Invoke-MongoInit
        # процеси застосунку отримують MONGO_REPLICAS=3 (сторінка «Система»)
        Invoke-Compose up -d
        Show-Status
        Write-Host 'Набори реплік — по 3 вузли. Демонстрація: scripts\drill.ps1 -Scenario shard-primary' -ForegroundColor Green
    }
    'off' {
        Set-EnvSetting 'MONGO_REPLICAS' '1'
        Set-EnvSetting 'MONGO_REPLICAS_SHRINK' '1'
        if ($Force) { Set-EnvSetting 'MONGO_REPLICAS_FORCE' '1' }
        try {
            Invoke-MongoInit
        } finally {
            Set-EnvSetting 'MONGO_REPLICAS_SHRINK' ''
            Set-EnvSetting 'MONGO_REPLICAS_FORCE' ''
        }
        Write-Host 'Зупинка й видалення додаткових вузлів...'
        Invoke-Compose rm -s -f @extra
        # Томи вузлів b і c — лише копії даних набору: наступне «on» почне з
        # чистої початкової синхронізації, а не з застарілого журналу операцій
        $project = 'dnd-cluster'
        $volumes = @('config-b-data', 'config-c-data', 'shard1b-data', 'shard1c-data', 'shard2b-data', 'shard2c-data',
                     'shard3b-data', 'shard3c-data') | ForEach-Object { "${project}_$_" }
        $saved = $ErrorActionPreference
        $ErrorActionPreference = 'Continue'
        & docker volume rm @volumes 2>$null | Out-Null
        $ErrorActionPreference = $saved
        Set-EnvSetting 'COMPOSE_PROFILES' ''
        Invoke-Compose up -d
        Show-Status
        Write-Host 'Набори реплік — по 1 вузлу.' -ForegroundColor Green
    }
}
