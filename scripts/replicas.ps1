#Requires -Version 5.1
<#
.SYNOPSIS
    Реплікація документного сховища (етап 21): набори реплік по 3 вузли або по 1.
.DESCRIPTION
    on     — до сервера конфігурації й кожного шарду додаються ще два вузли (профіль
             replicas у docker-compose.cluster.yml); mongo-init додає їх у набори реплік
             по одному: наступний — лише після того, як попередній скопіював дані
             первинного (initial sync). Запис підтверджується більшістю вузлів
             (w: majority), тож втрата первинного вузла не губить підтверджених
             записів, а нові вибори тривають ~10 с.
             Спершу — перевірка: пам'ять Docker (щонайменше 10 ГБ) і обсяг даних, які
             скопіюють нові вузли (понад 4 ГБ на диску — спершу видалити згенеровані
             пригоди). Невдала перевірка зупиняє скрипт, -Force — продовжити попри неї.
    off    — повернення до одного вузла: первинним стає основний вузол набору, решта
             виключаються з набору, зупиняються, а їхні томи (копії даних) видаляються.
    status — стан наборів реплік і вузлів PostgreSQL.
    Налаштування зберігаються у файлі .env (MONGO_REPLICAS, COMPOSE_PROFILES), тож
    наступні scripts\start.ps1 і docker compose бачать ту саму топологію.
    Пам'ять: кожен додатковий вузол — ~0,3–0,5 ГБ (кеш WiredTiger 0,25 ГБ); вісім
    додаткових — ~3 ГБ понад ~7 ГБ решти системи, тож Docker Desktop потребує
    ліміту 10+ ГБ (%USERPROFILE%\.wslconfig: [wsl2] memory=11GB, далі wsl --shutdown).
.PARAMETER Force
    Для on: продовжити, хоча перевірка пам'яті чи обсягу даних не пройшла.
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
    Write-Host 'mongo-init переналаштовує набори реплік: вузли додаються по одному, кожен — після того, як попередній скопіював дані...'
    # журнал наживо: хід копіювання кожного нового вузла — раз на 30 с
    & docker logs -f $id
    $code = [int](& docker wait $id)
    if ($code -ne 0) { throw "mongo-init завершився з кодом $code — див. вище" }
}

# Перевірка перед «on» (ризик R18 у docs\RISKS.md): кожен новий вузол копіює всі дані
# свого набору. На 16-ГБ машині з ~15 ГБ даних шість одночасних копіювань вичерпали
# пам'ять і зупинили Docker Desktop; тепер вузли копіюють по черзі, але пам'ять для
# восьми вузлів і час копіювання великих даних треба оцінити до запуску
$MinDockerMemoryGb = 10
$MaxCopyGb = 4
function Test-Preflight {
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $memory = (& docker info --format '{{.MemTotal}}' 2>$null | Select-Object -Last 1)
        if ($LASTEXITCODE -ne 0 -or -not $memory) { throw 'Docker недоступний: запустіть Docker Desktop' }
        $size = (& docker compose -f docker-compose.cluster.yml exec -T mongos mongosh --quiet --eval `
            'print(Number(db.adminCommand({ listDatabases: 1 }).totalSize))' 2>$null | Select-Object -Last 1)
        if ($LASTEXITCODE -ne 0 -or -not $size) { throw 'mongos недоступний: спершу scripts\start.ps1' }
    } finally { $ErrorActionPreference = $saved }
    $memoryGb = [Math]::Round([double]$memory / 1GB, 1)
    $dataGb = [Math]::Round([double]"$size".Trim() / 1GB, 1)
    Write-Host "Перевірка: Docker — $memoryGb ГБ пам'яті; MongoDB — $dataGb ГБ даних на диску (їх скопіюють нові вузли)"
    $problems = @()
    if ($memoryGb -lt $MinDockerMemoryGb) {
        $problems += "Docker має $memoryGb ГБ пам'яті, а системі з вісьмома додатковими вузлами потрібно щонайменше " +
            "$MinDockerMemoryGb ГБ. Збільште ліміт: у файлі %USERPROFILE%\.wslconfig рядки [wsl2] і memory=11GB, " +
            "далі wsl --shutdown і запуск Docker Desktop."
    }
    if ($dataGb -gt $MaxCopyGb) {
        $problems += "Даних $dataGb ГБ: два нові вузли кожного набору скопіюють їх по черзі (ще ~$([Math]::Round($dataGb * 2, 1)) ГБ " +
            "диска, копіювання — довго). Спершу видаліть згенеровані пригоди: " +
            "scripts\purge.ps1 --kind adventure --origin generated --yes"
    }
    if ($problems.Count -eq 0) { return }
    $problems | ForEach-Object { Write-Host $_ -ForegroundColor Yellow }
    if (-not $Force) {
        Write-Host 'Набори реплік не змінено. Продовжити попри це: scripts\replicas.ps1 on -Force' -ForegroundColor Red
        exit 3
    }
    Write-Host '-Force: продовжуємо попри перевірку.' -ForegroundColor Yellow
}

function Show-Status {
    & docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm --no-deps tools tools.drill state
}

switch ($Mode) {
    'status' { Show-Status; exit $LASTEXITCODE }
    'on' {
        Test-Preflight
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
