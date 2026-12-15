#Requires -Version 5.1
<#
.SYNOPSIS
    Навчальна відмова з замірами (етап 21): що відбувається з системою, коли
    падає вузол, і скільки триває відновлення.
.DESCRIPTION
    Сценарій на працюючій системі (scripts\start.ps1):
      1. у фоні стартує tools.drill watch — кожні 0,5 с запис і читання пригоди в
         кожній зоні, запис лайка й читання з репліки PostgreSQL, API, пошук і стан
         решти сховищ;
      2. після -Baseline с — відмова (позначка fault): зупинка, аварійне вбивство
         (-Kill) або відокремлення вузла від мережі;
      3. через -DownSeconds с — ремонт (позначка repair): запуск або повернення в мережу;
      4. заміри тривають ще -RecoverSeconds с, далі — звіт: перерви кожного заміру,
         час виявлення й відновлення, перевірка, що жоден ПІДТВЕРДЖЕНИЙ запис не втрачено.
    Під час сценарію відкрийте сторінку «Система» в інтерфейсі: вузли, вибори й
    журнал подій видно наживо. Звіт — logs\drills\<запуск>.report.json, підсумки —
    logs\drills.log. Перевірочні документи після звіту видаляються (-KeepProbes — ні).

    Сценарії (R — ризик у docs\RISKS.md):
      shard            R2  шард цілком (усі вузли набору): зона недоступна, решта працює,
                           документи зони відкладаються й дописуються після повернення
      shard-primary    R1  первинний вузол шарда -Shard (потрібні репліки): вибори ~10 с
      config-primary   R3  первинний вузол сервера конфігурації (потрібні репліки)
      network          R1  первинний вузол шарда відокремлено від мережі (потрібні репліки)
      step-down        R1  планове перемикання: первинний поступається (потрібні репліки)
      mongos           R4  маршрутизатор mongos: застосунок переходить на mongos-2
      postgres-primary R5  primary PostgreSQL: читання — з standby, запис — після підвищення
                           standby (через -PromoteAfter с; 0 — кнопкою на сторінці «Система»);
                           старий primary після запуску повертається як standby (pg_rewind)
      postgres-standby R6  standby PostgreSQL: читання переходять на primary
      clickhouse       R7  стовпцеве сховище: аналітика — через MapReduce, потік змін
                           надолужує з токена відновлення
      elasticsearch    R8  пошуковий індекс: пошук недоступний, запис чекає в черзі
      neo4j            R9  граф: рекомендації недоступні, запис чекає в черзі
      redis            R10 черга, кеш і сеанси: процеси чекають, дані черги — в AOF
      api              R11 процес API (аварійно): перезапуск
.PARAMETER Scenario
    Назва сценарію з переліку вище.
.PARAMETER Shard
    Номер шарда для shard, shard-primary, network, step-down: 1, 2 або 3 (типово 2).
.PARAMETER Kill
    docker kill замість docker stop — аварійна зупинка без завершення роботи процесу.
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\drill.ps1 -Scenario shard-primary -Kill
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\drill.ps1 -Scenario postgres-primary -PromoteAfter 20
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('shard', 'shard-primary', 'config-primary', 'network', 'step-down', 'mongos', 'postgres-primary',
                 'postgres-standby', 'clickhouse', 'elasticsearch', 'neo4j', 'redis', 'api')]
    [string]$Scenario,
    [ValidateRange(1, 3)][int]$Shard = 2,
    [switch]$Kill,
    [ValidateRange(5, 600)][int]$Baseline = 15,
    [ValidateRange(5, 1800)][int]$DownSeconds = 45,
    [ValidateRange(10, 1800)][int]$RecoverSeconds = 45,
    [ValidateRange(0, 600)][int]$PromoteAfter = 15,
    [switch]$KeepProbes
)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

$cluster = @('-f', 'docker-compose.cluster.yml')
$files = @('-f', 'docker-compose.cluster.yml', '-f', 'docker-compose.tools.yml')
$run = (Get-Date -Format 'yyyyMMdd-HHmmss') + "-$Scenario"
$watch = "drill-$run"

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

# Засіб без запуску залежностей: інакше docker compose run підняв би зупинене сховище
function Tool([string[]]$arguments) {
    $output = & docker compose @files run --rm --no-deps -T tools tools.drill @arguments
    return @{ Code = $LASTEXITCODE; Output = (($output | ForEach-Object { "$_" }) -join "`n").Trim() }
}

function Compose([string[]]$arguments) {
    & docker compose @cluster @arguments
    if ($LASTEXITCODE -ne 0) { throw "docker compose $($arguments -join ' ') завершився з кодом $LASTEXITCODE" }
}

function Mark([string]$Name, [string]$Text) {
    $result = Tool @('mark', '--run', $run, '--event', $Name, '--text', $Text)
    Write-Host $result.Output -ForegroundColor Magenta
}

$script:shown = 0
function Show-Watch {
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $lines = @(& docker logs $watch 2>&1 | ForEach-Object { "$_" })
    } finally { $ErrorActionPreference = $saved }
    if ($lines.Count -gt $script:shown) {
        $lines[$script:shown..($lines.Count - 1)] | ForEach-Object { Write-Host $_ }
        $script:shown = $lines.Count
    }
}

function Wait-Seconds([int]$Seconds) {
    $until = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $until) {
        Start-Sleep -Seconds ([Math]::Min(3, [Math]::Max(1, ($until - (Get-Date)).TotalSeconds)))
        Show-Watch
    }
}

function Stop-Node([string]$Service) {
    if ($Kill) { Compose @('kill', $Service) } else { Compose @('stop', '-t', '10', $Service) }
}

function Get-Primary([string]$Set) {
    $result = Tool @('primary', '--set', $Set)
    if ($result.Code -ne 0 -or -not $result.Output) { throw "у наборі $Set зараз немає первинного вузла" }
    return ($result.Output -split "`n")[-1].Trim()
}

function Get-NetworkName([string]$Container) {
    $names = & docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' $Container
    return (($names -join ' ').Trim() -split ' ')[0]
}

$replicated = (Get-Setting 'MONGO_REPLICAS' '1') -eq '3'
if ($Scenario -in @('shard-primary', 'config-primary', 'network', 'step-down')) {
    if (-not $replicated) {
        Write-Host "Сценарій $Scenario потребує наборів реплік по 3 вузли: scripts\replicas.ps1 on" -ForegroundColor Red
        exit 2
    }
    # Вузол, що ще копіює дані первинного, не голосує: відмова первинного лишила б набір
    # без більшості — простій замість виборів. Тож спершу всі вузли PRIMARY чи SECONDARY
    $ready = Tool @('ready', '--members', '3')
    if ($ready.Code -ne 0) {
        Write-Host 'Набори реплік ще не готові до навчальної відмови:' -ForegroundColor Red
        Write-Host $ready.Output
        Write-Host 'Зачекайте, доки нові вузли скопіюють дані (scripts\replicas.ps1 status: усі PRIMARY чи SECONDARY), і повторіть.' -ForegroundColor Yellow
        exit 3
    }
}

# --- що саме ламаємо ---
$shardSet = "shard$Shard"
$targets = @()
$fault = $null; $repair = $null; $note = ''
switch ($Scenario) {
    'shard' {
        $targets = @("mongo-shard-$Shard")
        if ($replicated) { $targets += @("mongo-shard-${Shard}b", "mongo-shard-${Shard}c") }
        $note = "усі вузли шарда $Shard ($($targets -join ', '))"
    }
    'shard-primary' { $targets = @(Get-Primary $shardSet); $note = "первинний вузол $shardSet ($($targets[0]))" }
    'config-primary' { $targets = @(Get-Primary 'cfg'); $note = "первинний вузол сервера конфігурації ($($targets[0]))" }
    'network' { $targets = @(Get-Primary $shardSet); $note = "первинний вузол $shardSet ($($targets[0])) без мережі" }
    'step-down' { $note = "планова поступка первинного вузла $shardSet" }
    'mongos' { $targets = @('mongos'); $note = 'маршрутизатор mongos (лишається mongos-2)' }
    'postgres-primary' {
        $result = Tool @('pg-primary')
        if ($result.Code -ne 0) { Write-Host "PostgreSQL: primary не визначено ($($result.Output))" -ForegroundColor Red; exit 3 }
        $targets = @(($result.Output -split "`n")[-1].Trim())
        $note = "primary PostgreSQL ($($targets[0]))"
    }
    'postgres-standby' {
        $result = Tool @('pg-primary')
        if ($result.Code -ne 0) { Write-Host "PostgreSQL: primary не визначено ($($result.Output))" -ForegroundColor Red; exit 3 }
        $primary = ($result.Output -split "`n")[-1].Trim()
        $targets = @(@('postgres', 'postgres-replica') | Where-Object { $_ -ne $primary })
        $note = "standby PostgreSQL ($($targets[0]))"
    }
    default { $targets = @($Scenario); $note = $Scenario }
}
$total = $Baseline + $DownSeconds + $RecoverSeconds
Write-Host "Навчальна відмова $run`: $note; $(if ($Kill) { 'docker kill' } else { 'docker stop' }), простій $DownSeconds с, заміри $total с" -ForegroundColor Cyan
Write-Host 'Наживо — сторінка «Система» в інтерфейсі.' -ForegroundColor Cyan

& docker compose @files run -d --no-deps --name $watch tools tools.drill watch --run $run --seconds $total --scenario $Scenario | Out-Null
if ($LASTEXITCODE -ne 0) { Write-Host 'Заміри не запущено.' -ForegroundColor Red; exit 1 }
try {
    Wait-Seconds $Baseline

    # --- відмова ---
    Mark 'fault' $note
    $network = $null
    switch ($Scenario) {
        'network' {
            $id = (& docker compose @cluster ps -q $targets[0] | Select-Object -First 1)
            $network = Get-NetworkName $id
            & docker network disconnect $network $id
        }
        'step-down' {
            $result = Tool @('step-down', '--set', $shardSet)
            Write-Host $result.Output -ForegroundColor Yellow
        }
        default { foreach ($target in $targets) { Stop-Node $target } }
    }
    Write-Host "Відмова: $note" -ForegroundColor Yellow

    if ($Scenario -eq 'postgres-primary' -and $PromoteAfter -gt 0) {
        Wait-Seconds ([Math]::Min($PromoteAfter, $DownSeconds))
        $result = Tool @('promote')
        Mark 'promote' $result.Output
        Wait-Seconds ([Math]::Max(0, $DownSeconds - $PromoteAfter))
    } else {
        if ($Scenario -eq 'postgres-primary') {
            Write-Host 'Підвищте standby кнопкою «Підвищити standby» на сторінці «Система» (адміністратор).' -ForegroundColor Yellow
        }
        Wait-Seconds $DownSeconds
    }

    # --- ремонт ---
    switch ($Scenario) {
        'network' {
            $id = (& docker compose @cluster ps -q $targets[0] | Select-Object -First 1)
            & docker network connect --alias $targets[0] $network $id
        }
        'step-down' { }
        default { foreach ($target in $targets) { Compose @('start', $target) } }
    }
    Mark 'repair' "повернуто: $note"
    Write-Host 'Ремонт виконано; заміри тривають — видно час відновлення.' -ForegroundColor Green

    $code = [int](& docker wait $watch)
    Show-Watch
} finally {
    # зупинене сценарієм лишати не можна: повертаємо все, навіть після Ctrl+C чи помилки
    $ErrorActionPreference = 'Continue'
    if ($Scenario -eq 'network' -and $network) {
        $id = (& docker compose @cluster ps -q $targets[0] | Select-Object -First 1)
        & docker network connect --alias $targets[0] $network $id 2>$null
    }
    foreach ($target in $targets) { & docker compose @cluster start $target 2>$null | Out-Null }
    & docker rm -f $watch 2>$null | Out-Null
    $ErrorActionPreference = 'Stop'
}

if (-not $KeepProbes) {
    $result = Tool @('cleanup', '--run', $run)
    Write-Host $result.Output
}
switch ($code) {
    0 { Write-Host 'Підтверджених записів не втрачено.' -ForegroundColor Green }
    4 { Write-Host 'Є втрачені ПІДТВЕРДЖЕНІ записи — див. звіт (для PostgreSQL з асинхронною реплікацією це очікувано: RPO > 0, docs\RISKS.md).' -ForegroundColor Red }
    default { Write-Host "Заміри завершилися з кодом $code; журнал: logs\drill.log" -ForegroundColor Red }
}
Write-Host "Звіт: logs\drills\$run.report.json"
exit $code
