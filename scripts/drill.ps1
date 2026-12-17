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
         (-Kill), аварія процесу всередині контейнера (-Crash) або відокремлення вузла
         від мережі;
      3. через -DownSeconds с — ремонт (позначка repair): запуск або повернення в мережу;
         з -Crash ремонту немає — контейнер піднімає політика restart Docker, а скрипт
         позначає, коли саме (позначка restart, код виходу й лічильник перезапусків);
      4. заміри тривають ще -RecoverSeconds с, далі — звіт: перерви кожного заміру,
         час виявлення й відновлення, перевірка, що жоден ПІДТВЕРДЖЕНИЙ запис не втрачено.
    Під час сценарію відкрийте сторінку «Система» в інтерфейсі: вузли, вибори й
    журнал подій видно наживо. Звіт — logs\drills\<запуск>.report.json, підсумки —
    logs\drills.log. Перевірочні документи після звіту видаляються (-KeepProbes — ні).

    Сценарії (R — ризик у docs\RISKS.md):
      shard            R2  шард цілком (усі вузли набору): зона недоступна, решта працює,
                           документи зони відкладаються й дописуються після повернення
      shard-primary    R1  первинний вузол шарда -Shard (потрібні репліки): вибори ~10 с
      shard-majority   R1  2 з 3 вузлів шарда -Shard — первинний і один вторинний (потрібні
                           репліки): більшості немає, первинного не буде; запис у зону
                           відкладається, читання зони — з вторинного, що лишився
      config-primary   R3  первинний вузол сервера конфігурації (потрібні репліки)
      network          R1  первинний вузол шарда відокремлено від мережі (потрібні репліки)
      step-down        R1  планове перемикання: первинний поступається (потрібні репліки)
      server           R21 «сервер» розміщення реплік -Server цілком (потрібні репліки): вузли
                           різних шардів разом; кожен набір зберігає більшість — запис триває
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
      api, ingest-worker, generator, reader
                       R11 процес застосунку: з -Crash — аварія й автоматичний підйом
      memory           R18 межу пам'яті Redis знижено під поточний зріз (-Squeeze): джерела
                           стають на паузу, а не падають; підвищення швидкості — 503
.PARAMETER Scenario
    Назва сценарію з переліку вище.
.PARAMETER Shard
    Номер шарда для shard, shard-primary, shard-majority, network, step-down: 1, 2 або 3 (типово 2).
.PARAMETER Kill
    docker kill замість docker stop — аварійна зупинка без завершення роботи процесу.
.PARAMETER Crash
    Аварія процесу всередині контейнера (kill -9 усіх процесів, крім init): Docker
    контейнер не зупиняв, тож його піднімає політика restart — автоматичне підняття.
.PARAMETER Server
    «Сервер» розміщення реплік для сценарію server: A, B, C або D (docs\RISKS.md, R21).
.PARAMETER Squeeze
    Сценарій memory: яку частку нової межі пам'яті Redis займає поточний зріз (0,5–0,98).
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\drill.ps1 -Scenario shard-primary -Kill
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\drill.ps1 -Scenario postgres-primary -PromoteAfter 20
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\drill.ps1 -Scenario redis -Crash
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\drill.ps1 -Scenario server -Server A
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\drill.ps1 -Scenario memory
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('shard', 'shard-primary', 'shard-majority', 'config-primary', 'network', 'step-down', 'server', 'mongos',
                 'postgres-primary', 'postgres-standby', 'clickhouse', 'elasticsearch', 'neo4j', 'redis', 'api',
                 'ingest-worker', 'generator', 'reader', 'memory')]
    [string]$Scenario,
    [ValidateRange(1, 3)][int]$Shard = 2,
    [ValidateSet('A', 'B', 'C', 'D')][string]$Server = 'A',
    [switch]$Kill,
    [switch]$Crash,
    [ValidateRange(0.5, 0.98)][double]$Squeeze = 0.85,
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
if ($Kill -and $Crash) { Write-Host '-Kill і -Crash разом не вживаються' -ForegroundColor Red; exit 2 }
if ($Crash -and $Scenario -in @('network', 'step-down', 'memory')) {
    Write-Host "-Crash не стосується сценарію $Scenario" -ForegroundColor Red; exit 2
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

# Виклик docker, що може писати в stderr (контейнер саме перезапускається): у Windows PowerShell 5.1
# перенаправлений stderr за $ErrorActionPreference = 'Stop' став би винятком
function Invoke-Quiet([scriptblock]$Block) {
    $saved = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { return (& $Block) } finally { $ErrorActionPreference = $saved }
}

function Get-ContainerId([string]$Service) {
    return (Invoke-Quiet { & docker compose @cluster ps -q $Service 2>$null } | Select-Object -First 1)
}

# Скільки разів Docker перезапускав контейнер — щоб показати, хто падав і хто піднявся сам
function Get-Restarts([string]$Service) {
    $id = Get-ContainerId $Service
    if (-not $id) { return 0 }
    $count = Invoke-Quiet { & docker inspect -f '{{.RestartCount}}' $id 2>$null }
    if ($count) { return [int]$count } else { return 0 }
}

# Аварія процесу без участі Docker: kill -9 усіх процесів контейнера, крім init (PID 1 — docker-init,
# init: true у docker-compose.cluster.yml). Контейнер завершується з кодом 137, і його піднімає
# політика restart — саме це й показує режим -Crash
function Invoke-Crash([string]$Service) {
    $id = Get-ContainerId $Service
    if ($id) { Invoke-Quiet { & docker exec $id sh -c 'kill -9 -1' 2>$null } | Out-Null }
}

# Розміщення реплік за серверами (docs\RISKS.md, R21): кожен «сервер» тримає іншу комбінацію вузлів;
# падіння будь-якого лишає кожному набору (shard1–3, cfg) два вузли з трьох — більшість, тож запис триває
$ServerNodes = @{
    'A' = @('mongo-shard-1', 'mongo-shard-2b', 'mongo-config', 'mongos')
    'B' = @('mongo-shard-1b', 'mongo-shard-3', 'mongo-config-b', 'mongos-2')
    'C' = @('mongo-shard-2', 'mongo-shard-3b', 'mongo-config-c')
    'D' = @('mongo-shard-1c', 'mongo-shard-2c', 'mongo-shard-3c')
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
if ($Scenario -in @('shard-primary', 'shard-majority', 'config-primary', 'network', 'step-down', 'server')) {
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
    'shard-majority' {
        # первинний і ще один вузол набору: лишається один із трьох — менше за більшість (2)
        $primary = Get-Primary $shardSet
        $other = @("mongo-shard-$Shard", "mongo-shard-${Shard}b", "mongo-shard-${Shard}c") |
            Where-Object { $_ -ne $primary } | Select-Object -First 1
        $targets = @($primary, $other)
        $note = "2 з 3 вузлів $shardSet ($($targets -join ', ')): більшості немає — первинного не буде"
    }
    'config-primary' { $targets = @(Get-Primary 'cfg'); $note = "первинний вузол сервера конфігурації ($($targets[0]))" }
    'network' { $targets = @(Get-Primary $shardSet); $note = "первинний вузол $shardSet ($($targets[0])) без мережі" }
    'step-down' { $note = "планова поступка первинного вузла $shardSet" }
    'server' {
        $targets = $ServerNodes[$Server]
        $note = "сервер $Server цілком — вузли різних шардів разом ($($targets -join ', '))"
    }
    'memory' { $note = "межу пам'яті Redis знижено: зайнято $Squeeze від нової межі (поріг паузи — 80 %)" }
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
# процеси застосунку: скільки разів Docker їх перезапускав до відмови
$apps = @('api', 'generator', 'ingest-worker', 'reader')
$before = @{}
foreach ($service in ($apps + $targets)) { $before[$service] = Get-Restarts $service }
$mode = if ($Scenario -eq 'memory') { "межа пам'яті" } elseif ($Crash) { 'аварія процесу (kill -9 зсередини; підйом — політика restart)' } elseif ($Kill) { 'docker kill' } else { 'docker stop' }
$total = $Baseline + $DownSeconds + $RecoverSeconds
Write-Host "Навчальна відмова $run`: $note; $mode, простій $DownSeconds с, заміри $total с" -ForegroundColor Cyan
Write-Host 'Наживо — сторінка «Система» в інтерфейсі.' -ForegroundColor Cyan

& docker compose @files run -d --no-deps --name $watch tools tools.drill watch --run $run --seconds $total --scenario $Scenario | Out-Null
if ($LASTEXITCODE -ne 0) { Write-Host 'Заміри не запущено.' -ForegroundColor Red; exit 1 }
try {
    Wait-Seconds $Baseline

    # --- відмова ---
    Mark 'fault' $note
    $faultAt = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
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
        'memory' {
            $result = Tool @('redis-memory', '--squeeze', $Squeeze.ToString([Globalization.CultureInfo]::InvariantCulture), '--run', $run)
            Write-Host $result.Output -ForegroundColor Yellow
        }
        default { foreach ($target in $targets) { if ($Crash) { Invoke-Crash $target } else { Stop-Node $target } } }
    }
    Write-Host "Відмова: $note" -ForegroundColor Yellow

    if ($Crash) {
        # ремонту немає: контейнери піднімає Docker; чекаємо на кожен (до 120 с) і позначаємо, коли піднявся
        foreach ($target in $targets) {
            $up = $false
            for ($i = 0; $i -lt 240; $i++) {
                $id = Get-ContainerId $target
                $running = if ($id) { Invoke-Quiet { & docker inspect -f '{{.State.Running}}' $id 2>$null } } else { $null }
                $count = Get-Restarts $target
                if ($count -gt $before[$target] -and "$running".Trim() -eq 'true') {
                    $now = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
                    $exit = @(Invoke-Quiet { & docker events --since $faultAt --until $now --filter "container=$id" --filter event=die --format '{{.Actor.Attributes.exitCode}}' 2>$null }) | Select-Object -Last 1
                    Mark 'restart' "Docker перезапустив $target (код виходу $(if ($exit) { $exit } else { '?' }), перезапусків $count) через $($now - $faultAt) с"
                    $up = $true
                    break
                }
                Start-Sleep -Milliseconds 500
            }
            if (-not $up) {
                # процес не впав (PID 1 контейнера без init не вбити зсередини) чи політика restart не спрацювала
                Mark 'restart' "Docker не перезапустив $target за 120 с — повертаю вручну"
                Invoke-Quiet { & docker compose @cluster start $target 2>$null } | Out-Null
            }
            Show-Watch
        }
    }

    if ($Scenario -eq 'postgres-primary' -and $PromoteAfter -gt 0) {
        Wait-Seconds ([Math]::Min($PromoteAfter, $DownSeconds))
        $result = Tool @('promote')
        Mark 'promote' $result.Output
        Wait-Seconds ([Math]::Max(0, $DownSeconds - $PromoteAfter))
    } else {
        if ($Scenario -eq 'postgres-primary') {
            Write-Host 'Підвищте standby кнопкою «Підвищити standby» на сторінці «Система» (адміністратор).' -ForegroundColor Yellow
        }
        if ($Scenario -eq 'memory') {
            Write-Host 'Джерела мають стати на паузу (банер у «Кузні», «Що зараз не так»); підвищення швидкості — відмова 503.' -ForegroundColor Yellow
        }
        if ($Scenario -eq 'shard-majority') {
            Write-Host "У наборі $shardSet лишився один вузол із трьох: первинного немає (сторінка «Система»), запис у зону шарда $Shard відкладається, картки й «Атлас» читають з вторинного." -ForegroundColor Yellow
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
        'memory' { $result = Tool @('redis-memory', '--restore', '--run', $run); Write-Host $result.Output -ForegroundColor Green }
        default { if (-not $Crash) { foreach ($target in $targets) { Compose @('start', $target) } } }
    }
    if ($Crash) {
        Mark 'repair' "ремонт не потрібен: $($targets -join ', ') піднято політикою restart"
    } else {
        Mark 'repair' "повернуто: $note"
        Write-Host 'Ремонт виконано; заміри тривають — видно час відновлення.' -ForegroundColor Green
    }

    $code = [int](& docker wait $watch)
    Show-Watch
} finally {
    # зупинене сценарієм лишати не можна: повертаємо все, навіть після Ctrl+C чи помилки
    $ErrorActionPreference = 'Continue'
    if ($Scenario -eq 'network' -and $network) {
        $id = (& docker compose @cluster ps -q $targets[0] | Select-Object -First 1)
        & docker network connect --alias $targets[0] $network $id 2>$null
    }
    if ($Scenario -eq 'memory') { Tool @('redis-memory', '--restore', '--run', $run) | Out-Null }
    foreach ($target in $targets) { & docker compose @cluster start $target 2>$null | Out-Null }
    & docker rm -f $watch 2>$null | Out-Null
    $ErrorActionPreference = 'Stop'
}

if (-not $KeepProbes) {
    $result = Tool @('cleanup', '--run', $run)
    Write-Host $result.Output
}
$restarted = @($apps | ForEach-Object { $n = Get-Restarts $_; if ($n -gt $before[$_]) { "$_ (+$($n - $before[$_]))" } })
Write-Host "Перезапуски процесів застосунку за час відмови: $(if ($restarted.Count) { $restarted -join ', ' } else { 'немає' })"
switch ($code) {
    0 { Write-Host 'Підтверджених записів не втрачено.' -ForegroundColor Green }
    4 { Write-Host 'Є втрачені ПІДТВЕРДЖЕНІ записи — див. звіт (для PostgreSQL з асинхронною реплікацією це очікувано: RPO > 0, docs\RISKS.md).' -ForegroundColor Red }
    default { Write-Host "Заміри завершилися з кодом $code; журнал: logs\drill.log" -ForegroundColor Red }
}
Write-Host "Звіт: logs\drills\$run.report.json"
exit $code
