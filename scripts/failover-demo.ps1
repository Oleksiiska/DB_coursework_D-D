#Requires -Version 5.1
<#
.SYNOPSIS
    Демонстрація відмови шарда й повернення без втрат даних (етап F).
.DESCRIPTION
    Кроки на працюючому кластері (scripts\start.ps1):
      1. у фоні публікуються перевірочні пригоди в усі зони (tools.failover probe) —
         разом із генератором, якщо він працює;
      2. шард зупиняється (docker compose stop або -Kill — docker kill);
      3. кожні 10 с — стан: зона недоступна, відкладені документи ростуть, запис
         у решту зон триває;
      4. шард запускається; засіб чекає, поки черга й відкладені частини спорожніють;
      5. звірка: кожен опублікований ключ є в MongoDB, Elasticsearch і Neo4j —
         «втрат 0», час простою й відновлення.
    Перевірочні документи мають ключі probe-<запуск>-<номер>; -Cleanup видаляє їх.
    Для демонстрації можна зменшити час повторної доставки: QUEUE_CLAIM_IDLE_MS=10000.
.PARAMETER Shard
    Номер шарда: 1, 2 або 3 (типово 2).
.PARAMETER DownSeconds
    Скільки секунд шард лишається вимкненим (типово 60).
.PARAMETER Rate
    Перевірочних документів за секунду (типово 20).
.PARAMETER Kill
    docker kill замість docker compose stop — аварійна зупинка без завершення роботи mongod.
.PARAMETER Cleanup
    Видалити перевірочні документи після звірки.
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\failover-demo.ps1
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\failover-demo.ps1 -Shard 3 -DownSeconds 120 -Kill -Cleanup
#>
param([ValidateRange(1, 3)][int]$Shard = 2, [int]$DownSeconds = 60, [int]$Rate = 20, [switch]$Kill, [switch]$Cleanup)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

$run = Get-Date -Format 'yyyyMMddHHmmss'
$files = @('-f', 'docker-compose.cluster.yml', '-f', 'docker-compose.tools.yml')
# З наборами реплік (scripts\replicas.ps1 on) зона стає недоступною, лише коли зупинено всі
# три вузли шарда; один первинний — це вже вибори, а не відмова зони (scripts\drill.ps1)
$replicated = ($env:MONGO_REPLICAS -eq '3') -or ((Test-Path -LiteralPath '.env') -and
    (Select-String -LiteralPath '.env' -Pattern '^\s*MONGO_REPLICAS\s*=\s*3\s*$' -Quiet))
$nodes = @("mongo-shard-$Shard")
if ($replicated) { $nodes += @("mongo-shard-${Shard}b", "mongo-shard-${Shard}c") }
$probe = "failover-probe-$run"
# Вивід засобу — одразу на екран, результат функції — лише код завершення
function Tool([string[]]$arguments) {
    & docker compose @files run --rm tools tools.failover @arguments | Out-Host
    return $LASTEXITCODE
}

Write-Host "Запуск ${run}: шард $Shard, простій $DownSeconds с, $Rate перевірочних док/с" -ForegroundColor Cyan
Tool @('status') | Out-Null
& docker compose @files run -d --name $probe tools tools.failover probe --run $run --rate $Rate --seconds ($DownSeconds + 60) | Out-Null
Start-Sleep -Seconds 20

Tool @('mark', '--run', $run, '--event', 'stopped') | Out-Null
if ($Kill) { & docker compose -f docker-compose.cluster.yml kill @nodes }
else { & docker compose -f docker-compose.cluster.yml stop @nodes }
Write-Host "Шард $Shard зупинено. Зона $Shard недоступна; решта зон записується, документи зони $Shard відкладаються." -ForegroundColor Yellow
$until = (Get-Date).AddSeconds($DownSeconds)
while ((Get-Date) -lt $until) {
    Start-Sleep -Seconds 10
    Tool @('status', '--run', $run) | Out-Null
}

& docker compose -f docker-compose.cluster.yml start @nodes
Tool @('mark', '--run', $run, '--event', 'started') | Out-Null
Write-Host "Шард $Shard запущено; відкладені документи повертаються в чергу." -ForegroundColor Green
& docker wait $probe | Out-Null
& docker logs --tail 3 $probe
& docker rm $probe | Out-Null

$code = Tool @('wait', '--run', $run, '--timeout', '900')
if ($code -eq 0) { $code = Tool @('verify', '--run', $run) }
if ($Cleanup -and $code -eq 0) { Tool @('cleanup', '--run', $run) | Out-Null }
switch ($code) {
    0 { Write-Host 'Втрат 0.' -ForegroundColor Green }
    4 { Write-Host 'Є відсутні документи — див. вище і logs\failover.log.' -ForegroundColor Red }
    default { Write-Host "Демонстрація завершилася з кодом $code. Журнал: logs\failover.log" -ForegroundColor Red }
}
exit $code
