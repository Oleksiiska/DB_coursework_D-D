#Requires -Version 5.1
<#
.SYNOPSIS
    Часткове або повне видалення даних з усіх сховищ без зупинки системи.
.DESCRIPTION
    Запускає tools.purge у контейнері з тим самим образом, що й система, у мережі
    кластера docker-compose.cluster.yml. Спершу засіб показує, скільки документів
    підпадає під умови, і питає підтвердження (введіть DELETE); з --yes не питає.
    Видалення узгоджене: документне сховище, пошуковий індекс, граф і кеш Redis.
    Повне очищення разом із томами — scripts\stop.ps1 -Wipe.
    Параметри передаються засобу без змін (перелік — --help).
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\purge.ps1 --kind adventure --origin generated
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\purge.ps1 --kind adventure --older-than 2026-11-28
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\purge.ps1 --kind adventure --zone 2 --yes
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\purge.ps1 --all
#>

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

& docker compose -f docker-compose.cluster.yml -f docker-compose.purge.yml run --rm purge @args
$code = $LASTEXITCODE
switch ($code) {
    0 { }
    2 { Write-Host 'Невірні умови видалення; перелік параметрів: scripts\purge.ps1 --help' -ForegroundColor Red }
    3 { Write-Host 'Нічого не видалено.' -ForegroundColor Yellow }
    default { Write-Host "Видалення завершилося з кодом $code. Журнал: logs\purge.log" -ForegroundColor Red }
}
exit $code
