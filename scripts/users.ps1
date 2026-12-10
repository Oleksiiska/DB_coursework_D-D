#Requires -Version 5.1
<#
.SYNOPSIS
    Облікові записи з консолі (блок K): перший адміністратор, ролі, паролі.
.DESCRIPTION
    Запускає tools.users у контейнері з тим самим образом, що й система, у мережі
    кластера docker-compose.cluster.yml. Публічна реєстрація в інтерфейсі дає лише
    роль user; адміністратора створює або призначає цей засіб. Пароль запитується
    двічі без відлуння; у сховищі — лише хеш scrypt. Параметри передаються засобу
    без змін (перелік — --help).
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\users.ps1 create --login admin --role admin
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\users.ps1 role --login bob --role admin
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\users.ps1 list
#>

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

& docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm tools tools.users @args
$code = $LASTEXITCODE
switch ($code) {
    0 { }
    2 { Write-Host 'Невірні дані; перелік параметрів: scripts\users.ps1 --help' -ForegroundColor Red }
    default { Write-Host "Засіб завершився з кодом $code. Журнал: logs\users.log" -ForegroundColor Red }
}
exit $code
