#Requires -Version 5.1
<#
.SYNOPSIS
    Міграції (етап 16): версії схем і перенесення даних між СУБД.
.DESCRIPTION
    Запускає tools.migrate у контейнері з тим самим образом, що й система. Схеми
    застосовує й процес migrate під час кожного запуску системи; перше перенесення
    облікових даних у PostgreSQL — теж він. Параметри передаються засобу без змін:
      status                              версії схем, місця зупинки, останні запуски
      schema                              застосувати відсутні міграції схем
      data --plan accounts-to-postgres    користувачі, лайки, відгуки: MongoDB → PostgreSQL
      data --plan accounts-to-mongo       зворотний план (відкат на ACCOUNTS_STORE=mongo)
      data --plan ... --verify-only       лише звірка кількостей і вибірки
      data --plan ... --restart           з нуля (очистити ціль)
      analytics-reset                     стовпцеве сховище — заново (див. scripts\rebuild.ps1)
    Перерваний запуск продовжується з місця зупинки.
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\migrate.ps1 status
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\migrate.ps1 data --plan accounts-to-postgres --verify-only
#>

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

& docker compose -f docker-compose.cluster.yml -f docker-compose.tools.yml run --rm --no-deps tools tools.migrate @args
$code = $LASTEXITCODE
switch ($code) {
    0 { }
    2 { Write-Host 'Невірні параметри; перелік: scripts\migrate.ps1 --help' -ForegroundColor Red }
    4 { Write-Host 'Звірка не збіглася — див. звіт вище і logs\migrate.log.' -ForegroundColor Red }
    default { Write-Host "Засіб завершився з кодом $code. Журнал: logs\migrate.log" -ForegroundColor Red }
}
exit $code
