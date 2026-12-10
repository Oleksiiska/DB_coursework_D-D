#Requires -Version 5.1
<#
.SYNOPSIS
    Інтеграційні тести на справжніх сховищах кластера — однією командою.
.DESCRIPTION
    Запускає tests/integration у контейнері `tests` (docker-compose.tools.yml) у мережі кластера:
    MongoDB (mongos), Elasticsearch, Neo4j і Redis доступні за внутрішніми адресами, тож нічого
    не потрібно відкривати на хост і виставляти вручну. Кластер піднімається сам, якщо ще не
    запущений; система може працювати під час тестів. Тести користуються окремими базами
    dnd_test*, а Redis — базою № 15: база системи dnd, черга й сеанси не змінюються.
    Перший запуск встановлює pytest у контейнер (хвилина), наступні — теж, але з кешем образу.
    Повний вивід пишеться в logs\integration-tests.txt. Інші параметри передаються pytest
    без змін (-k <вираз>, окремий файл тощо).
.PARAMETER Build
    Перезібрати образ перед запуском (після оновлення коду застосунку).
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\integration-tests.ps1
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\integration-tests.ps1 -k users
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\integration-tests.ps1 tests/integration/test_orm.py
#>
param([switch]$Build)

$ErrorActionPreference = 'Continue'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Set-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

$compose = @('compose', '-f', 'docker-compose.cluster.yml', '-f', 'docker-compose.tools.yml', 'run', '--rm', '-T')
if ($Build) { $compose += '--build' }
$log = 'logs\integration-tests.txt'
New-Item -ItemType Directory -Force -Path 'logs' | Out-Null
Set-Content -LiteralPath $log -Value '' -Encoding UTF8
& docker @compose tests @args 2>&1 | ForEach-Object {
    $line = "$_"
    Write-Host $line
    Add-Content -LiteralPath $log -Value $line -Encoding UTF8
}
$code = $LASTEXITCODE
if ($code -eq 0) {
    Write-Host 'Інтеграційні тести пройшли. Вивід: logs\integration-tests.txt' -ForegroundColor Green
} else {
    Write-Host "Є тести, що не пройшли (код $code). Вивід: logs\integration-tests.txt" -ForegroundColor Red
}
exit $code
