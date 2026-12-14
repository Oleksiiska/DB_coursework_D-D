#Requires -Version 5.1
<#
.SYNOPSIS
    Коміт і відправлення на GitHub змін 10–14.12.2026: міграція облікових даних
    у PostgreSQL і аналітики в ClickHouse (етап 16), реплікація, аналіз ризиків
    і відновлення, навчальні відмови, сторінка «Система» (етап 21), а також
    виправлення збережених коментарів без тексту, кешу сторінки й потоку SSE.
.DESCRIPTION
    1. Перевіряє git, автора комітів і зв'язок з GitHub (git fetch).
    2. Додає всі зміни робочої копії, крім самого скрипта, прибирає з
       репозиторію push-to-github.ps1, що потрапив туди попереднім комітом
       (йому там не місце), і ставить біт виконання bash-скриптам
       scripts/*.sh і tools/*.sh (Windows його не ставить).
    3. Показує, що піде в коміт, і питає підтвердження.
    4. Комітить, за потреби переносить коміт поверх нових комітів з GitHub
       (git pull --rebase) і пушить. Після успішного пушу видаляє сам себе.
    Повторний запуск безпечний: якщо коміт уже є, а пуш не вдався, скрипт
    лише допушить його.
.PARAMETER Yes
    Не питати підтвердження.
.EXAMPLE
    powershell -ExecutionPolicy Bypass -File .\push-to-github.ps1
#>
param([switch]$Yes)

# Помилки git перевіряються за кодом виходу: так прогрес git push, який git
# пише в stderr, не зупиняє скрипт у жодному терміналі
$ErrorActionPreference = 'Continue'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

function Stop-Script([string]$Message) {
    Write-Host $Message -ForegroundColor Red
    exit 1
}

if (-not (Get-Command git -ErrorAction SilentlyContinue)) {
    Stop-Script 'Git не знайдено: встановіть Git for Windows (https://git-scm.com) і відкрийте нове вікно PowerShell.'
}

Set-Location -LiteralPath $PSScriptRoot -ErrorAction Stop
if (-not (Test-Path -LiteralPath '.git')) {
    Stop-Script "У $PSScriptRoot немає репозиторію: покладіть скрипт у корінь проєкту (поруч із README.md)."
}
$self = Split-Path -Leaf $PSCommandPath

foreach ($marker in 'MERGE_HEAD', 'rebase-merge', 'rebase-apply', 'CHERRY_PICK_HEAD') {
    if (Test-Path -LiteralPath (Join-Path '.git' $marker)) {
        Stop-Script 'Не завершено злиття або rebase: доведіть його до кінця (git status підкаже як), потім запустіть скрипт ще раз.'
    }
}

$branch = "$(& git rev-parse --abbrev-ref HEAD)".Trim()
if (-not $branch -or $branch -eq 'HEAD') { Stop-Script 'Не вибрано гілку: виконайте git switch main і запустіть скрипт ще раз.' }

if (-not "$(& git config user.email)".Trim()) {
    Stop-Script ("Git не знає автора комітів. Виконайте один раз:`n" +
        "  git config --global user.name `"Ваше ім’я`"`n" +
        "  git config --global user.email `"пошта, з якою ви входите в GitHub`"")
}

Write-Host "Перевіряю зв’язок з GitHub (git fetch)…" -ForegroundColor Cyan
& git fetch origin
if ($LASTEXITCODE -ne 0) {
    Stop-Script "Не вдалося зв’язатися з GitHub: перевірте інтернет і вхід у GitHub, потім запустіть скрипт ще раз."
}

# --- коміт ---

& git add -A . ":(exclude)$self"
if ($LASTEXITCODE -ne 0) { Stop-Script 'git add не вдався — причина в повідомленні git вище.' }
# Скрипт відправлення — не частина проєкту: прибрати його з репозиторію, якщо потрапив туди раніше
& git rm -q --cached --ignore-unmatch -- $self
if ($LASTEXITCODE -ne 0) { Stop-Script "Не вдалося прибрати $self з індексу git." }
$scripts = @(& git ls-files 'scripts/*.sh' 'tools/*.sh')
if ($scripts.Count -gt 0) {
    & git update-index --chmod=+x @scripts
    if ($LASTEXITCODE -ne 0) { Stop-Script 'Не вдалося позначити scripts/*.sh і tools/*.sh виконуваними.' }
}

$changes = @(& git -c core.quotepath=off diff --cached --name-status)
if ($changes.Count -gt 0) {
    $large = @()
    foreach ($line in $changes) {
        $parts = $line -split "`t"
        if ($parts[0] -like 'D*') { continue }
        $item = Get-Item -LiteralPath $parts[-1] -ErrorAction SilentlyContinue
        if ($item -and $item.Length -gt 50MB) { $large += "$($parts[-1]) — $([math]::Round($item.Length / 1MB)) МБ" }
    }
    if ($large.Count -gt 0) {
        & git reset -q
        Stop-Script ("Завеликі файли для GitHub (понад 50 МБ), коміт не створено:`n  " + ($large -join "`n  "))
    }

    & git -c core.quotepath=off status --short --untracked-files=no
    $added = @($changes | Where-Object { $_ -like 'A*' }).Count
    $modified = @($changes | Where-Object { $_ -like 'M*' }).Count
    $deleted = @($changes | Where-Object { $_ -like 'D*' }).Count
    Write-Host ("У коміт піде файлів: нових — {0}, змінених — {1}, видалених — {2}." -f $added, $modified, $deleted) -ForegroundColor Cyan

    if (-not $Yes) {
        $answer = Read-Host "Закомітити й відправити в origin/$branch? [y/N]"
        if ($answer -notmatch '^(y|yes|т|так|д|да)$') {
            & git reset -q
            Write-Host 'Скасовано: файли не змінено, у git нічого не записано.'
            exit 0
        }
    }

    $message = @'
Stages 16 and 21: PostgreSQL and ClickHouse, replication, risk analysis

Stage 16 - migration to other DBMS:
- PostgreSQL 17 for users, likes, reviews and activity counters
  (ACCOUNTS_STORE=postgres): SQLAlchemy 2.0 ORM over asyncpg, unique
  login, foreign keys with cascades, transactional review changes;
  writes go to the primary, lists and counters to the standby
- versioned schema migrations for MongoDB, PostgreSQL and ClickHouse
  (migrations/*, checksums, a runner lock, one transaction per
  PostgreSQL migration); one-shot migrate process before the app starts
- data migration between stores (tools/migrate, scripts/migrate):
  batches by key, checkpoint after every batch (resume after a crash,
  idempotent repeat), verification by counts and a field-by-field
  sample, rows rejected by a foreign key reported with the reason;
  accounts-to-postgres and the rollback plan accounts-to-mongo
- ClickHouse 25.8 column store for niche analytics fed by MongoDB change
  streams (analytics-sync): T0 backfill, versioned rows in
  ReplacingMergeTree(_version, _deleted), deletes as tombstones, resume
  token after every batch, full reload when the oplog moved on; Atlas
  can switch between MapReduce on shards and ClickHouse

Stage 21 - replication, risks and recovery:
- MongoDB replica sets of 3 members for the config server and every
  shard (compose profile replicas, scripts/replicas on|off, members added
  one at a time, shrink with a step-down of the home member), a second
  mongos, w: majority writes and primaryPreferred reads
- PostgreSQL primary + standby with streaming replication: manual
  promote (refused while the primary is up), the old primary rewinds
  with pg_rewind and returns as a standby, a guard stops a stale primary
  after a simultaneous restart (no split brain); node logs in logs/
- System page (#/system, GET /api/system, /api/health): every node,
  primary, lag, quorum, problems with the way out, an event log of
  failures and recoveries, step-down and promote buttons for the admin,
  schema and data migration panel
- drills with measurements (tools/drill, scripts/drill): probes write
  and read every zone, PostgreSQL and the API twice a second, the script
  breaks a node (stop, kill or network disconnect) and repairs it; the
  report gives outage, detection and recovery times and checks that no
  acknowledged write was lost
- backups of the primary stores (scripts/backup: mongodump through
  mongos with the balancer stopped, pg_dump from the standby; restore
  adds missing documents) and rebuilding of projections from MongoDB
  (tools/rebuild, scripts/rebuild)
- docs/RISKS.md: register of 20 risks with probability, impact, RTO,
  RPO and the recovery procedure for each, measured numbers, demo order
- PostgreSQL or ClickHouse down at start-up no longer blocks the system:
  the API applies their migrations as soon as they answer

Fixes:
- stored comments without text or author were saved with null and
  reading the adventure failed with 422; such values are read as empty
  strings, and a stored document failing the read model is a 500
- page and static files served with Cache-Control: no-cache; the stats
  stream (SSE) is open only in the visible tab

Also: 455 unit tests and new integration tests (PostgreSQL, ClickHouse,
migration from MongoDB), regenerated docs/diagrams (PlantUML)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01XCwVUPozLGKQfm9Uzxga29
'@
    $messageFile = [System.IO.Path]::GetTempFileName()
    [System.IO.File]::WriteAllText($messageFile, ($message -replace "`r`n", "`n"), (New-Object System.Text.UTF8Encoding($false)))
    & git commit -q -F $messageFile
    $code = $LASTEXITCODE
    Remove-Item -LiteralPath $messageFile -ErrorAction SilentlyContinue
    if ($code -ne 0) { Stop-Script 'Коміт не створено — причина в повідомленні git вище.' }
    Write-Host "Коміт: $(& git log -1 --format='%h %s')" -ForegroundColor Green
} else {
    Write-Host 'Нових змін немає — перевіряю, чи все вже на GitHub.' -ForegroundColor Yellow
}

# --- відправлення ---

$remote = "$(& git rev-parse --verify --quiet "refs/remotes/origin/$branch")".Trim()
if ($remote) {
    $behind = [int]("$(& git rev-list --count "HEAD..origin/$branch")".Trim())
    $ahead = [int]("$(& git rev-list --count "origin/$branch..HEAD")".Trim())
} else {
    $behind = 0
    $ahead = 1
}
if ($ahead -eq 0) {
    Write-Host "Усе вже на GitHub (origin/$branch)." -ForegroundColor Green
    exit 0
}
if ($behind -gt 0) {
    Write-Host "На GitHub є нові коміти ($behind) — переношу свій коміт поверх них (git pull --rebase)…" -ForegroundColor Yellow
    & git pull --rebase origin $branch
    if ($LASTEXITCODE -ne 0) {
        Stop-Script 'Rebase зупинився на конфлікті: виправте файли, виконайте git add <файл> і git rebase --continue, потім запустіть скрипт ще раз.'
    }
}

& git push -u origin $branch
if ($LASTEXITCODE -ne 0) {
    Stop-Script 'Пуш не вдався, коміт збережено локально. Перевірте вхід у GitHub і запустіть скрипт ще раз — він лише допушить коміт.'
}

$web = "$(& git remote get-url origin)".Trim() -replace '\.git$', ''
Write-Host "Готово: $web/commit/$(& git rev-parse --short HEAD)" -ForegroundColor Green
Remove-Item -LiteralPath $PSCommandPath -ErrorAction SilentlyContinue
