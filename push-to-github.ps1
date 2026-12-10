#Requires -Version 5.1
<#
.SYNOPSIS
    Коміт і відправлення на GitHub змін блоків K, G, F, E (10.12.2026):
    користувачі й ролі, лайки, відгуки й завантаження; ODM/OGM, Redis OM і
    Elasticsearch DSL; демонстрація відмови шарда; інструменти замірів і
    керування шардами з вебу; виправлення завантаження великих наборів даних.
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
Stages K, G, F, E and ingest fix: users, ORM, failover, shard zones

K - users and activity:
- users collection with a unique login, scrypt password hashes, sessions
  in Redis (Redis OM, only the token's SHA-256 stored), HttpOnly
  SameSite=Strict cookie or Bearer token, login throttling, all sessions
  closed when a role or password changes
- two roles: user (like, review, download) and admin (also review
  moderation, partial data deletion, generation rate, journal, shard
  layout); checked in use cases (401 for guests, 403 without the
  permission); tools/users and scripts/users create the first admin
- likes (one per user, unique _id), user reviews (one per user, atomic
  conditional upsert, optimistic edit), downloads (direct $inc or
  buffered in Redis and flushed every 2 s); adventure_activity sharded
  with the same zones as adventures
- popularity synced to the search index every 2 s; search sorted by
  likes and downloads; re-ingest of an adventure keeps its activity
- admin UI: delete an adventure, purge by conditions with a plan first;
  purge cascades to likes and activity
- web: Register / Sign in in the header, a role strip, a "what can I do"
  dialog with the rights of the role; Forge panels are locked with an
  explanation for guests and players

G - object mapping:
- Beanie ODM models for every MongoDB collection (documents identical to
  the previous mapper, no migration), neomodel OGM nodes and traversals,
  Redis OM sessions, Elasticsearch DSL index schemas

F - shard failover demo:
- tools/failover and scripts/failover-demo: probe documents through the
  real publish path, stop or kill a shard, wait for the queue and the
  deferred parts, reconcile every key in MongoDB, Elasticsearch and Neo4j

E - performance tooling and shard zones:
- tools/long_run and scripts/long-run: long write run with per-store batch
  time, queue depth and storage size; report with the slowdown minute,
  the culprit store, pause and resume, 100 GB projection and an SVG chart
- tools/zones and scripts/zones: 1, 2 or 3 shards serve the data without
  rebuilding the cluster; Locust S5 activity scenario with a hot
  document; memory and index refresh settings in compose
- web: Forge panel "Shards: where the data lives" and GET/POST
  /api/admin/shards (admin only): 1, 2 or 3 shards, progress of the
  chunk moves; stopping a container stays a docker command

Ingest fix - nothing loaded once the catalogue passed ~2 million
documents: derived counters of authors, tags and settings were
recomputed inside every batch (about 33 s of a 34-67 s batch). They are
now refreshed by a background task, at most every 30 s and with a pause
proportional to the last pass, so on huge catalogues they can lag by
minutes.

Tests: integration tests run inside the compose network
(docker-compose.tools.yml, scripts/integration-tests.*) on their own
databases and Redis db 15; the distribution test is isolated.

Also: 409 unit tests, new integration tests (users and activity, ORM,
shard layout), regenerated docs/diagrams/*.puml (PNG/SVG to be rendered
with plantuml.jar)

Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>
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
