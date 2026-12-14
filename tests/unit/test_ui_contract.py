"""Інтерфейс не розходиться із сервером.

Сторінка — статичні файли без етапу збирання, тому її звіряють із кодом тестом:
права, які інтерфейс показує ролям, збігаються з матрицею «дія × роль»; кожна
адреса API, яку викликає скрипт, є в таблиці маршрутів; команда створення
адміністратора, яку підказує діалог, розбирається засобом `tools.users`.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from app.domain.values import ROLE_PERMISSIONS, Permission, Role
from app.presentation.rest import RouteRegistry

PROJECT = Path(__file__).resolve().parents[2]
STATIC = PROJECT / "app" / "presentation" / "static"
APP_JS = (STATIC / "app.js").read_text(encoding="utf-8")
INDEX = (STATIC / "index.html").read_text(encoding="utf-8")

ROLES = ("guest", "user", "admin")


def _holders(permission: Permission) -> set[str]:
    return {("guest" if role is None else role.value) for role, granted in ROLE_PERMISSIONS.items() if permission in granted}


def _groups() -> dict[str, list[str]]:
    found = re.findall(r'\{ id: "(\w+)", label: "[^"]+", roles: \[([^\]]*)\] \}', APP_JS)
    return {name: re.findall(r'"(\w+)"', roles) for name, roles in found}


def _rights() -> list[tuple[str, str | None]]:
    return [(group, None if perm == "null" else perm.strip('"'))
            for group, perm in re.findall(r'\{ group: "(\w+)", perm: ("?\w+"?), label:', APP_JS)]


def test_every_permission_is_listed_for_the_user_exactly_once() -> None:
    listed = [perm for _, perm in _rights() if perm is not None]
    assert sorted(listed) == sorted(p.value for p in Permission), "інтерфейс не показує всіх прав або показує зайві"


def test_role_columns_match_the_permission_matrix() -> None:
    groups, rights = _groups(), _rights()
    assert set(groups) == {group for group, _ in rights}, "кожна група таблиці має хоча б один рядок прав"
    for name, roles in groups.items():
        perms = [Permission(perm) for group, perm in rights if group == name and perm is not None]
        if not perms:  # читання й пошук доступні всім, навіть гостю
            assert roles == list(ROLES), name
            continue
        for role in ROLES:
            holds = [role in _holders(permission) for permission in perms]
            assert all(holds) or not any(holds), f"{name}: роль {role} має лише частину прав групи"
            assert (role in roles) == all(holds), f"{name}: стовпець «{role}» не збігається з матрицею"


def test_every_api_call_of_the_page_is_a_registered_route() -> None:
    patterns = []
    for _, path, _ in RouteRegistry.ROUTES:
        if path.startswith("/api/"):
            patterns.append(re.compile("^" + re.sub(r"\{[^}]+\}", "[^/]+", path) + "$"))
    called = set()
    for literal in re.findall(r"/api/[\w\-/${}().]*", APP_JS):
        path = re.sub(r"\$\{[^}]*\}", "x", literal).rstrip(".,:;")
        called.add(path)
    assert {"/api/admin/shards", "/api/auth/me"} <= called, f"скрипт не викликає очікуваних адрес: {sorted(called)}"
    unknown = sorted(path for path in called if not any(p.match(path) for p in patterns))
    assert not unknown, f"сторінка викликає адреси, яких немає в таблиці маршрутів: {unknown}"


def test_admin_command_shown_in_the_dialog_is_accepted_by_the_console_tool() -> None:
    from tools.users.__main__ import parse_args

    command = re.search(r'const ADMIN_COMMAND = "([^"]+)"', APP_JS).group(1).replace("\\\\", "\\")
    assert command.startswith("scripts\\users.ps1 ")
    assert (PROJECT / "scripts" / "users.ps1").is_file() and (PROJECT / "scripts" / "users.sh").is_file()
    try:
        arguments = parse_args(command.split(" ", 1)[1].split())
    except SystemExit:
        pytest.fail("засіб tools.users не приймає команду, яку підказує діалог")
    assert (arguments.command, arguments.login, arguments.role) == ("create", "admin", Role.ADMIN.value)
    # те саме — у README, звідки команду беруть ті, хто не відкривав діалог
    assert command in (PROJECT / "README.md").read_text(encoding="utf-8")


@pytest.mark.parametrize("element", ["account", "role-strip", "auth-dialog", "auth-form", "auth-rights", "me-panel",
                                     "auth-submit", "auth-cancel", "auth-error", "auth-note", "auth-title", "view", "live"])
def test_elements_the_script_looks_up_exist_in_the_page(element: str) -> None:
    assert f'id="{element}"' in INDEX
    assert f'$("{element}")' in APP_JS or element in ("view", "live", "auth-form")


def test_forge_panels_are_reachable_by_the_links_of_the_role_strip() -> None:
    """Смужка адміністратора веде на #/forge?panel=shards і ?panel=purge: тому панелі мають id
    shards-panel і purge-panel — і для адміністратора, і в замкненому вигляді для решти."""
    assert "#/forge?panel=shards" in APP_JS and "#/forge?panel=purge" in APP_JS
    assert 'id="shards-panel"' in APP_JS and APP_JS.count('id="purge-panel"') == 2


def test_page_and_scripts_are_revalidated_by_the_browser() -> None:
    """Без `Cache-Control` браузер сам вирішує, скільки годин файл «свіжий», і після
    `scripts\\start.ps1 -Build` показує стару сторінку, хоча сервер уже новий. З `no-cache` він
    щоразу питає сервер, а незмінений файл отримує відповіддю 304 без тіла."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = FastAPI()
    RouteRegistry().register(app, data_dir=PROJECT / "app" / "data")
    client = TestClient(app, raise_server_exceptions=False)

    data_file = next((PROJECT / "app" / "data").glob("*.json")).name
    for path in ("/", "/static/index.html", "/static/app.js", "/static/styles.css", f"/static/data/{data_file}"):
        response = client.get(path)
        assert response.status_code == 200, path
        assert response.headers["cache-control"] == "no-cache", path

    first = client.get("/static/app.js")
    unchanged = client.get("/static/app.js", headers={"If-None-Match": first.headers["etag"]})
    assert unchanged.status_code == 304
    assert unchanged.headers["cache-control"] == "no-cache"
    assert unchanged.content == b""


def test_stats_stream_is_open_only_in_the_visible_tab() -> None:
    """Браузер тримає не більше шести з'єднань з адресою сервера, спільних для всіх вкладок, а потік
    стану не закінчується. Якби кожна вкладка тримала свій, шість вкладок займали б усі з'єднання, і
    пошук не доходив би до сервера («Шукаємо…» без кінця). Тому потік відкрито лише у вкладці на екрані."""
    assert APP_JS.count('new EventSource("/api/stats/stream")') == 1
    body = re.search(r"function connectStream\(\) \{.*?\n\}\n", APP_JS, re.S)
    assert body, "функція connectStream не знайдена"
    text = body.group(0)
    assert 'addEventListener("visibilitychange"' in text and "document.hidden" in text
    assert "source?.close()" in text, "у фоновій вкладці потік має закриватися"
    assert "if (source) return;" in text, "повторна подія на екрані не має відкривати другий потік"

