"""Облікові записи з консолі: ``python -m tools.users``.

Публічна реєстрація в інтерфейсі дає лише роль user; адміністратора створює
або призначає цей засіб — у контейнері з доступом до сховища, тобто лише той,
хто керує розгортанням. Пароль вводиться двічі без відлуння (getpass) або
береться зі змінної середовища (--password-env) для запуску без терміналу;
у сховищі — лише хеш scrypt.

Приклади (у контейнері — scripts/users.ps1 або scripts/users.sh з тими самими параметрами)::

    python -m tools.users create --login admin --role admin      # перший адміністратор
    python -m tools.users create --login alice                   # звичайний користувач
    python -m tools.users role --login bob --role admin          # призначити роль
    python -m tools.users password --login admin                 # новий пароль
    python -m tools.users list

Зміна ролі чи пароля закриває всі сеанси користувача: нова роль діє з його
наступного входу, а старий пароль чи роль не доживають до кінця терміну сеансу.
Коди завершення: 0 — виконано; 1 — сховище недоступне; 2 — невірні дані.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import sys
import uuid
from datetime import datetime, timezone

from app.domain.entities import User
from app.domain.values import Role
from app.infrastructure.config import Container, Settings


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m tools.users", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create", help="новий користувач")
    create.add_argument("--login", required=True)
    create.add_argument("--role", choices=[r.value for r in Role], default=Role.USER.value)
    create.add_argument("--password-env", help="узяти пароль зі змінної середовища з цією назвою")
    role = commands.add_parser("role", help="змінити роль")
    role.add_argument("--login", required=True)
    role.add_argument("--role", choices=[r.value for r in Role], required=True)
    password = commands.add_parser("password", help="новий пароль")
    password.add_argument("--login", required=True)
    password.add_argument("--password-env")
    listing = commands.add_parser("list", help="перелік користувачів")
    listing.add_argument("--limit", type=int, default=100)
    return parser.parse_args(argv)


def read_password(env_name: str | None, ask=getpass.getpass) -> str:
    if env_name:
        value = os.environ.get(env_name, "")
        if not value:
            raise ValueError(f"змінна середовища {env_name} порожня")
        return value
    first = ask("Пароль: ")
    if ask("Ще раз: ") != first:
        raise ValueError("паролі не збігаються")
    return first


async def user_repository(container: Container):
    """Те саме сховище облікових записів, що й у застосунку (ACCOUNTS_STORE): у
    кластері — PostgreSQL, інакше — колекція users документного сховища. Інакше
    створений тут адміністратор лежав би не там, де його шукає вхід в інтерфейсі."""
    if container.accounts_in_postgres:
        users, _ = container.account_repositories()
        return users
    from app.infrastructure.persistence import MongoUserRepository

    await container.connect_documents()
    return MongoUserRepository()


async def run(args: argparse.Namespace, container: Container, ask=getpass.getpass, sessions=None) -> int:
    from app.infrastructure.auth import RedisSessionStore, ScryptPasswordHasher

    users, hasher = await user_repository(container), ScryptPasswordHasher()
    if sessions is None:
        sessions = RedisSessionStore(container.redis_text())
    if args.command == "list":
        for user in await users.list_users(args.limit):
            created = user.created_at.isoformat(timespec="seconds") if user.created_at else "—"
            print(f"{user.login:<32} {user.role.value:<6} {'активний' if user.is_active else 'заблокований'}  {created}")
        print(f"Усього: {await users.count_users()}")
        return 0
    login = User.normalize_login(args.login)
    existing = await users.find_by_login(login) if args.command in ("role", "password") else None
    if args.command in ("role", "password") and existing is None:
        print(f"Користувача {login} немає.", file=sys.stderr)
        return 2
    if args.command == "role":
        await users.set_role(login, Role(args.role))
        await sessions.revoke_user(existing.user_id)
        print(f"{login}: роль {args.role}; наявні сеанси закрито — роль діє з наступного входу.")
        return 0
    password = read_password(args.password_env, ask)
    problems = User.credential_problems(login, password)
    if problems:
        print("Невірні дані: " + "; ".join(problems), file=sys.stderr)
        return 2
    if args.command == "password":
        await users.set_password_hash(login, await hasher.hash(password))
        await sessions.revoke_user(existing.user_id)
        print(f"{login}: пароль змінено; наявні сеанси закрито.")
        return 0
    user = User(user_id=str(uuid.uuid4()), login=login, password_hash=await hasher.hash(password),
                role=Role(args.role), created_at=datetime.now(timezone.utc))
    if not await users.add(user):
        print(f"Логін {login} уже зайнятий; роль змінює команда role.", file=sys.stderr)
        return 2
    print(f"Створено {login} з роллю {args.role}.")
    return 0


async def main(argv: list[str] | None = None, ask=getpass.getpass) -> int:
    try:
        args = parse_args(argv)
    except SystemExit as exit_:
        return 2 if exit_.code else 0
    container = Container(Settings.from_env())
    container.configure_logging("users")
    try:
        return await run(args, container, ask)
    except ValueError as error:
        print(f"Невірні дані: {error}", file=sys.stderr)
        return 2
    except ConnectionError as error:
        print(f"Сховище недоступне: {error}", file=sys.stderr)
        return 1
    finally:
        await container.shutdown()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
