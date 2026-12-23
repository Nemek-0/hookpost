"""Администрирование: создание тенантов и выдача API-ключей.

Использование:
    uv run python -m app.cli create-tenant "Demo"

Ключ показывается один раз; в БД хранится только его хэш.
"""

import argparse
import asyncio

from app.core.security import generate_api_key, hash_api_key
from app.db.session import SessionLocal, engine
from app.models.tenant import Tenant


async def create_tenant(name: str) -> None:
    api_key = generate_api_key()
    async with SessionLocal() as session:
        tenant = Tenant(name=name, api_key_hash=hash_api_key(api_key))
        session.add(tenant)
        await session.commit()
        print(f"tenant_id: {tenant.id}")
        print(f"api_key:   {api_key}")
    await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m app.cli")
    sub = parser.add_subparsers(dest="command", required=True)

    create = sub.add_parser("create-tenant", help="Создать тенанта и выдать API-ключ")
    create.add_argument("name")

    args = parser.parse_args()
    if args.command == "create-tenant":
        asyncio.run(create_tenant(args.name))


if __name__ == "__main__":
    main()
