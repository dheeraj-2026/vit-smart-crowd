"""CLI utility to provision a hashed API key in the api_clients table.

Usage:
    python -m scripts.create_api_key --source hardware \
        --device-id esp32-door-01 --venue-id demo_doorway
    python -m scripts.create_api_key --source simulator
"""

from __future__ import annotations

import argparse
import asyncio
import sys

from app.core.security import generate_api_key, hash_api_key
from app.db.session import create_engine, create_session_factory
from app.repositories.api_client_repo import create_api_client


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create a new API key for hardware or simulator ingestion."
    )
    parser.add_argument(
        "--source",
        required=True,
        choices=("hardware", "simulator"),
        help="Client source type.",
    )
    parser.add_argument(
        "--device-id",
        default=None,
        help="Device identifier (required for hardware keys).",
    )
    parser.add_argument(
        "--venue-id",
        default=None,
        help="Venue identifier (required for hardware keys; optional for simulator keys).",
    )
    parser.add_argument(
        "--key",
        default=None,
        help="Optional explicit plaintext key (generated randomly if omitted).",
    )
    return parser.parse_args(argv)


async def _run(args: argparse.Namespace) -> int:
    if args.source == "hardware" and (not args.device_id or not args.venue_id):
        print(
            "Error: --device-id and --venue-id are required when --source=hardware",
            file=sys.stderr,
        )
        return 2

    plaintext_key: str = args.key if args.key else generate_api_key(prefix=args.source[:3])
    key_hash = hash_api_key(plaintext_key)

    engine = create_engine()
    session_factory = create_session_factory(engine)
    try:
        async with session_factory() as session:
            client = await create_api_client(
                session,
                key_hash=key_hash,
                source=args.source,
                device_id=args.device_id,
                venue_id=args.venue_id,
            )
            await session.commit()
            print(f"Created API client id={client.id} source={client.source}")
            print(f"  device_id : {client.device_id}")
            print(f"  venue_id  : {client.venue_id}")
            print(f"  key_hash  : {client.key_hash}")
            print(f"  X-API-Key : {plaintext_key}")
            print("Store this plaintext key securely; it cannot be recovered later.")
    finally:
        await engine.dispose()
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    raise SystemExit(main())
