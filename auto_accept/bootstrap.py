"""Operator-only interactive bootstrap. Run locally on a trusted machine."""

import argparse
import asyncio
from getpass import getpass
import os
from pathlib import Path
import sqlite3
import tempfile

from telethon import TelegramClient
from telethon.sessions import SQLiteSession, StringSession


def import_session(path):
    # A SQLite backup includes committed WAL pages. Read-only mode also prevents
    # us from silently creating a new, empty DB when a path is misspelled.
    path = path.resolve(strict=True)
    with tempfile.TemporaryDirectory() as scratch:
        snapshot = Path(scratch) / "snapshot.session"
        source = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=3)
        target = sqlite3.connect(snapshot)
        try:
            source.backup(target)
        finally:
            target.close()
            source.close()
        session = SQLiteSession(str(snapshot))
        try:
            if not session.auth_key:
                raise ValueError("session contains no authorization")
            return StringSession.save(session)
        finally:
            session.close()


async def bootstrap(args):
    os.umask(0o077)
    output = args.out.resolve()
    if output.exists():
        raise ValueError("choose a new output directory")
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    api_id = int(getpass("Telegram API ID: ").strip())
    api_hash = getpass("Telegram API hash: ").strip()
    if api_id < 1 or len(api_hash) != 32 or any(c not in "0123456789abcdefABCDEF" for c in api_hash):
        raise ValueError("invalid Telegram API credentials")
    if args.import_session:
        session = import_session(args.import_session)
    else:
        client = TelegramClient(StringSession(), api_id, api_hash)
        try:
            await client.start(phone=lambda: getpass("Telegram phone number: "),
                               code_callback=lambda: getpass("Telegram login code: "),
                               password=lambda: getpass("Telegram 2FA password: "))
            session = client.session.save()
        finally:
            await client.disconnect()
    output.mkdir(mode=0o700)
    for name, value in (("api_id", str(api_id)), ("api_hash", api_hash), ("session", session)):
        (output / name).write_text(value, encoding="ascii")
    print("Credential files created. Restrict access to this directory.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("local/telegram"))
    parser.add_argument("--import-session", type=Path, help="cleanly stopped legacy SQLite session")
    args = parser.parse_args()
    try:
        asyncio.run(bootstrap(args))
    except (ValueError, OSError, sqlite3.Error) as exc:
        parser.exit(1, f"Bootstrap failed ({type(exc).__name__}). Check credentials, the source and output paths.\n")


if __name__ == "__main__":
    main()
