import argparse
import asyncio
import hashlib
import logging
import os
from pathlib import Path
import signal
import time

from telethon import TelegramClient
from telethon.sessions import StringSession

from . import health
from .audit import emit
from .config import Config
from .kube import Kubernetes
from .rate import AccountPaused, Gate
from .telegram import Telegram
from .worker import Worker, digest, fresh


def settings():
    raw = Path(os.environ.get("POLICY_FILE", "/etc/auto-accept/policy.toml")).read_bytes()
    return Config.decode(raw), digest(raw)


def credentials():
    root = Path(os.environ.get("CREDENTIALS_DIR", "/etc/telegram"))
    result = []
    fingerprints = set()
    for slot in sorted(os.environ["SESSION_SLOTS"].split(",")):
        base = root / slot
        session = StringSession((base / "session").read_text().strip())
        if not session.auth_key:
            raise ValueError("empty session")
        fingerprint = hashlib.sha256(session.auth_key.key).hexdigest()
        if fingerprint in fingerprints:
            raise ValueError("duplicate session in pool")
        fingerprints.add(fingerprint)
        result.append((slot, session, int((base / "api_id").read_text()),
                       (base / "api_hash").read_text().strip(), fingerprint))
    return result


async def active(kube, lease, spec, index, status):
    slot, session, api_id, api_hash, fingerprint = spec
    # A stable binding also catches accidental aliasing during rolling upgrades.
    def bind(state):
        slots = state.setdefault("slots", {})
        if any(name != slot and fp == fingerprint for name, fp in slots.items()):
            raise ValueError("session already assigned to another slot")
        if slots.get(slot) == fingerprint:
            return False
        slots[slot] = fingerprint
        return True
    await kube.change(bind, "budget")
    cfg, _ = settings()
    budget = await kube.state("budget")
    if budget.get("until", 0) > time.time() or (
            budget.get("hold") and budget["hold"] != cfg.resume_token):
        raise AccountPaused
    client = TelegramClient(session, api_id, api_hash, flood_sleep_threshold=0,
                            request_retries=0, connection_retries=0, auto_reconnect=False,
                            raise_last_call_error=True, receive_updates=False)
    gate = Gate(kube, lambda: settings()[0], lease)
    gate.install(client)
    try:
        await client.connect()
        me = await client.get_me()
        if not me or me.bot:
            raise ValueError("expected an authorized user account")

        def same_account(state):
            previous = state.get("account_id")
            if previous == me.id:
                return False
            if previous is not None:
                raise ValueError("sessions belong to different accounts")
            state["account_id"] = me.id
            return True
        await kube.change(same_account, "budget")
        api = Telegram(client, me.id)
        # A StringSession has no entity cache. Populate chat access hashes with
        # paced dialog pages. Never crawl group member directories.
        async for _ in client.iter_dialogs():
            pass
        worker = Worker(kube, api, settings, lease, index, int(os.environ["SHARDS"]))
        emit("worker_active", slot=slot)
        tasks = [asyncio.create_task(worker.loop(role)) for role in (True, False)]
        try:
            while client.is_connected() and all(not task.done() for task in tasks):
                try:
                    cfg, rev = settings()
                    state = await kube.cached_state()
                    budget = await kube.cached_state("budget")
                    status[0] = (fresh(state, rev, cfg.scan_seconds) and worker.control_ok and worker.shard_ok
                                 and not budget.get("hold") and budget.get("until", 0) <= time.time())
                except Exception:
                    status[0] = False
                await asyncio.sleep(3)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        status[0] = False
        await client.disconnect()


async def run():
    os.umask(0o077)
    health.directory().mkdir(exist_ok=True)
    status = [False]

    async def heartbeat():
        while True:
            health.publish(status[0])
            await asyncio.sleep(3)

    beat = asyncio.create_task(heartbeat())
    owner = asyncio.current_task()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, owner.cancel)
    kube = Kubernetes()
    try:
        while True:
            try:
                settings()
                for index, spec in enumerate(credentials()):
                    lease = await kube.acquire("session-" + spec[0])
                    if lease:
                        async with lease.held():
                            await active(kube, lease, spec, index, status)
                        break
            except Exception as exc:
                emit("worker_waiting", error=type(exc).__name__)
            await asyncio.sleep(15)
    finally:
        beat.cancel()
        await asyncio.gather(beat, return_exceptions=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["run", "validate", "live", "ready"])
    parser.add_argument("--config", default=os.environ.get("POLICY_FILE", "/etc/auto-accept/policy.toml"))
    args = parser.parse_args()
    if args.command in ("ready", "live"):
        return int(not health.check(args.command))
    logging.disable(logging.CRITICAL)
    try:
        if args.command == "validate":
            Config.load(args.config)
            print("Policy valid")
        else:
            asyncio.run(run())
    except (asyncio.CancelledError, KeyboardInterrupt):
        return 0
    except Exception as exc:
        emit("startup_failed", error=type(exc).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
