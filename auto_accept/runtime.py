import asyncio
import hashlib
import os
from pathlib import Path
import signal
import time

from telethon import TelegramClient
from telethon.sessions import StringSession

from . import health
from .audit import emit, explain, failure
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
    emit("session_claimed", f"Claimed Telegram session slot {slot}. Connecting under the shared account limit.", slot=slot)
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
        emit("telegram_authorized", f"Telegram confirmed authorization for session slot {slot}.", slot=slot)
        api = Telegram(client, me.id)
        worker = Worker(kube, api, settings, lease, index, int(os.environ["SHARDS"]))
        emit("worker_active", "Session ready. Starting policy refresh and chat scanning.", slot=slot, dry_run=cfg.dry_run)
        tasks = [asyncio.create_task(worker.loop(role)) for role in (True, False)]
        try:
            while client.is_connected() and all(not task.done() for task in tasks):
                try:
                    cfg, rev = settings()
                    state = await kube.cached_state()
                    budget = await kube.cached_state("budget")
                    status[0] = (fresh(state, rev, cfg.policy_ttl) and worker.control_ok and worker.shard_ok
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


async def standby_ready(kube, cfg, rev):
    state = await kube.cached_state()
    budget = await kube.cached_state("budget")
    return (fresh(state, rev, cfg.policy_ttl) and not budget.get("hold")
            and budget.get("until", 0) <= time.time())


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
    waiting_for_slot = False
    try:
        while True:
            try:
                cfg, rev = settings()
                for index, spec in enumerate(credentials()):
                    lease = await kube.acquire("session-" + spec[0])
                    if lease:
                        status[0] = False
                        waiting_for_slot = False
                        async with lease.held():
                            await active(kube, lease, spec, index, status)
                        break
                else:
                    ready = await standby_ready(kube, cfg, rev)
                    if not waiting_for_slot or status[0] != ready:
                        if ready:
                            emit("worker_standby", "The active worker owns the Telegram session. This pod is ready for failover and checks the session lease every 15 seconds.", role="standby")
                        else:
                            emit("waiting_for_session_slot", "Waiting for a session lease and a healthy shared policy. Checking again in 15 seconds.", role="standby")
                    waiting_for_slot = True
                    status[0] = ready
            except Exception as exc:
                status[0] = False
                emit("worker_waiting", f"Worker initialization paused. {explain(exc)} Retrying in 15 seconds.", level="warning", retry_seconds=15, **failure(exc))
            await asyncio.sleep(15)
    finally:
        beat.cancel()
        await asyncio.gather(beat, return_exceptions=True)
