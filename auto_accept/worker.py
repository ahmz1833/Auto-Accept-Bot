"""One shared policy snapshot, one-shot queue and independent leased chat partitions."""

import asyncio
import hashlib
import json
import secrets
import time

from telethon import errors, functions

from .audit import emit
from .membership import MembershipCache
from .telegram import SourceError
from .rate import PolicyChanged, WriteBudgetReached, write_guard


def digest(value):
    return hashlib.sha256(value).hexdigest()


def fresh(state, revision, ttl):
    return (state.get("config") == revision and not state.get("blocked", True)
            and 0 <= time.time() - state.get("checked", 0) < ttl)


def merge_snapshot(state, revision, targets, allowed, queued, live, checked):
    material = [revision, sorted(targets), sorted(allowed), sorted(queued)]
    version = digest(json.dumps(material).encode())
    jobs = state.setdefault("jobs", {})
    if live:
        for key in set(jobs) - {str(uid) for uid in queued}:
            del jobs[key]
        for uid in queued:
            if str(uid) not in jobs:
                jobs[str(uid)] = {"id": secrets.randbits(62) + 1, "done": [], "acked": False}
    if state.get("signature") != version or state.get("blocked"):
        state["progress"] = {}
        state["version"] = secrets.token_hex(16)
    state["signature"] = version
    state.update(config=revision, targets=sorted(targets), allowed=sorted(allowed),
                 queued=sorted(queued), checked=checked, blocked=False)
    return True


class Worker:
    def __init__(self, kube, api, settings, slot_lease, index, shards):
        self.kube, self.api, self.settings = kube, api, settings
        self.slot_lease, self.index, self.shards = slot_lease, index, shards
        self.control_ok = self.shard_ok = True
        self.members = MembershipCache()

    async def guard(self, version, lease):
        cfg, rev = self.settings()
        state = await self.kube.state()
        canonical = await self.kube.request("cm", "config")
        current_revision = digest(canonical["data"]["policy.toml"].encode())
        if (current_revision != rev or not fresh(state, rev, cfg.policy_ttl)
                or state["version"] != version):
            raise PolicyChanged
        self.slot_lease.check()
        lease.check()

    async def control(self, lease):
        cfg, rev = self.settings()
        state = await self.kube.state()
        if (state.get("config") != rev or state.get("blocked", True)
                or time.time() - state.get("checked", 0) >= cfg.policy_refresh):
            try:
                checked = time.time()
                targets = await cfg.policy.targets(self.api)
                allowed = await cfg.policy.whitelist.read(self.api)
                queued = await cfg.policy.blacklist.read(self.api)
                if not targets:
                    raise ValueError("no targets")
                for ref in cfg.policy.references:
                    await self.api.chat(ref)
                canonical = await self.kube.request("cm", "config")
                if self.settings()[1] != rev or digest(canonical["data"]["policy.toml"].encode()) != rev:
                    raise PolicyChanged
                lease.check()
                if time.time() - checked >= cfg.policy_ttl:
                    raise PolicyChanged
                previous = state.get("version")
                state = await self.kube.change(lambda s: merge_snapshot(
                    s, rev, targets, allowed, queued, not cfg.dry_run, checked))
                if state["version"] != previous:
                    emit("policy_loaded", targets=len(targets), dry_run=cfg.dry_run)
            except BaseException:
                if not asyncio.current_task().cancelling():
                    await self.kube.change(lambda s: self.block(s))
                raise
        if cfg.dry_run:
            return
        version = state["version"]
        guard_token = write_guard.set(lambda: self.guard(version, lease))
        try:
            for uid, job in state.get("jobs", {}).items():
                if (job["acked"] or set(state["targets"]) - set(job["done"])
                        or job.get("rejoin_after", 0) > time.time()):
                    continue
                await self.guard(version, lease)
                try:
                    await self.api.client(functions.messages.SendMessageRequest(
                        await self.api.chat(cfg.receipt_chat), f"Removal complete for user {uid} in all watched chats.",
                        random_id=job["id"], silent=True))
                except errors.RandomIdDuplicateError:
                    pass
                def ack(s):
                    if s.get("version") != version or s["jobs"][uid]["id"] != job["id"]:
                        raise PolicyChanged
                    s["jobs"][uid]["acked"] = True
                    return True
                await self.kube.change(ack)
                emit("queue_ack", user_id=int(uid), chat_id=cfg.receipt_chat)
        finally:
            write_guard.reset(guard_token)

    @staticmethod
    def block(state):
        state["blocked"] = True
        return True

    async def scan_chat(self, state, cfg, chat, lease):
        version = state["version"]
        peer = await self.api.chat(chat)
        active = {uid for uid in state["queued"] if cfg.dry_run or not state["jobs"][str(uid)]["acked"]}
        for uid in sorted(active):
            job = state.get("jobs", {}).get(str(uid), {})
            if not cfg.dry_run and chat in job["done"]:
                continue
            try:
                present = await self.api.member(peer, uid)
            except ValueError as exc:
                emit("kick_unresolved", chat_id=chat, user_id=uid, error=type(exc).__name__)
                self.shard_ok = False
                continue
            if present:
                emit("kick_intent", chat_id=chat, user_id=uid, dry_run=cfg.dry_run)
            if cfg.dry_run:
                continue
            if present:
                # Persist the expiry before sending. A crash after Telegram acts
                # can then be recovered without undoing somebody else's ban.
                def defer(s):
                    item = self.current_job(s, version, uid, job["id"])
                    item["rejoin_after"] = max(item.get("rejoin_after", 0), time.time() + 180)
                    return True
                async def guard_kick():
                    await self.guard(version, lease)
                    await self.kube.change(defer)
                    self.slot_lease.check()
                    lease.check()
                guard_token = write_guard.set(guard_kick)
                try:
                    await self.api.kick(peer, uid)
                finally:
                    write_guard.reset(guard_token)
                emit("kick_sent", chat_id=chat, user_id=uid)
            def done(s):
                item = self.current_job(s, version, uid, job["id"])
                if chat in item["done"]:
                    return False
                item["done"].append(chat)
                return True
            await self.kube.change(done)
        allowed = set(state["allowed"])
        async for uid, user in self.api.pending(peer):
            if uid in active:
                continue
            expires = None
            reason = "whitelist" if uid in allowed else None
            if not reason:
                for group in cfg.policy.references:
                    membership = await self.members.lookup(self.api, version, cfg, group, uid, user)
                    if membership.present:
                        expires = membership.expires
                        reason = "reference"
                        break
            if reason:
                emit("approve_intent", chat_id=chat, user_id=uid, reason=reason, dry_run=cfg.dry_run)
                if not cfg.dry_run:
                    async def guard_approval():
                        await self.guard(version, lease)
                        if expires is not None and time.monotonic() >= expires:
                            raise PolicyChanged
                    guard_token = write_guard.set(guard_approval)
                    try:
                        await self.api.approve(peer, user)
                    finally:
                        write_guard.reset(guard_token)
                    emit("approved", chat_id=chat, user_id=uid)

    @staticmethod
    def current_job(state, version, uid, job_id):
        item = state.get("jobs", {}).get(str(uid))
        if state.get("version") != version or not item or item["id"] != job_id:
            raise PolicyChanged
        return item

    async def scan(self, lease, shard):
        cfg, rev = self.settings()
        state = await self.kube.state()
        if not fresh(state, rev, cfg.policy_ttl):
            return
        version = state["version"]
        token = write_guard.set(lambda: self.guard(version, lease))
        try:
            for chat in state["targets"]:
                if abs(chat) % self.shards != shard:
                    continue
                if time.time() - state.get("progress", {}).get(str(chat), 0) < cfg.scan_seconds:
                    continue
                await self.guard(version, lease)
                try:
                    await self.scan_chat(state, cfg, chat, lease)
                except (errors.ChatAdminRequiredError, ValueError) as exc:
                    emit("chat_scan_failed", chat_id=chat, error=type(exc).__name__)
                    self.shard_ok = False
                    continue
                def mark(s):
                    if s.get("version") != version:
                        raise PolicyChanged
                    s.setdefault("progress", {})[str(chat)] = time.time()
                    return True
                await self.kube.change(mark)
        finally:
            write_guard.reset(token)

    async def loop(self, controller):
        while True:
            try:
                cfg, rev = self.settings()
                state = await self.kube.cached_state()
                if controller:
                    # Readers recheck due work after acquiring the control lease.
                    due = (not fresh(state, rev, cfg.policy_ttl)
                           or time.time() - state.get("checked", 0) >= cfg.policy_refresh
                           or (not cfg.dry_run and any(
                               not j["acked"] and bool(state.get("targets"))
                               and set(state["targets"]) <= set(j["done"])
                               and j.get("rejoin_after", 0) <= time.time()
                               for j in state.get("jobs", {}).values())))
                    if due:
                        lease = await self.kube.acquire("control")
                        if lease:
                            async with lease.held():
                                await self.control(lease)
                    self.control_ok = True
                elif fresh(state, rev, cfg.policy_ttl):
                    due = {abs(chat) % self.shards for chat in state["targets"]
                           if time.time() - state.get("progress", {}).get(str(chat), 0) >= cfg.scan_seconds}
                    self.shard_ok = True
                    for shard in sorted(due, key=lambda i: (i - self.index) % self.shards):
                        lease = await self.kube.acquire(f"shard-{shard}")
                        if lease:
                            async with lease.held():
                                await self.scan(lease, shard)
            except Exception as exc:
                if controller:
                    self.control_ok = False
                else:
                    self.shard_ok = False
                emit("cycle_paused", component="policy" if controller else "moderation",
                     error=type(exc).__name__, reason=str(exc) if isinstance(exc, SourceError) else None)
                await asyncio.sleep(30 if isinstance(exc, WriteBudgetReached) else 10)
            await asyncio.sleep(3)
