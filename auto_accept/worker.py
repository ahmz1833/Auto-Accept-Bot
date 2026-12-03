"""One shared policy snapshot, one-shot queue and independent leased chat partitions."""

import asyncio
import hashlib
import json
import secrets
import time

from telethon import errors, functions

from .audit import context, emit, explain, failure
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
        state["schedule"] = {}
        state["version"] = secrets.token_hex(16)
    state["signature"] = version
    state.update(config=revision, targets=sorted(targets), allowed=sorted(allowed),
                 queued=sorted(queued), checked=checked, blocked=False)
    return True


def due_at(state, chat, base_seconds):
    key = str(chat)
    schedule = state.get("schedule", {}).get(key)
    if schedule:
        return schedule["due"]
    return state.get("progress", {}).get(key, 0) + base_seconds


def record_scan(state, chat, cfg, *, successful, active, now):
    key = str(chat)
    schedule = state.setdefault("schedule", {})
    interval = cfg.scan_seconds
    previous = schedule.get(key)
    if not active and previous and previous["idle"]:
        interval = min(cfg.max_scan_seconds, max(interval, previous["interval"] * 2))
    schedule[key] = {"due": now + interval, "interval": interval, "idle": not active}
    if successful:
        state.setdefault("progress", {})[key] = now
    return interval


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
                canonical = await self.kube.request("cm", "config")
                if self.settings()[1] != rev or digest(canonical["data"]["policy.toml"].encode()) != rev:
                    raise PolicyChanged
                lease.check()
                if time.time() - checked >= cfg.policy_ttl:
                    raise PolicyChanged
                previous = state.get("version")
                state = await self.kube.change(lambda s: merge_snapshot(
                    s, rev, targets, allowed, queued, not cfg.dry_run, checked))
                event = "policy_refreshed" if state["version"] == previous else "policy_loaded"
                emit(event, f"Policy available for {len(targets)} watched chats with {len(allowed)} whitelisted users and {len(queued)} queued removals.",
                     targets=len(targets), whitelist_count=len(allowed), removal_count=len(queued),
                     reference_groups=len(cfg.policy.references), reference_roster_ttl_seconds=cfg.roster_ttl,
                     reference_roster_retry_seconds=cfg.roster_retry, dry_run=cfg.dry_run,
                     read_spacing_seconds=cfg.read_spacing, write_spacing_seconds=cfg.write_spacing,
                     reads_per_minute=cfg.reads_per_minute, writes_per_hour=cfg.writes_per_hour,
                     uncertain_write_cooldown_seconds=cfg.uncertain_write_cooldown,
                     scan_seconds=cfg.scan_seconds, scan_max_seconds=cfg.max_scan_seconds, scan_concurrency=cfg.scan_concurrency,
                     policy_generation=state["version"], refresh_seconds=cfg.policy_refresh,
                     snapshot_expires_at=checked + cfg.policy_ttl)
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
                emit("queue_ack", f"Removal checks finished in all watched chats for user {uid}. The control chat received a completion receipt.", user_id=int(uid), chat_id=cfg.receipt_chat)
        finally:
            write_guard.reset(guard_token)

    @staticmethod
    def block(state):
        state["blocked"] = True
        return True

    async def scan_chat(self, state, cfg, chat, lease):
        version = state["version"]
        pending_count = eligible = 0
        removal_needed = False
        started = time.monotonic()
        emit("scan_started", f"Checking queued removals and pending join requests in chat {chat}.",
             chat_id=chat, dry_run=cfg.dry_run)
        peer = await self.api.chat(chat)
        active = {uid for uid in state["queued"] if cfg.dry_run or not state["jobs"][str(uid)]["acked"]}
        for uid in sorted(active):
            job = state.get("jobs", {}).get(str(uid), {})
            if not cfg.dry_run and chat in job["done"]:
                continue
            try:
                with context(user_id=uid, operation="check_removal_membership"):
                    present = await self.api.member(peer, uid)
            except ValueError as exc:
                emit("kick_unresolved", f"Could not resolve queued user {uid} in chat {chat}. The removal stays pending for the next scan.", level="warning", chat_id=chat, user_id=uid, **failure(exc))
                self.shard_ok = False
                continue
            if present:
                removal_needed = True
                action = "Dry-run would remove" if cfg.dry_run else "Preparing to remove"
                emit("kick_intent", f"{action} queued user {uid} from chat {chat}.",
                     chat_id=chat, user_id=uid, dry_run=cfg.dry_run)
            else:
                emit("kick_absent", f"Queued user {uid} is already absent from chat {chat}. No removal is necessary.",
                     chat_id=chat, user_id=uid)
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
                    with context(user_id=uid, operation="remove_user"):
                        await self.api.kick(peer, uid)
                except WriteBudgetReached as exc:
                    emit("removal_deferred", f"Removal of user {uid} from chat {chat} is still queued. {exc} Read checks continue.",
                         chat_id=chat, user_id=uid, **failure(exc))
                    continue
                finally:
                    write_guard.reset(guard_token)
                emit("kick_sent", f"Telegram accepted the removal of user {uid} from chat {chat}.", chat_id=chat, user_id=uid)
            def done(s):
                item = self.current_job(s, version, uid, job["id"])
                if chat in item["done"]:
                    return False
                item["done"].append(chat)
                return True
            await self.kube.change(done)
        allowed = set(state["allowed"])
        async for uid, user, requested_at in self.api.pending(peer, with_dates=True):
            pending_count += 1
            if uid in active:
                emit("request_pending", f"User {uid} is in the removal queue. Leaving the join request pending in chat {chat}.",
                     chat_id=chat, user_id=uid, reason="queued_removal")
                continue
            expires = None
            reason = "whitelist" if uid in allowed else None
            unavailable = []
            if not reason:
                for group in cfg.policy.references:
                    membership = await self.members.lookup(self.api, version, cfg, group, uid)
                    if membership is None:
                        unavailable.append(group)
                    elif membership.present:
                        expires = membership.expires
                        reason = "reference"
                        break
            if reason:
                eligible += 1
                evidence = "the user is on the whitelist" if reason == "whitelist" else f"membership in reference group {group} was confirmed"
                action = "Dry-run would approve" if cfg.dry_run else "Preparing to approve"
                emit("approve_intent", f"{action} user {uid} in chat {chat} because {evidence}.",
                     chat_id=chat, user_id=uid, reason=reason, dry_run=cfg.dry_run)
                if not cfg.dry_run:
                    async def guard_approval():
                        await self.guard(version, lease)
                        if expires is not None and time.monotonic() >= expires:
                            raise PolicyChanged
                    guard_token = write_guard.set(guard_approval)
                    try:
                        with context(user_id=uid, operation="approve_request"):
                            approved = await self.api.approve(peer, user)
                    except WriteBudgetReached as exc:
                        emit("approval_deferred", f"User {uid} qualifies for chat {chat}. {exc} The request stays pending.",
                             chat_id=chat, user_id=uid, **failure(exc))
                        continue
                    finally:
                        write_guard.reset(guard_token)
                    if approved:
                        emit("approved", f"Telegram approved the join request for user {uid} in chat {chat}.",
                             chat_id=chat, user_id=uid, request_time=requested_at.isoformat(),
                             request_to_approval_seconds=round(time.time() - requested_at.timestamp(), 1))
                    else:
                        emit("request_already_handled", f"The join request for user {uid} in chat {chat} had already been handled.",
                             chat_id=chat, user_id=uid)
            elif unavailable:
                emit("request_pending", f"Leaving user {uid}'s request pending in chat {chat}. No available rule qualified the user and {len(unavailable)} reference roster(s) could not be checked.",
                     chat_id=chat, user_id=uid, reason="reference_roster_unavailable", unavailable_reference_chats=unavailable)
            else:
                emit("request_pending", f"Leaving user {uid}'s request pending in chat {chat}. The user did not match the whitelist or any reference group.",
                     chat_id=chat, user_id=uid, reason="no_matching_rule")
        emit("scan_completed", f"Finished chat {chat}. Checked {pending_count} join requests; {eligible} qualified for approval.",
             chat_id=chat, dry_run=cfg.dry_run, pending_requests=pending_count, eligible=eligible,
             queued_removals=len(active), duration_seconds=round(time.monotonic()-started, 1))
        return bool(eligible or removal_needed)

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
                if time.time() < due_at(state, chat, cfg.scan_seconds):
                    continue
                await self.guard(version, lease)
                active, successful = False, False
                try:
                    with context(chat_id=chat, shard=shard, dry_run=cfg.dry_run):
                        active = await self.scan_chat(state, cfg, chat, lease)
                        successful = True
                except (errors.ChatAdminRequiredError, ValueError) as exc:
                    emit("chat_scan_failed", f"Scan of chat {chat} could not finish. {explain(exc)} It will be retried.", level="error", chat_id=chat, shard=shard, dry_run=cfg.dry_run, **failure(exc))
                    self.shard_ok = False
                def mark(s):
                    if s.get("version") != version:
                        raise PolicyChanged
                    record_scan(s, chat, cfg, active=active, successful=successful, now=time.time())
                    return True
                saved = await self.kube.change(mark)
                delay = saved["schedule"][str(chat)]["interval"]
                emit("scan_scheduled", f"Chat {chat} is eligible for its next scan in {delay} seconds.",
                     chat_id=chat, next_scan_seconds=delay, active=active, successful=successful)
        finally:
            write_guard.reset(token)

    async def scan_due(self, due, concurrency):
        # Claim a lease only when a scan slot is free. Each shard owns disjoint chats.
        pending = iter(sorted(due, key=lambda shard: (shard - self.index) % self.shards))
        failures = []

        async def scan_next():
            for shard in pending:
                if failures:
                    return
                try:
                    lease = await self.kube.acquire(f"shard-{shard}")
                    if lease:
                        async with lease.held():
                            await self.scan(lease, shard)
                except asyncio.CancelledError:
                    self.shard_ok = False
                    raise
                except Exception as exc:
                    # Let other in-flight scans finish, including their Telegram writes.
                    failures.append(exc)
                    return

        async with asyncio.TaskGroup() as tasks:
            for _ in range(min(concurrency, len(due))):
                tasks.create_task(scan_next())
        if failures:
            raise failures[0]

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
                           if time.time() >= due_at(state, chat, cfg.scan_seconds)}
                    self.shard_ok = True
                    await self.scan_due(due, cfg.scan_concurrency)
            except Exception as exc:
                if controller:
                    self.control_ok = False
                else:
                    self.shard_ok = False
                component = "policy refresh" if controller else "moderation scan"
                reason = str(exc) if isinstance(exc, SourceError) else explain(exc)
                retry = 30 if isinstance(exc, WriteBudgetReached) else 10
                emit("cycle_paused", f"Paused the {component}. {reason} Retrying after {retry} seconds.",
                     level="warning", component=component, retry_seconds=retry, **failure(exc))
                await asyncio.sleep(retry)
            await asyncio.sleep(3)
