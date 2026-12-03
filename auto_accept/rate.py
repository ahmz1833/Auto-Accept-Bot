"""Serialize account RPCs across pods and reserve each write before sending."""

import asyncio
from contextvars import ContextVar
from datetime import datetime, timezone
import time
import uuid
from urllib.error import HTTPError

from telethon import errors, functions

from .audit import emit, explain, failure


class AccountPaused(RuntimeError):
    pass


class WriteBudgetReached(RuntimeError):
    def __init__(self, reason, until, used, limit):
        retry_at = datetime.fromtimestamp(until, timezone.utc).isoformat(timespec="seconds")
        self.details = dict(defer_reason=reason, retry_at=retry_at, writes_used=used, writes_per_hour=limit)
        cause = ("A previous write has an uncertain outcome" if reason == "uncertain_write"
                 else "The rolling hourly write limit has been reached")
        super().__init__(f"{cause}. Writes can resume at {retry_at}. The rolling budget has used {used} of {limit} writes.")


def write_cooldown(state, now, seconds, interrupted_at=None):
    until = state.get("writes_paused_until", 0)
    if until > now:
        # Older workers stored a deadline exactly one hour after the uncertain write.
        started = state.get("uncertain_write_at", until - 3600)
        interrupted_at = started if interrupted_at is None else max(started, interrupted_at)
    if interrupted_at is None:
        return 0
    state["uncertain_write_at"] = interrupted_at
    state["writes_paused_until"] = interrupted_at + seconds
    return state["writes_paused_until"]


class PolicyChanged(RuntimeError):
    pass


# Only a worker acting under a current shard/control lease may send a write.
write_guard = ContextVar("write_guard", default=None)

WRITES = (functions.messages.HideChatJoinRequestRequest, functions.messages.DeleteChatUserRequest,
          functions.channels.EditBannedRequest, functions.messages.SendMessageRequest)
READS = (functions.help.GetConfigRequest, functions.updates.GetStateRequest,
         functions.updates.GetDifferenceRequest, functions.users.GetUsersRequest,
         functions.messages.GetDialogFiltersRequest, functions.messages.GetDialogsRequest,
         functions.messages.GetMessagesRequest, functions.channels.GetMessagesRequest,
         functions.channels.GetChannelsRequest, functions.messages.GetChatsRequest,
         functions.channels.GetFullChannelRequest, functions.channels.GetParticipantsRequest,
         functions.channels.GetParticipantRequest, functions.messages.GetFullChatRequest,
         functions.contacts.ResolveUsernameRequest, functions.messages.GetChatInviteImportersRequest)
WRAPPERS = (functions.InvokeWithLayerRequest, functions.InitConnectionRequest, functions.InvokeWithoutUpdatesRequest)


def unwrap(request):
    while isinstance(request, WRAPPERS):
        request = request.query
    return request


def classify(request):
    request = unwrap(request)
    if isinstance(request, WRITES):
        return True
    if isinstance(request, READS):
        return False
    raise AccountPaused("unsupported Telegram method")


def restriction(exc):
    name = type(exc).__name__
    indication = str(getattr(exc, "message", "")).upper()
    if any(s in (name + indication).lower() for s in
           ("peerflood", "peer_flood", "frozen", "restricted", "deactivated",
            "numberbanned", "phone_number_banned", "authkeyduplicated", "auth_key_duplicated",
            "sessionrevoked", "authkeyunregistered", "spam")):
        return "manual"
    if isinstance(exc, errors.FloodError) or getattr(exc, "code", None) in (420, 429):
        return "timed" if getattr(exc, "seconds", 0) > 0 else "manual"
    return None


class Gate:
    def __init__(self, kube, config, lease):
        self.kube = kube
        self.config = config
        self.lease = lease
        self.local = asyncio.Lock()

    def install(self, client):
        # Telethon 1.45 also sends connection initialization directly via its
        # sender. Guard the resolved request here so helper lookups are counted.
        send = client._sender.send

        async def application(request, ordered):
            write = classify(request)
            async with self.local:
                return await self.call(write, lambda: send(request, ordered=ordered), type(unwrap(request)).__name__)

        def guarded(request, ordered=False):
            if isinstance(request, functions.PingRequest):
                return send(request, ordered=ordered)
            return application(request, ordered)

        client._sender.send = guarded

    async def change_budget(self, edit, stage, method):
        for attempt in range(1, 4):
            try:
                return await self.kube.change(edit, "budget")
            except OSError as exc:
                if attempt == 3 or (isinstance(exc, HTTPError) and exc.code != 429 and exc.code < 500):
                    raise
                emit("budget_update_retry",
                     f"Kubernetes did not confirm the budget {stage} for {method}. "
                     f"Retrying the budget update in {attempt} second(s).",
                     level="warning", method=method, budget_stage=stage, attempt=attempt, **failure(exc))
                await asyncio.sleep(attempt)

    async def call(self, write, send, method="unknown"):
        token = uuid.uuid4().hex
        last_kind = "last_write" if write else "last_read"
        while True:
            self.lease.check()
            cfg = self.config()
            wait = 0
            recovered = None

            def reserve(state):
                nonlocal wait, recovered
                wait, recovered = 0, None
                now = time.time()
                if state.get("hold") and state["hold"] != cfg.resume_token:
                    raise AccountPaused
                pending = state.get("inflight")
                if pending:
                    # The previous PUT may have committed before its response timed out.
                    if pending["token"] == token:
                        return False
                    if now - pending["time"] <= 90:
                        wait = 5
                        return False
                    # Older releases recorded only a token and reservation time.
                    # Each write was already charged before it could reach Telegram.
                    was_write = pending.get("write", pending["time"] in state.get("writes", []))
                    if was_write:
                        write_cooldown(state, now, cfg.uncertain_write_cooldown, pending["time"])
                    recovered = "write" if was_write else "read"
                    del state["inflight"]
                    return True
                until = state.get("until", 0)
                if now < until:
                    raise AccountPaused
                last = state.get("last", 0)
                previous = last if cfg.shared_spacing else state.get(last_kind, last)
                spacing = cfg.write_spacing if write else cfg.read_spacing
                wait = max(0, previous + spacing - now)
                reads = [t for t in state.get("reads", []) if now - t < 60]
                if not write and len(reads) >= cfg.reads_per_minute:
                    wait = max(wait, reads[-cfg.reads_per_minute] + 60 - now)
                if wait:
                    return False
                writes = [t for t in state.get("writes", []) if now - t < 3600]
                cooldown_until = write_cooldown(state, now, cfg.uncertain_write_cooldown)
                if write:
                    limit = cfg.writes_per_hour
                    quota_until = writes[-limit] + 3600 if len(writes) >= limit else 0
                    if now < max(cooldown_until, quota_until):
                        reason = "uncertain_write" if cooldown_until > quota_until else "hourly_limit"
                        raise WriteBudgetReached(reason, max(cooldown_until, quota_until), len(writes), limit)
                    writes.append(now)
                else:
                    reads.append(now)
                state["reads"] = reads
                state[last_kind] = now
                state.update(last=now, inflight={"token": token, "time": now, "write": write, "method": method}, writes=writes)
                state.pop("hold", None)
                return True

            await self.change_budget(reserve, "reservation", method)
            if recovered:
                emit("interrupted_rpc_recovered", f"Recovered an unfinished Telegram {recovered} reservation. Reads can continue.", kind=recovered)
                continue
            if not wait:
                break
            await asyncio.sleep(min(wait, 15))

        signal = None
        dispatched = False
        seconds = 0
        try:
            self.lease.check()
            if write:
                guard = write_guard.get()
                if self.config().dry_run or guard is None:
                    raise PolicyChanged
                await guard()
            self.lease.check()
            async with asyncio.timeout(30):
                dispatched = True
                return await send()
        except BaseException as exc:
            signal = restriction(exc)
            if dispatched and write and isinstance(exc, (TimeoutError, OSError, asyncio.CancelledError)):
                signal = "uncertain_write"
            expected = isinstance(exc, (errors.UserNotParticipantError, errors.HideRequesterMissingError,
                                        errors.RandomIdDuplicateError, asyncio.CancelledError))
            if dispatched and not expected:
                emit("rpc_failed", f"Telegram request {method} failed. {explain(exc)}",
                     level="error", method=method, operation="write" if write else "read",
                     restriction=signal, **failure(exc))
            seconds = getattr(exc, "seconds", 0)
            raise
        finally:
            completed_at = time.time()
            def finish(state):
                if state.get("last_finished_token") == token:
                    return False
                if (state.get("inflight") or {}).get("token") != token:
                    raise AccountPaused
                state.pop("inflight")
                state["last_finished_token"] = token
                state["last"] = completed_at
                if write and dispatched:
                    state["writes"][-1] = state["last"]
                elif not write and dispatched:
                    state["reads"][-1] = state["last"]
                elif write:
                    state["writes"].pop()  # The final policy or TTL guard stopped dispatch.
                if dispatched:
                    state[last_kind] = state["last"]
                if signal == "uncertain_write":
                    write_cooldown(state, completed_at, cfg.uncertain_write_cooldown, completed_at)
                elif signal == "manual":
                    state["hold"] = token
                elif signal == "timed":
                    state["until"] = max(state.get("until", 0), time.time() + seconds + 60)
                return True
            await self.change_budget(finish, "completion", method)
            if signal:
                message = {"manual": "Telegram reported an account restriction. All replicas are paused until the operator resolves it and acknowledges this hold.",
                           "timed": f"Telegram requested a {seconds}-second wait. All replicas resume automatically after the additional 60-second margin.",
                           "uncertain_write": f"A write was interrupted with an unknown outcome. Reads continue. Writes resume after {cfg.uncertain_write_cooldown} seconds."}
                emit("account_pause", message[signal], level="warning", reason=signal, wait_seconds=cfg.uncertain_write_cooldown if signal == "uncertain_write" else seconds + 60 if signal == "timed" else None,
                     resume_token=token if signal == "manual" else None)
