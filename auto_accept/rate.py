"""Serialize account RPCs across pods and reserve each write before sending."""

import asyncio
from contextvars import ContextVar
import time
import uuid

from telethon import errors, functions

from .audit import emit


class AccountPaused(RuntimeError):
    pass


class WriteBudgetReached(RuntimeError):
    pass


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
         functions.channels.GetParticipantRequest, functions.messages.GetFullChatRequest,
         functions.contacts.ResolveUsernameRequest, functions.messages.GetChatInviteImportersRequest)
WRAPPERS = (functions.InvokeWithLayerRequest, functions.InitConnectionRequest, functions.InvokeWithoutUpdatesRequest)


def classify(request):
    while isinstance(request, WRAPPERS):
        request = request.query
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
                return await self.call(write, lambda: send(request, ordered=ordered))

        def guarded(request, ordered=False):
            if isinstance(request, functions.PingRequest):
                return send(request, ordered=ordered)
            return application(request, ordered)

        client._sender.send = guarded

    async def call(self, write, send):
        token = uuid.uuid4().hex
        while True:
            self.lease.check()
            cfg = self.config()
            now = time.time()
            wait = 0

            def reserve(state):
                nonlocal wait
                if state.get("hold") and state["hold"] != cfg.resume_token:
                    raise AccountPaused
                pending = state.get("inflight")
                if pending and pending["token"] != cfg.resume_token:
                    if now - pending["time"] > 90:
                        emit("ambiguous_rpc", resume_token=pending["token"])
                        raise AccountPaused
                    wait = 5
                    return False
                if pending and now - pending["time"] <= 90:
                    raise AccountPaused
                until = state.get("until", 0)
                if now < until:
                    raise AccountPaused
                wait = max(0, state.get("last", 0) + cfg.rpc_spacing - now)
                if wait:
                    return False
                writes = [t for t in state.get("writes", []) if now - t < 3600]
                if write:
                    if len(writes) >= cfg.writes_per_hour:
                        raise WriteBudgetReached
                    writes.append(now)
                state.update(last=now, inflight={"token": token, "time": now}, writes=writes)
                state.pop("hold", None)
                return True

            await self.kube.change(reserve, "budget")
            if not wait:
                break
            await asyncio.sleep(min(wait, 15))

        signal = None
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
                return await send()
        except BaseException as exc:
            signal = restriction(exc)
            if isinstance(exc, (TimeoutError, OSError, asyncio.CancelledError)) and write:
                signal = "manual"
            seconds = getattr(exc, "seconds", 0)
            raise
        finally:
            def finish(state):
                if (state.get("inflight") or {}).get("token") != token:
                    raise AccountPaused
                state.pop("inflight")
                state["last"] = time.time()
                if write:
                    state["writes"][-1] = state["last"]
                if signal == "manual":
                    state["hold"] = token
                elif signal == "timed":
                    state["until"] = max(state.get("until", 0), time.time() + seconds + 60)
                return True
            await self.kube.change(finish, "budget")
            if signal:
                emit("account_pause", reason=signal, wait_seconds=seconds + 60 if signal == "timed" else None,
                     resume_token=token if signal == "manual" else None)
