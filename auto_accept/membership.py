"""Keep complete Telegram reference rosters in worker memory for one policy generation."""

import asyncio
from dataclasses import dataclass, field
import time

from telethon import errors

from .audit import context, emit, explain, failure
from .rate import restriction
from .telegram import SourceError


@dataclass(frozen=True)
class Roster:
    members: frozenset[int]
    expires: float


@dataclass(frozen=True)
class Membership:
    present: bool
    expires: float


@dataclass
class GroupCache:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    roster: Roster | None = None
    retry_after: float = 0


class MembershipCache:
    def __init__(self):
        self.generation = None
        self.groups = {}

    async def lookup(self, api, generation, cfg, group, uid):
        if generation != self.generation:
            self.groups.clear()
            self.generation = generation
        entry = self.groups.get(group)
        if entry is None:
            entry = self.groups[group] = GroupCache()
        # Older in-flight lookups retain their own entry after a policy edit.
        async with entry.lock:
            return await self.lookup_group(api, cfg, group, uid, entry)

    async def lookup_group(self, api, cfg, group, uid, entry):
        now = time.monotonic()
        if now < entry.retry_after:
            return None
        roster = entry.roster
        source = "cache"
        if roster is None or now >= roster.expires:
            entry.roster = None
            with context(reference_chat_id=group, operation="refresh_reference_roster"):
                emit("reference_roster_refreshing", f"Reading the complete member list for reference group {group}.")
                try:
                    deadline = now + cfg.roster_ttl
                    async with asyncio.timeout(cfg.roster_ttl):
                        members = await api.roster(await api.chat(group))
                    if time.monotonic() >= deadline:
                        raise SourceError("the roster TTL elapsed before the last page arrived")
                except (ValueError, errors.RPCError, TimeoutError) as exc:
                    if restriction(exc):
                        raise
                    entry.retry_after = time.monotonic() + cfg.roster_retry
                    detail = str(exc) if isinstance(exc, SourceError) else explain(exc)
                    emit("reference_roster_unavailable",
                         f"Could not verify the complete member list for reference group {group}. {detail}. "
                         f"Other admission rules remain available. This group can retry in {cfg.roster_retry} seconds.",
                         level="warning", retry_seconds=cfg.roster_retry, **failure(exc))
                    return None
                roster = Roster(members, deadline)
                entry.roster = roster
                entry.retry_after = 0
                source = "telegram"
                emit("reference_roster_loaded", f"Cached all {len(members)} members of reference group {group}.",
                     members=len(members), ttl_seconds=cfg.roster_ttl,
                     refresh_seconds=round(time.monotonic() - now, 1))

        present = uid in roster.members
        status = "is a member of" if present else "is absent from"
        emit("reference_membership", f"User {uid} {status} reference group {group} according to its complete roster.",
             user_id=uid, reference_chat_id=group, member=present, source=source,
             ttl_remaining_seconds=max(0, round(roster.expires - time.monotonic())))
        return Membership(present, roster.expires)
