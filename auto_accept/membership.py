"""Bounded per-pod cache for confirmed reference-group membership results."""

from collections import OrderedDict
from dataclasses import dataclass
import time

from .audit import context, emit


@dataclass(frozen=True)
class Membership:
    present: bool
    expires: float | None


class MembershipCache:
    def __init__(self):
        self.generation = None
        self.entries = OrderedDict()

    async def lookup(self, api, generation, cfg, group, uid, user):
        if generation != self.generation:
            self.entries.clear()
            self.generation = generation
        key = (group, uid)
        hit = self.entries.get(key)
        if hit is not None and time.monotonic() < hit.expires:
            self.entries.move_to_end(key)
            self.report(group, uid, hit, "cache")
            return hit

        with context(user_id=uid, reference_chat_id=group, operation="check_reference_membership"):
            present = await api.member(await api.chat(group), user)
        ttl = cfg.member_positive_ttl if present else cfg.member_negative_ttl
        answer = Membership(present, time.monotonic() + ttl if ttl else None)
        if ttl:
            self.entries[key] = answer
            self.entries.move_to_end(key)
            if len(self.entries) > cfg.member_cache_size:
                self.entries.popitem(last=False)
        else:
            self.entries.pop(key, None)
        self.report(group, uid, answer, "telegram")
        return answer

    @staticmethod
    def report(group, uid, answer, source):
        status = "is a member of" if answer.present else "is absent from"
        effect = "This group qualifies the user for approval." if answer.present else "This group does not qualify the user for approval."
        ttl = max(0, round(answer.expires - time.monotonic())) if answer.expires else 0
        emit("reference_membership", f"User {uid} {status} reference group {group}. {effect}",
             user_id=uid, reference_chat_id=group, member=answer.present, source=source, ttl_remaining_seconds=ttl)
