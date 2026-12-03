"""Bounded per-pod cache for confirmed reference-group membership results."""

from collections import OrderedDict
from dataclasses import dataclass
import time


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
            return hit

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
        return answer
