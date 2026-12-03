from dataclasses import dataclass
from pathlib import Path
import tomllib

from .sources import ConfigError, Policy, chat_id, integer, table


@dataclass(frozen=True)
class Config:
    policy: Policy
    dry_run: bool
    scan_seconds: int
    receipt_chat: int | None
    rpc_spacing: int
    writes_per_hour: int
    resume_token: str
    policy_refresh: int
    policy_ttl: int
    member_positive_ttl: int
    member_negative_ttl: int
    member_cache_size: int

    @classmethod
    def decode(cls, raw):
        if len(raw) > 1024 * 1024:
            raise ConfigError("config too large")
        data = table(tomllib.loads(raw.decode("utf-8")), {"worker", "policy"})
        worker = table(data.get("worker", {}), {
            "dry_run", "scan_seconds", "receipt_chat", "rpc_spacing_seconds", "writes_per_hour",
            "resume_token", "policy_refresh_seconds", "policy_ttl_seconds",
            "membership_positive_ttl_seconds", "membership_negative_ttl_seconds", "membership_cache_size",
        })
        dry_run = worker.get("dry_run", True)
        if type(dry_run) is not bool:
            raise ConfigError("dry_run must be boolean")
        interval = integer(worker.get("scan_seconds", 300), 30, 86400)
        receipt = chat_id(worker["receipt_chat"]) if "receipt_chat" in worker else None
        policy = Policy.parse(data.get("policy", {}))
        if not dry_run and (policy.blacklist.ids or policy.blacklist.messages) and not receipt:
            raise ConfigError("configure a private receipt chat for live kicks")
        spacing = integer(worker.get("rpc_spacing_seconds", 10), 10, 3600)
        writes = integer(worker.get("writes_per_hour", 10), 1, 10)
        token = worker.get("resume_token", "")
        if not isinstance(token, str):
            raise ConfigError("resume_token must be a string")
        refresh = integer(worker.get("policy_refresh_seconds", 300), 30, 86400)
        ttl = integer(worker.get("policy_ttl_seconds", max(600, 2 * refresh)), refresh + 1, 172800)
        positive = integer(worker.get("membership_positive_ttl_seconds", 300), 0, 86400)
        negative = integer(worker.get("membership_negative_ttl_seconds", 60), 0, 86400)
        size = integer(worker.get("membership_cache_size", 4096), 1, 100000)
        return cls(policy, dry_run, interval, receipt, spacing, writes, token,
                   refresh, ttl, positive, negative, size)

    @classmethod
    def load(cls, path):
        return cls.decode(Path(path).read_bytes())
