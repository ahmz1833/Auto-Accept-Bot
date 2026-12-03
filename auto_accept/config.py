from dataclasses import dataclass
from pathlib import Path
import tomllib

from .sources import ConfigError, Policy, chat_id, table


@dataclass(frozen=True)
class Config:
    policy: Policy
    dry_run: bool
    scan_seconds: int
    receipt_chat: int | None
    read_spacing: int
    write_spacing: int
    reads_per_minute: int
    shared_spacing: bool
    writes_per_hour: int
    uncertain_write_cooldown: int
    resume_token: str
    policy_refresh: int
    policy_ttl: int
    roster_ttl: int
    roster_retry: int
    max_scan_seconds: int
    scan_concurrency: int

    @classmethod
    def decode(cls, raw):
        if len(raw) > 1024 * 1024:
            raise ConfigError("config too large")
        data = table(tomllib.loads(raw.decode("utf-8")), {"worker", "policy"})
        worker = table(data.get("worker", {}), {
            "dry_run", "scan_seconds", "scan_concurrency", "receipt_chat", "rpc_spacing_seconds", "writes_per_hour",
            "resume_token", "policy_refresh_seconds", "policy_ttl_seconds", "scan_max_seconds",
            "read_spacing_seconds", "write_spacing_seconds", "reads_per_minute", "uncertain_write_cooldown_seconds",
            "reference_roster_ttl_seconds", "reference_roster_retry_seconds",
            "membership_positive_ttl_seconds", "membership_negative_ttl_seconds", "membership_cache_size",
        })
        dry_run = worker.get("dry_run", True)
        if type(dry_run) is not bool:
            raise ConfigError("dry_run must be boolean")
        def setting(name, default, low, high):
            value = worker.get(name, default)
            if type(value) is not int or not low <= value <= high:
                raise ConfigError(f"{name} must be an integer from {low} through {high}")
            return value

        concurrency = setting("scan_concurrency", 1, 1, 16)
        interval = setting("scan_seconds", 300, 30, 86400)
        receipt = chat_id(worker["receipt_chat"]) if "receipt_chat" in worker else None
        policy = Policy.parse(data.get("policy", {}))
        if not dry_run and (policy.blacklist.ids or policy.blacklist.messages) and not receipt:
            raise ConfigError("configure a private receipt chat for live kicks")
        legacy = setting("rpc_spacing_seconds", 10, 1, 3600)
        shared = "read_spacing_seconds" not in worker and "write_spacing_seconds" not in worker
        read_spacing = setting("read_spacing_seconds", legacy, 0, 3600)
        write_spacing = setting("write_spacing_seconds", legacy, 0, 3600)
        reads = setting("reads_per_minute", 60, 1, 3600)
        writes = setting("writes_per_hour", 10, 1, 86400)
        cooldown = setting("uncertain_write_cooldown_seconds", 300, 1, 86400)
        maximum = setting("scan_max_seconds", max(interval, 600), interval, 86400)
        token = worker.get("resume_token", "")
        if not isinstance(token, str):
            raise ConfigError("resume_token must be a string")
        refresh = setting("policy_refresh_seconds", 300, 30, 86400)
        ttl = setting("policy_ttl_seconds", max(600, 2 * refresh), refresh + 1, 172800)
        # Policies written for the per-user cache can be loaded during a rolling upgrade.
        # Their size and per-answer lifetimes do not describe a complete roster.
        roster_ttl = setting("reference_roster_ttl_seconds", 900, 1, 86400)
        retry = setting("reference_roster_retry_seconds", 300, 1, 86400)
        return cls(policy, dry_run, interval, receipt, read_spacing, write_spacing, reads, shared,
                   writes, cooldown, token, refresh, ttl, roster_ttl, retry, maximum, concurrency)

    @classmethod
    def load(cls, path):
        return cls.decode(Path(path).read_bytes())
