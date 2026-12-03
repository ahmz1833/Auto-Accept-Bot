from datetime import datetime, timezone
import asyncio
import unittest
from unittest.mock import AsyncMock, Mock, patch

from telethon import errors

from auto_accept.telegram import SourceError
from auto_accept.config import Config, ConfigError
from auto_accept.membership import MembershipCache
from auto_accept.rate import AccountPaused, PolicyChanged, write_guard
from auto_accept.worker import Worker, fresh


class CacheTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.cfg = Config.decode(b"[policy]\nchats=[-12]\nreferences=[-22]")
        self.cache = MembershipCache()
        self.api = AsyncMock()


    async def lookup(self, uid, generation="v1", group=-22):
        return await self.cache.lookup(self.api, generation, self.cfg, group, uid)

    async def test_one_roster_serves_all_applicants_until_expiry(self):
        self.api.roster.side_effect = [frozenset([2, 3]), frozenset([3, 4])]
        with patch("auto_accept.membership.time") as clock:
            clock.monotonic.return_value = 100
            self.assertTrue((await self.lookup(2)).present)
            clock.monotonic.return_value = 999
            self.assertTrue((await self.lookup(3)).present)
            self.assertFalse((await self.lookup(4)).present)
            self.api.roster.assert_awaited_once()
            clock.monotonic.return_value = 1000
            self.assertTrue((await self.lookup(4)).present)
            self.assertFalse((await self.lookup(2)).present)
        self.assertEqual(self.api.roster.await_count, 2)
        self.api.member.assert_not_awaited()

    async def test_expired_group_failure_isolated_and_retries(self):
        self.api.roster.side_effect = [frozenset([2]), SourceError("partial"), frozenset([3]), frozenset([4])]
        with patch("auto_accept.membership.time") as clock:
            clock.monotonic.return_value = 0
            self.assertTrue((await self.lookup(2)).present)
            clock.monotonic.return_value = 900
            self.assertIsNone(await self.lookup(2))
            self.assertTrue((await self.lookup(3, group=-23)).present)
            clock.monotonic.return_value = 1199
            self.assertIsNone(await self.lookup(5))
            self.assertEqual(self.api.roster.await_count, 3)
            clock.monotonic.return_value = 1200
            self.assertTrue((await self.lookup(4)).present)
            self.assertFalse((await self.lookup(2)).present)

    async def test_policy_generation_clears_both_rosters_and_retry_times(self):
        self.api.roster.side_effect = [frozenset([2]), SourceError("hidden"), frozenset([3]), frozenset()]
        self.assertTrue((await self.lookup(2)).present)
        self.assertIsNone(await self.lookup(2, group=-23))
        self.assertTrue((await self.lookup(3, "v2", group=-23)).present)
        self.assertFalse((await self.lookup(2, "v2")).present)

    async def test_account_guard_signals_propagate(self):
        for exc in [errors.FloodWaitError(None, capture=30), errors.PeerFloodError(None), AccountPaused()]:
            self.api.roster.side_effect = exc
            with self.assertRaises(type(exc)):
                await self.lookup(2)

    def test_roster_settings(self):
        def config(settings):
            return Config.decode(b"[worker]\n" + settings + b"\n[policy]\nchats=[-12]")
        legacy = config(b"membership_positive_ttl_seconds=300\nmembership_negative_ttl_seconds=60\nmembership_cache_size=4096")
        self.assertEqual(legacy.roster_ttl, 900)
        cfg = config(b"reference_roster_ttl_seconds=1800\nreference_roster_retry_seconds=60")
        self.assertEqual((cfg.roster_ttl, cfg.roster_retry), (1800, 60))
        with self.assertRaises(ConfigError):
            config(b"reference_roster_ttl_seconds=0")

    def test_snapshot_expiry_and_invalid_config(self):
        with patch("auto_accept.worker.time") as clock:
            state = {"config": "same", "checked": 100, "blocked": False}
            clock.time.return_value = 699
            self.assertTrue(fresh(state, "same", self.cfg.policy_ttl))
            clock.time.return_value = 700
            self.assertFalse(fresh(state, "same", self.cfg.policy_ttl))
            clock.time.return_value = 150
            self.assertFalse(fresh(state, "edited", self.cfg.policy_ttl))
            self.assertFalse(fresh(dict(state, blocked=True), "same", self.cfg.policy_ttl))
        with self.assertRaises(ConfigError):
            Config.decode(b"[worker]\npolicy_refresh_seconds=600\npolicy_ttl_seconds=600\n[policy]\nchats=[-10]")

    async def test_expired_positive_cannot_authorize_queued_write(self):
        cfg = Config.decode(b"[worker]\ndry_run=false\n[policy]\nchats=[-12]\nreferences=[-22]")
        worker = Worker(Mock(), self.api, lambda: (cfg, "cfg"), Mock(), 0, 16)
        worker.guard = AsyncMock()
        async def pending(peer, *, with_dates):
            yield 42, 42, datetime.fromtimestamp(100, timezone.utc)
        self.api.pending = pending
        self.api.roster.return_value = frozenset([42])
        state = {"version":"v1", "queued":[], "allowed":[]}
        with patch("auto_accept.worker.time") as clock, patch("auto_accept.membership.time") as cache_clock:
            cache_clock.monotonic.return_value = 100
            clock.monotonic.return_value = 1000
            async def delayed_dispatch(*args):
                await write_guard.get()()
                self.fail("expired decision reached dispatch")
            self.api.approve.side_effect = delayed_dispatch
            with self.assertRaises(PolicyChanged):
                await worker.scan_chat(state, cfg, -12, Mock())

    async def test_parallel_lookups_share_one_refresh(self):
        busy = asyncio.Event()
        release = asyncio.Event()
        async def roster(_):
            busy.set()
            await release.wait()
            return frozenset([2, 3])
        self.api.roster.side_effect = roster
        first = asyncio.create_task(self.lookup(2))
        await busy.wait()
        second = asyncio.create_task(self.lookup(3))
        await asyncio.sleep(0)
        release.set()
        answers = await asyncio.gather(first, second)
        self.assertTrue(all(m.present for m in answers))
        self.assertEqual(self.api.roster.await_count, 1)
