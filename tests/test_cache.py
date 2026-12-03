import unittest
from unittest.mock import AsyncMock, Mock, patch

from auto_accept.config import Config, ConfigError
from auto_accept.membership import MembershipCache
from auto_accept.rate import PolicyChanged, write_guard
from auto_accept.worker import Worker, fresh


class CacheTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.cfg = Config.decode(b"[policy]\nchats=[-12]\nreferences=[-22]")
        self.cache = MembershipCache()
        self.api = AsyncMock()

    async def lookup(self, uid, generation="v1"):
        return await self.cache.lookup(self.api, generation, self.cfg, -22, uid, uid)

    async def test_positive_and_negative_expire_independently(self):
        self.api.member.side_effect = [True, False, True, False]
        with patch("auto_accept.membership.time") as clock:
            clock.monotonic.return_value = 1000
            self.assertTrue((await self.lookup(2)).present)
            self.assertFalse((await self.lookup(3)).present)
            clock.monotonic.return_value = 1059
            self.assertFalse((await self.lookup(3)).present)
            clock.monotonic.return_value = 1060
            self.assertTrue((await self.lookup(3)).present)
            clock.monotonic.return_value = 1299
            self.assertTrue((await self.lookup(2)).present)
            clock.monotonic.return_value = 1300
            self.assertFalse((await self.lookup(2)).present)
        self.assertEqual(self.api.member.await_count, 4)

    async def test_generation_eviction_and_errors(self):
        self.cfg = Config.decode(b"[worker]\nmembership_cache_size=1\n[policy]\nchats=[-10]")
        self.api.member.side_effect = [True, True, False, RuntimeError(), True]
        await self.lookup(2)
        await self.lookup(3)
        self.assertFalse((await self.lookup(2)).present)
        with self.assertRaises(RuntimeError):
            await self.lookup(2, "v2")
        self.assertTrue((await self.lookup(2, "v2")).present)
        self.assertEqual(self.api.member.await_count, 5)

    async def test_zero_disables_reuse(self):
        self.cfg = Config.decode(b"[worker]\nmembership_positive_ttl_seconds=0\n[policy]\nchats=[-10]")
        self.api.member.return_value = True
        self.assertIsNone((await self.lookup(2)).expires)
        await self.lookup(2)
        self.assertEqual(self.api.member.await_count, 2)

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
        async def pending(peer):
            yield 42, 42
        self.api.pending = pending
        self.api.member.return_value = True
        state = {"version":"v1", "queued":[], "allowed":[]}
        with patch("auto_accept.worker.time") as clock, patch("auto_accept.membership.time") as cache_clock:
            cache_clock.monotonic.return_value = 100
            clock.monotonic.return_value = 400
            async def delayed_dispatch(*args):
                await write_guard.get()()
                self.fail("expired decision reached dispatch")
            self.api.approve.side_effect = delayed_dispatch
            with self.assertRaises(PolicyChanged):
                await worker.scan_chat(state, cfg, -12, Mock())
