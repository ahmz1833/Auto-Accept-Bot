import unittest
from unittest.mock import AsyncMock, Mock, patch

from auto_accept.config import Config, ConfigError
from auto_accept.rate import Gate, WriteBudgetReached, write_guard
from auto_accept.worker import due_at, record_scan
from test_safety import MemoryStore


def config(extra=""):
    return Config.decode(("[worker]\ndry_run=false\n" + extra + "\n[policy]\nchats=[-2]").encode())


class PacingTests(unittest.IsolatedAsyncioTestCase):
    async def test_rolling_reads_spacing_and_live_update_across_replicas(self):
        cfg = config("read_spacing_seconds=1\nwrite_spacing_seconds=2\nreads_per_minute=60\nwrites_per_hour=200")
        store = MemoryStore()
        # Seed the reads of other replicas and a recently completed write.
        store.data["budget"] = {"reads": list(range(10000, 10060)), "last_read": 10059,
                                "last_write": 10059, "writes": [10059], "last": 10059}
        first, other = (Gate(store, lambda: cfg, Mock()) for _ in range(2))
        now = 10059.5
        calls = []
        async def advance(seconds):
            nonlocal now
            now += seconds
        async def send():
            calls.append(now)
        token = write_guard.set(AsyncMock())
        try:
            with patch("auto_accept.rate.time") as clock, patch("auto_accept.rate.asyncio.sleep", advance):
                clock.time.side_effect = lambda: now
                await first.call(False, send)
                await other.call(True, send)
                await other.call(False, send)
                await first.call(True, send)
                # Live change: the same gate now enforces five seconds between reads.
                cfg = config("read_spacing_seconds=5\nwrite_spacing_seconds=2\nreads_per_minute=60\nwrites_per_hour=200")
                await first.call(False, send)
        finally:
            write_guard.reset(token)
        self.assertEqual(calls, [10060, 10061, 10061, 10063, 10066])
        self.assertLessEqual(len(store.data["budget"]["reads"]), 60)

    async def test_read_window_independent_of_hourly_write_exhaustion(self):
        cfg = config("read_spacing_seconds=1\nwrite_spacing_seconds=2\nreads_per_minute=2\nwrites_per_hour=200")
        store = MemoryStore()
        store.data["budget"] = {"reads": [10000, 10001], "writes": [10000]*200}
        now = 10012
        async def advance(seconds):
            nonlocal now
            now += seconds
        gate = Gate(store, lambda: cfg, Mock())
        with patch("auto_accept.rate.time") as clock, patch("auto_accept.rate.asyncio.sleep", advance):
            clock.time.side_effect = lambda: now
            with self.assertRaises(WriteBudgetReached):
                await gate.call(True, AsyncMock())
            await gate.call(False, AsyncMock())
            self.assertEqual(now, 10060)

    async def test_zero_read_spacing_preserves_rolling_limit(self):
        cfg = config("read_spacing_seconds=0\nreads_per_minute=60")
        store = MemoryStore()
        gate = Gate(store, lambda: cfg, Mock())
        now = 10000
        stamps = []
        async def advance(seconds):
            nonlocal now
            now += seconds
        async def send():
            stamps.append(now)
        with patch("auto_accept.rate.time") as clock, patch("auto_accept.rate.asyncio.sleep", advance):
            clock.time.side_effect = lambda: now
            for _ in range(61):
                await gate.call(False, send)
        self.assertEqual(stamps, [10000] * 60 + [10060])


    async def test_zero_write_spacing_still_enforces_hourly_limit(self):
        cfg = config("write_spacing_seconds=0\nwrites_per_hour=2")
        store = MemoryStore()
        gate = Gate(store, lambda: cfg, Mock())
        sender = AsyncMock()
        token = write_guard.set(AsyncMock())
        try:
            with patch("auto_accept.rate.time.time", return_value=10000):
                await gate.call(True, sender)
                await gate.call(True, sender)
                with self.assertRaises(WriteBudgetReached) as caught:
                    await gate.call(True, sender)
            self.assertEqual(sender.await_count, 2)
            self.assertEqual(caught.exception.details, {
                "defer_reason": "hourly_limit", "retry_at": "1970-01-01T03:46:40+00:00",
                "writes_used": 2, "writes_per_hour": 2,
            })
        finally:
            write_guard.reset(token)

    async def test_active_legacy_cooldown_migrates_and_retunes_across_workers(self):
        cfg = config("uncertain_write_cooldown_seconds=300\nwrite_spacing_seconds=0")
        store = MemoryStore()
        store.data["budget"] = {"writes_paused_until": 13600, "writes": [10000]}
        gate = Gate(store, lambda: cfg, Mock())
        other = Gate(store, lambda: cfg, Mock())
        sender = AsyncMock()
        token = write_guard.set(AsyncMock())
        try:
            with patch("auto_accept.rate.time.time", return_value=10200):
                await gate.call(False, AsyncMock())
                with self.assertRaises(WriteBudgetReached) as caught:
                    await other.call(True, sender)
            self.assertEqual(store.data["budget"]["writes_paused_until"], 10300)
            self.assertEqual(caught.exception.details["defer_reason"], "uncertain_write")
            self.assertEqual(caught.exception.details["writes_used"], 1)
            sender.assert_not_awaited()
            cfg = config("uncertain_write_cooldown_seconds=210\nwrite_spacing_seconds=0")
            with patch("auto_accept.rate.time.time", return_value=10210):
                await other.call(True, sender)
            self.assertEqual(store.data["budget"]["writes"], [10000, 10210])
        finally:
            write_guard.reset(token)

    async def test_unknown_dispatched_write_charged_for_hour_and_pauses_only_configured_time(self):
        cfg = config("uncertain_write_cooldown_seconds=300\nwrite_spacing_seconds=0")
        store = MemoryStore()
        gate = Gate(store, lambda: cfg, Mock())
        token = write_guard.set(AsyncMock())
        try:
            with patch("auto_accept.rate.time.time", return_value=10000), self.assertRaises(TimeoutError):
                await gate.call(True, AsyncMock(side_effect=TimeoutError()))
            with patch("auto_accept.rate.time.time", return_value=10299), self.assertRaises(WriteBudgetReached):
                await gate.call(True, AsyncMock())
            with patch("auto_accept.rate.time.time", return_value=10300):
                await gate.call(True, AsyncMock())
            self.assertEqual(store.data["budget"]["writes"], [10000, 10300])
        finally:
            write_guard.reset(token)

    def test_legacy_spacing_and_validation(self):
        old = config("rpc_spacing_seconds=17")
        self.assertTrue(old.shared_spacing)
        self.assertEqual((old.read_spacing, old.write_spacing), (17,17))
        for setting in ("read_spacing_seconds=-1", "write_spacing_seconds=-1", "uncertain_write_cooldown_seconds=0",
                        "reads_per_minute=false", "scan_max_seconds=299"):
            with self.assertRaises(ConfigError):
                config(setting)

    def test_chat_backoff_resets_on_activity_and_honors_fixed_interval(self):
        cfg = config("scan_seconds=300\nscan_max_seconds=600")
        state = {}
        self.assertEqual(record_scan(state,-1,cfg,successful=True,active=False,now=1000),300)
        self.assertEqual(due_at(state,-1,300),1300)
        self.assertEqual(record_scan(state,-1,cfg,successful=True,active=False,now=1300),600)
        self.assertEqual(record_scan(state,-1,cfg,successful=True,active=False,now=1900),600)
        self.assertEqual(record_scan(state,-1,cfg,successful=True,active=True,now=2500),300)
        self.assertEqual(due_at({"progress":{"-1":500}},-1,300),800)
        fixed = config("scan_seconds=600\nscan_max_seconds=600")
        self.assertEqual(record_scan(state,-1,fixed,successful=False,active=False,now=3100),600)
        self.assertEqual(state["progress"]["-1"],2500)
