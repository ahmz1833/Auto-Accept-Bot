import asyncio
import copy
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telethon import errors, functions, types

from auto_accept.kube import Conflict, Kubernetes, LeaseLost, api_endpoint
from auto_accept.rate import AccountPaused, Gate, PolicyChanged, WriteBudgetReached, classify, write_guard


class MemoryStore:
    def __init__(self):
        self.data = {}

    async def change(self, edit, suffix="state"):
        state = copy.deepcopy(self.data.get(suffix, {}))
        if edit(state):
            self.data[suffix] = state
        return state

    async def state(self, suffix="state"):
        return copy.deepcopy(self.data.get(suffix, {}))


class AccountSafetyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.kube = MemoryStore()
        self.cfg = SimpleNamespace(dry_run=False, shared_spacing=True, read_spacing=10, write_spacing=10, reads_per_minute=60, writes_per_hour=10, uncertain_write_cooldown=300, resume_token="")
        self.a, self.b = (Gate(self.kube, lambda: self.cfg, Mock()) for _ in range(2))

    async def test_flood_wait_applies_across_sessions_and_survives_restart(self):
        with patch("auto_accept.rate.time.time", return_value=1000):
            sender = AsyncMock(side_effect=errors.FloodWaitError(None, capture=42))
            with self.assertRaises(errors.FloodWaitError):
                await self.a.call(False, sender)
            self.assertEqual(self.kube.data["budget"]["until"], 1102)
        other = AsyncMock()
        for stamp in (1043, 1101):
            with patch("auto_accept.rate.time.time", return_value=stamp), self.assertRaises(AccountPaused):
                await self.b.call(False, other)
        other.assert_not_awaited()
        with patch("auto_accept.rate.time.time", return_value=1103):
            await self.b.call(False, other)
        other.assert_awaited_once()

    async def test_spam_signal_needs_token_and_preserves_budget(self):
        with self.assertRaises(errors.PeerFloodError):
            await self.a.call(False, AsyncMock(side_effect=errors.PeerFloodError(None)))
        b = self.kube.data["budget"]
        with self.assertRaises(AccountPaused):
            await self.b.call(False, AsyncMock())
        self.cfg.resume_token = b["hold"]
        with patch("auto_accept.rate.time.time", return_value=time.time() + 20):
            await self.b.call(False, AsyncMock())
        self.assertNotIn("hold", self.kube.data["budget"])

    async def test_hour_limit_shared_restart_and_dry_run(self):
        token = write_guard.set(AsyncMock())
        self.addCleanup(write_guard.reset, token)
        for i in range(10):
            with patch("auto_accept.rate.time.time", return_value=10000 + i * 15):
                await self.a.call(True, AsyncMock())
        other = AsyncMock()
        with patch("auto_accept.rate.time.time", return_value=13599), self.assertRaises(WriteBudgetReached):
            await self.b.call(True, other)
        other.assert_not_awaited()
        self.cfg.dry_run = True
        with patch("auto_accept.rate.time.time", return_value=13601), self.assertRaises(PolicyChanged):
            await self.b.call(True, other)
        other.assert_not_awaited()


    async def test_kubernetes_timeouts_do_not_replay_or_charge_a_write_twice(self):
        for stage in ("reserve", "finish"):
            for committed in (False, True):
                with self.subTest(stage=stage, committed=committed):
                    store = MemoryStore()
                    change = store.change
                    failed = False

                    async def flaky(edit, suffix):
                        nonlocal failed
                        if edit.__name__ == stage and not failed:
                            failed = True
                            if committed:
                                await change(edit, suffix)
                            raise TimeoutError()
                        return await change(edit, suffix)

                    store.change = flaky
                    gate = Gate(store, lambda: self.cfg, Mock())
                    send = AsyncMock(return_value="approved")
                    token = write_guard.set(AsyncMock())
                    try:
                        with patch("auto_accept.rate.asyncio.sleep", new_callable=AsyncMock):
                            self.assertEqual(await gate.call(True, send), "approved")
                    finally:
                        write_guard.reset(token)
                    send.assert_awaited_once()
                    self.assertTrue(failed)
                    self.assertEqual(len(store.data["budget"]["writes"]), 1)
                    self.assertNotIn("inflight", store.data["budget"])
                    self.assertNotIn("writes_paused_until", store.data["budget"])

    async def test_exclusive_inflight_reservation(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow():
            entered.set()
            await release.wait()

        a = asyncio.create_task(self.a.call(False, slow))
        await entered.wait()
        b_send = AsyncMock()
        b = asyncio.create_task(self.b.call(False, b_send))
        await asyncio.sleep(0)
        b_send.assert_not_awaited()
        b.cancel()
        await asyncio.gather(b, return_exceptions=True)
        release.set()
        await a

    async def test_crashed_read_recovers_without_acknowledgment(self):
        self.kube.data["budget"] = {"inflight": {"token": "attempt", "time": time.time() - 100}}
        sender = AsyncMock()
        await self.b.call(False, sender)
        sender.assert_awaited_once()
        self.assertNotIn("inflight", self.kube.data["budget"])

    async def test_crashed_write_allows_reads_and_quarantines_writes(self):
        for recorded in ({"write": True}, {}):
            started = 10000
            self.kube.data["budget"] = {"inflight": {"token": "old", "time": started, **recorded},
                                        "writes": [started]}
            with patch("auto_accept.rate.time.time", return_value=10100):
                await self.b.call(False, AsyncMock())
            with patch("auto_accept.rate.time.time", return_value=10120), self.assertRaises(WriteBudgetReached):
                await self.a.call(True, AsyncMock())
            token = write_guard.set(AsyncMock())
            try:
                with patch("auto_accept.rate.time.time", return_value=10300):
                    await self.b.call(True, AsyncMock())
            finally:
                write_guard.reset(token)

    def test_only_supported_application_methods_are_sent(self):
        write = functions.messages.DeleteChatUserRequest(4, 8)
        self.assertTrue(classify(functions.InvokeWithoutUpdatesRequest(write)))
        self.assertFalse(classify(functions.updates.GetStateRequest()))
        with self.assertRaises(AccountPaused):
            classify(functions.contacts.GetContactsRequest(0))

    async def test_sender_hook_preserves_keepalive_and_budgets_wrapped_reads(self):
        send = Mock(return_value=asyncio.get_running_loop().create_future())
        send.return_value.set_result("ok")
        client = SimpleNamespace(_sender=SimpleNamespace(send=send))
        self.a.install(client)
        self.assertIs(client._sender.send(functions.PingRequest(123)), send.return_value)
        self.assertFalse(self.kube.data)
        self.assertEqual(await client._sender.send(functions.InvokeWithoutUpdatesRequest(
            functions.users.GetUsersRequest([types.InputUserSelf()]))), "ok")
        self.assertIn("last", self.kube.data["budget"])


class KubeTests(unittest.IsolatedAsyncioTestCase):
    def test_uses_injected_api_address_without_dns(self):
        for host, expected in (("192.0.2.1", "192.0.2.1"), ("2001:db8::1", "[2001:db8::1]")):
            env = {"KUBERNETES_SERVICE_HOST": host, "KUBERNETES_SERVICE_PORT": "6443"}
            self.assertEqual(api_endpoint(env), f"https://{expected}:6443")

    async def test_conflict_retries_against_new_state(self):
        api = object.__new__(Kubernetes)
        api.cache = {}
        api.request = AsyncMock(side_effect=[
            {"metadata": {"resourceVersion": "1"}}, Conflict(),
            {"metadata": {"resourceVersion": "2"}, "data": {"state.json": '{"other":1}'}}, {},
        ])
        await api.change(lambda s: s.setdefault("mine", 2))
        last = api.request.await_args.args[-1]
        self.assertEqual(last["metadata"]["resourceVersion"], "2")
        self.assertEqual(last["data"]["state.json"], '{"mine":2,"other":1}')

    async def test_lease_takeover_requires_full_observed_ttl(self):
        api = object.__new__(Kubernetes)
        api.observed, api.identity = {}, "new"
        held = {"metadata": {"resourceVersion": "1"}, "spec": {"holderIdentity": "old"}}
        api.request = AsyncMock(side_effect=lambda *args: copy.deepcopy(held))
        for stamp in (100, 180):
            with patch("auto_accept.kube.time.monotonic", return_value=stamp):
                self.assertIsNone(await api.acquire("shard-1"))
        with patch("auto_accept.kube.time.monotonic", return_value=191):
            lease = await api.acquire("shard-1")
            lease.check()
        with patch("auto_accept.kube.time.monotonic", return_value=245), self.assertRaises(LeaseLost):
            lease.check()

    async def test_idle_loops_and_readiness_share_one_sample_per_object(self):
        api = object.__new__(Kubernetes)
        api.cache, api.cache_locks = {}, {}
        api.state = AsyncMock(return_value={"generation": 1})
        with patch("auto_accept.kube.time") as clock:
            clock.monotonic.return_value = 100
            for _ in range(5):
                await asyncio.gather(api.cached_state(), api.cached_state(), api.cached_state("budget"))
        self.assertEqual(api.state.await_count, 2)
        with patch("auto_accept.kube.time") as clock:
            clock.monotonic.return_value = 116
            await api.cached_state()
        self.assertEqual(api.state.await_count, 3)
