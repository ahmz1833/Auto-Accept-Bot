import unittest
from unittest.mock import AsyncMock, Mock, call, patch

from auto_accept.config import Config
from auto_accept.rate import PolicyChanged, write_guard
from auto_accept.telegram import SourceError
from auto_accept.worker import Worker, digest, fresh
from test_safety import MemoryStore


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.raw = (b'[worker]\ndry_run=false\nreceipt_chat=-85\n'
                    b'[policy]\nchats=[-16,-17]\nreferences=[-18]\n'
                    b'[policy.whitelist]\nids=[21,22]\n'
                    b'[policy.blacklist]\nmessages=["https://t.me/c/7/3"]')
        self.api = AsyncMock()
        self.api.roster.return_value = frozenset()
        self.api.chat.side_effect = lambda i: i
        self.queue = {21}
        self.api.list_message.side_effect = lambda m: set(self.queue)
        self.kube = MemoryStore()
        self.kube.request = AsyncMock(side_effect=lambda *_: {"data": {"policy.toml": self.raw.decode()}})
        self.lease = Mock()
        self.worker = Worker(self.kube, self.api, self.settings, self.lease, 0, 16)

    def settings(self):
        return Config.decode(self.raw), digest(self.raw)

    async def test_all_targets_ack_rearm_and_future_requests(self):
        async def pending(peer):
            for uid in (21, 22, 23):
                yield uid, uid
        self.api.pending = pending
        self.api.member.side_effect = lambda peer, uid: (peer, uid) == (-16, 21)
        self.api.kick.side_effect = lambda *args: None
        async def guarded_kick(*_):
            await write_guard.get()()
        self.api.kick.side_effect = guarded_kick
        await self.worker.control(self.lease)
        await self.worker.scan(self.lease, 0)
        await self.worker.control(self.lease)
        self.api.client.assert_not_awaited()
        self.api.kick.assert_awaited_once_with(-16, 21)
        self.api.approve.assert_awaited_once_with(-16, 22)
        await self.worker.scan(self.lease, 1)
        await self.worker.control(self.lease)
        self.api.client.assert_not_awaited()  # Timed removal is still active.
        state = self.kube.data["state"]
        job = state["jobs"]["21"]
        first_id = job["id"]
        job["rejoin_after"] = 0
        await self.worker.control(self.lease)
        await self.worker.control(self.lease)
        self.api.client.assert_awaited_once()
        self.assertEqual(self.api.client.await_args.args[0].random_id, first_id)
        self.kube.data["state"]["progress"] = {}
        self.kube.data["state"]["schedule"] = {}
        await self.worker.scan(self.lease, 0)
        self.assertIn(((-16, 21),), self.api.approve.await_args_list)
        self.api.kick.assert_awaited_once()
        self.queue.clear()
        self.kube.data["state"]["checked"] = 0
        await self.worker.control(self.lease)
        self.queue.add(21)
        self.kube.data["state"]["checked"] = 0
        await self.worker.control(self.lease)
        self.assertNotEqual(self.kube.data["state"]["jobs"]["21"]["id"], first_id)

    async def test_failed_source_pauses_shared_policy(self):
        await self.worker.control(self.lease)
        self.kube.data["state"]["checked"] = 0
        previous = self.kube.data["state"]["version"]
        self.api.list_message.side_effect = ValueError("missing")
        with self.assertRaises(ValueError):
            await self.worker.control(self.lease)
        self.assertFalse(fresh(await self.kube.state(), digest(self.raw), 300))
        with self.assertRaises(PolicyChanged):
            await self.worker.guard(previous, self.lease)
        self.api.list_message.side_effect = lambda m: set(self.queue)
        await self.worker.control(self.lease)
        self.assertNotEqual(previous, self.kube.data["state"]["version"])

    async def test_live_edit_guards_inflight_moderation(self):
        await self.worker.control(self.lease)
        version = self.kube.data["state"]["version"]
        self.kube.request.side_effect = lambda *_: {"data": {"policy.toml": "invalid edit"}}
        with self.assertRaises(PolicyChanged):
            await self.worker.guard(version, self.lease)

    async def test_dry_run_has_no_moderation_or_receipt_writes(self):
        self.raw = self.raw.replace(b"dry_run=false", b"dry_run=true")
        async def pending(peer):
            yield 22, 22
        self.api.pending = pending
        self.api.member.return_value = True
        await self.worker.control(self.lease)
        await self.worker.scan(self.lease, 0)
        self.api.kick.assert_not_awaited()
        self.api.approve.assert_not_awaited()
        self.api.client.assert_not_awaited()
        self.assertEqual(self.kube.data["state"]["jobs"], {})

    async def test_unavailable_reference_still_allows_other_rules(self):
        self.raw = self.raw.replace(b"references=[-18]", b"references=[-18,-19]")
        self.queue.clear()
        self.api.roster.side_effect = [SourceError("member list hidden"), frozenset([40])]
        async def pending(peer):
            for uid in [40, 41, 22]:
                yield uid, uid
        self.api.pending = pending
        await self.worker.control(self.lease)
        with patch("auto_accept.worker.emit") as log:
            await self.worker.scan(self.lease, 0)
        self.assertEqual(self.api.approve.await_args_list, [call(-16, 40), call(-16, 22)])
        self.assertEqual(self.api.roster.await_count, 2)
        self.api.member.assert_not_awaited()
        pending_log = next(c for c in log.call_args_list if c.args[0] == "request_pending")
        self.assertEqual(pending_log.kwargs["reason"], "reference_roster_unavailable")
        self.assertEqual(pending_log.kwargs["unavailable_reference_chats"], [-18])
