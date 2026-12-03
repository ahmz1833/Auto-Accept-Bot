import unittest
from unittest.mock import AsyncMock

from auto_accept.sources import ConfigError, ListSource, Policy, message_ref


class SourceTests(unittest.IsolatedAsyncioTestCase):
    async def test_merges_mixed_sources(self):
        ref = {"chat_id": -1000000000050, "message_id": 7}
        source = ListSource.parse({"ids": [23], "messages": ["https://t.me/c/50/7", ref]})
        api = AsyncMock()
        api.list_message.return_value = {24}
        self.assertEqual(await source.read(api), {23, 24})
        api.list_message.assert_awaited_once_with((-1000000000050, 7))
        self.assertEqual(message_ref("https://t.me/ExampleGroup/3"), ("examplegroup", 3))

    async def test_merges_targets_by_peer_id(self):
        policy = Policy.parse({"folders": [2, "second"], "chats": [-30]})
        api = AsyncMock()
        api.chat.return_value = "a"
        api.folder.side_effect = [{-30: "a", -31: "b"}, {-32: "c"}]
        self.assertEqual(await policy.targets(api), {-30: "a", -31: "b", -32: "c"})

    def test_rejects_unsafe_typos(self):
        for spec in ({"chats": [-30], "blacklst": {}}, {"folders": [False]}, {"chats": [2]}):
            with self.assertRaises(ConfigError):
                Policy.parse(spec)
