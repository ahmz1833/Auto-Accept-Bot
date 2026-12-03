import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from telethon import errors, types

from auto_accept.telegram import SourceError, Telegram, parse_ids


class TelegramTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = AsyncMock()
        self.api = Telegram(self.client, 80)

    def test_parse_rejects_partial_list(self):
        self.assertEqual(parse_ids("# empty\n1\n23\n23"), {23})
        with self.assertRaises(SourceError):
            parse_ids("23\ninvalid")

    async def test_folder_excludes_users_and_honors_pins(self):
        channel = types.InputPeerChannel(22, 2)
        folder = types.DialogFilter(
            3, types.TextWithEntities("targets", []), [channel], [types.InputPeerUser(90, 5)], [],
        )
        self.client.return_value = SimpleNamespace(filters=[folder])
        peers = await self.api.folder("targets")
        self.assertEqual(list(peers.values()), [channel])
        with self.assertRaises(SourceError):
            await self.api.folder("missing")

    async def test_iterates_past_first_page(self):
        def page(*ids):
            return SimpleNamespace(users=[], importers=[
                SimpleNamespace(user_id=uid, date=100 + uid) for uid in ids
            ])
        self.client.side_effect = [page(*range(2, 102)), page(102), page()]
        self.assertEqual(
            [uid async for uid, _ in self.api.pending("group")], list(range(2, 103))
        )
        second = self.client.await_args_list[1].args[0]
        self.assertEqual((second.offset_date, second.offset_user), (201, 101))

    async def test_banned_and_left_users_are_ineligible(self):
        banned = types.ChannelParticipantBanned(
            types.PeerUser(8), 2, None, types.ChatBannedRights(None, view_messages=True)
        )
        self.client.get_permissions.return_value = SimpleNamespace(participant=banned)
        self.assertFalse(await self.api.member("group", 8))
        self.client.get_permissions.side_effect = errors.UserNotParticipantError(None)
        self.assertFalse(await self.api.member("group", 9))
        self.client.get_permissions.side_effect = errors.ChatAdminRequiredError(None)
        with self.assertRaises(errors.ChatAdminRequiredError):
            await self.api.member("group", 9)

    async def test_never_kicks_own_account(self):
        with self.assertRaises(SourceError):
            await self.api.kick(types.InputPeerChat(20), 80)
        self.client.assert_not_awaited()
