from datetime import datetime, timezone
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from telethon import errors, types

from auto_accept.rate import classify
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

    async def test_folder_hash_avoids_full_dialog_scan(self):
        peer = types.InputPeerChannel(20, 45)
        folder = types.DialogFilter(3, types.TextWithEntities("targets", []), [peer], [], [])
        self.client.return_value = SimpleNamespace(filters=[folder])
        await self.api.folder("targets")
        self.assertEqual(await self.api.chat(-1000000000020), peer)
        self.client.get_input_entity.assert_not_awaited()
        self.client.iter_dialogs.assert_not_called()

    async def test_dialog_lookup_stops_early_and_resumes_cursor(self):
        visited = []
        async def dialogs():
            for i in (10, 20, 30):
                visited.append(i)
                yield SimpleNamespace(id=-i, input_entity=types.InputPeerChat(i))
        self.client.get_input_entity.side_effect = ValueError("cold")
        self.client.return_value = SimpleNamespace(filters=[])
        self.client.iter_dialogs = Mock(side_effect=dialogs)
        self.assertEqual((await self.api.chat(-10)).chat_id, 10)
        self.assertEqual(visited, [10])
        self.assertEqual((await self.api.chat(-20)).chat_id, 20)
        self.assertEqual(visited, [10, 20])
        self.client.iter_dialogs.assert_called_once()

    async def test_numeric_folder_title_and_id_are_distinct(self):
        peer = types.InputPeerChat(42)
        folder = types.DialogFilter(3, types.TextWithEntities("12345", []), [], [peer], [])
        self.client.return_value = SimpleNamespace(filters=[folder])
        self.assertEqual(await self.api.folder("12345"), {-42: peer})
        self.assertEqual(await self.api.folder(3), {-42: peer})
        with self.assertRaises(SourceError):
            await self.api.folder(12345)

    def channel_info(self, total):
        return SimpleNamespace(full_chat=SimpleNamespace(can_view_participants=True, participants_count=total))

    def roster_page(self, total, ids):
        return types.channels.ChannelParticipants(total, [types.ChannelParticipant(i, None) for i in ids], [], [])

    async def test_complete_channel_roster_pages_with_paced_reads(self):
        peer = types.InputPeerChannel(17, 8)
        self.client.side_effect = [self.channel_info(201), self.roster_page(201, range(1, 201)),
                                   self.roster_page(201, [201])]
        self.assertEqual(await self.api.roster(peer), frozenset(range(1, 202)))
        requests = [call.args[0] for call in self.client.await_args_list]
        self.assertEqual([request.offset for request in requests[1:]], [0, 200])
        self.assertTrue(all(not classify(request) for request in requests))

    async def test_refuses_hidden_and_incomplete_rosters(self):
        peer = types.InputPeerChannel(17, 8)
        for pages in [
            [SimpleNamespace(full_chat=SimpleNamespace(can_view_participants=False))],
            [self.channel_info(None)],
            [self.channel_info(3), self.roster_page(2, [1, 2])],
            [self.channel_info(3), self.roster_page(3, [1, 2]), self.roster_page(3, [])],
            [self.channel_info(3), self.roster_page(3, [1, 2]), self.roster_page(3, [2, 3])],
        ]:
            with self.subTest(pages=len(pages)), self.assertRaises(SourceError):
                self.client.side_effect = pages
                await self.api.roster(peer)

    async def test_basic_group_complete_and_forbidden(self):
        peer = types.InputPeerChat(15)
        roster = types.ChatParticipants(15, [types.ChatParticipantCreator(42)], 1)
        self.client.return_value = SimpleNamespace(full_chat=SimpleNamespace(participants=roster))
        self.assertEqual(await self.api.roster(peer), {42})
        self.client.return_value.full_chat.participants = types.ChatParticipantsForbidden(15)
        with self.assertRaises(SourceError):
            await self.api.roster(peer)

    async def test_pending_can_include_telegram_request_date(self):
        date = datetime.now(timezone.utc)
        self.client.side_effect = [
            SimpleNamespace(users=[], importers=[SimpleNamespace(user_id=9, date=date)]),
            SimpleNamespace(users=[], importers=[]),
        ]
        self.assertEqual([item async for item in self.api.pending("chat", with_dates=True)], [(9, 9, date)])
