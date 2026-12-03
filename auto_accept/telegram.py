"""Telethon operations. Policy, scheduling and persistence live outside this module."""

import asyncio
from datetime import timedelta
import time

from telethon import errors, functions, types, utils

from .audit import emit


class SourceError(ValueError):
    """A configured Telegram source was missing, ambiguous or malformed."""


def parse_ids(text):
    """A blank line, a comment or the legacy queue sentinel 1 carries no ID."""
    result = set()
    for line in text.splitlines():
        value = line.strip()
        if not value or value.startswith("#") or value == "1":
            continue
        if not value.isascii() or not value.isdecimal() or len(value) > 19:
            raise SourceError("invalid user ID in list")
        number = int(value)
        if not 1 < number < 2**63:
            raise SourceError("user ID outside supported range")
        result.add(number)
    return result


class Telegram:
    def __init__(self, client, self_id):
        self.client = client
        self.self_id = self_id
        self.chats = {}
        self.lookup_lock = asyncio.Lock()
        self.dialogs = None
        self.exhausted_until = 0
        self.seen_folders = False

    async def filters(self):
        result = await self.client(functions.messages.GetDialogFiltersRequest())
        for folder in result.filters:
            for field in ("include_peers", "pinned_peers", "exclude_peers"):
                for peer in getattr(folder, field, ()):
                    if isinstance(peer, (types.InputPeerChannel, types.InputPeerChat)):
                        self.chats[utils.get_peer_id(peer)] = peer
        self.seen_folders = True
        return result.filters

    async def folder(self, selector):
        matches = []
        for folder in await self.filters():
            if isinstance(folder, (types.DialogFilter, types.DialogFilterChatlist)):
                title = getattr(folder.title, "text", folder.title)
                if selector == (folder.id if type(selector) is int else title):
                    matches.append(folder)
        if len(matches) != 1:
            raise SourceError("target folder missing or ambiguous")
        folder = matches[0]
        excluded = {utils.get_peer_id(p) for p in getattr(folder, "exclude_peers", [])}
        return {
            utils.get_peer_id(p): p
            for p in [*folder.include_peers, *folder.pinned_peers]
            if isinstance(p, (types.InputPeerChannel, types.InputPeerChat))
            and utils.get_peer_id(p) not in excluded
        }

    async def chat(self, chat_id):
        async with self.lookup_lock:
            if chat_id not in self.chats:
                try:
                    peer = await self.client.get_input_entity(chat_id)
                except ValueError:
                    if not self.seen_folders:
                        await self.filters()
                    if chat_id not in self.chats:
                        await self.find_dialog(chat_id)
                else:
                    if not isinstance(peer, (types.InputPeerChannel, types.InputPeerChat)):
                        raise SourceError("configured peer is not a group or channel")
                    self.chats[chat_id] = peer
            return self.chats[chat_id]

    async def find_dialog(self, chat_id):
        # Keep the page cursor through transient failures. Only page as far as
        # this particular lookup needs, after cheaper folder and session lookups.
        if time.monotonic() < self.exhausted_until:
            raise SourceError("configured chat unavailable")
        if self.dialogs is None:
            self.dialogs = aiter(self.client.iter_dialogs())
            emit("dialog_lookup_started", f"Looking through visible Telegram chats for configured chat {chat_id}.", chat_id=chat_id)
        while chat_id not in self.chats:
            try:
                dialog = await anext(self.dialogs)
            except StopAsyncIteration:
                self.dialogs = None
                self.exhausted_until = time.monotonic() + 300
                raise SourceError("configured chat unavailable") from None
            if isinstance(dialog.input_entity, (types.InputPeerChannel, types.InputPeerChat)):
                self.chats[dialog.id] = dialog.input_entity

    async def list_message(self, source):
        chat, message_id = source
        if type(chat) is int:
            chat = await self.chat(chat)
        msg = await self.client.get_messages(chat, ids=message_id)
        if msg is None or getattr(msg, "message", None) is None:
            raise SourceError("list message unavailable")
        return parse_ids(msg.message)

    async def pending(self, peer, *, with_dates=False):
        offset_date, offset_user = None, types.InputUserEmpty()
        previous_cursor = None
        while True:
            page = await self.client(functions.messages.GetChatInviteImportersRequest(
                peer=peer, requested=True, offset_date=offset_date,
                offset_user=offset_user, limit=100,
            ))
            if not page.importers:
                return
            users = {user.id: user for user in page.users}
            last = page.importers[-1]
            cursor = (last.date, last.user_id)
            if cursor == previous_cursor:
                raise SourceError("pagination cursor stalled")
            previous_cursor = cursor
            offset_date = last.date
            offset_user = users.get(last.user_id) or last.user_id
            for request in page.importers:
                item = (request.user_id, users.get(request.user_id) or request.user_id)
                yield (*item, request.date) if with_dates else item


    async def roster(self, peer):
        """Return IDs only after Telegram has supplied a complete member list."""
        if isinstance(peer, types.InputPeerChat):
            result = await self.client(functions.messages.GetFullChatRequest(peer.chat_id))
            roster = result.full_chat.participants
            if not isinstance(roster, types.ChatParticipants):
                raise SourceError("Telegram hid the basic group's member list")
            ids = frozenset(p.user_id for p in roster.participants)
            if len(ids) != len(roster.participants):
                raise SourceError("Telegram returned duplicate members in the basic group")
            return ids

        result = await self.client(functions.channels.GetFullChannelRequest(peer))
        info = result.full_chat
        if not info.can_view_participants:
            raise SourceError("Telegram does not allow this account to see the member list")
        total = info.participants_count
        if total is None or total < 0:
            raise SourceError("Telegram omitted the total needed to verify the member list")

        members = set()
        while True:
            offset = len(members)
            page = await self.client(functions.channels.GetParticipantsRequest(
                peer, types.ChannelParticipantsRecent(), offset=offset, limit=200, hash=0))
            if not isinstance(page, types.channels.ChannelParticipants):
                raise SourceError("Telegram omitted the requested participant page")
            if page.count != total:
                raise SourceError(f"Telegram reported {total} members but the participant list reports {page.count}")
            for participant in page.participants:
                if isinstance(participant, types.ChannelParticipantBanned):
                    if participant.left or participant.banned_rights.view_messages or not isinstance(participant.peer, types.PeerUser):
                        raise SourceError("Telegram included a non-member in the current member list")
                    uid = participant.peer.user_id
                elif isinstance(participant, (types.ChannelParticipant, types.ChannelParticipantSelf,
                                              types.ChannelParticipantAdmin, types.ChannelParticipantCreator)):
                    uid = participant.user_id
                else:
                    raise SourceError("Telegram returned an unexpected participant type")
                members.add(uid)
            if len(members) - offset != len(page.participants) or len(members) > total:
                raise SourceError(f"Telegram returned overlapping or inconsistent pages after {offset} of {total} members")
            if len(members) == total:
                return frozenset(members)
            if not page.participants:
                raise SourceError(f"Telegram ended the list after {offset} of {total} members")

    async def member(self, peer, user):
        try:
            if isinstance(peer, types.InputPeerChannel):
                result = await self.client(functions.channels.GetParticipantRequest(peer, user))
                participant = result.participant
            else:
                permissions = await self.client.get_permissions(peer, user)
                participant = permissions.participant
        except errors.UserNotParticipantError:
            return False
        if isinstance(participant, types.ChannelParticipantBanned):
            return not (participant.left or participant.banned_rights.view_messages)
        return not isinstance(participant, types.ChannelParticipantLeft)

    async def approve(self, peer, user):
        try:
            await self.client(functions.messages.HideChatJoinRequestRequest(
                peer=peer, user_id=user, approved=True,
            ))
        except errors.HideRequesterMissingError:
            return False  # The request was already handled.
        return True

    async def kick(self, peer, user_id):
        if user_id == self.self_id:
            raise SourceError("refusing to remove worker account")
        if isinstance(peer, types.InputPeerChat):
            await self.client(functions.messages.DeleteChatUserRequest(peer.chat_id, user_id))
            return
        # Telegram clears this short removal automatically.
        await self.client(functions.channels.EditBannedRequest(
            peer, user_id, types.ChatBannedRights(until_date=timedelta(seconds=120),
                                                  view_messages=True),
        ))
