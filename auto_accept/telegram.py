"""Telethon operations. Policy, scheduling and persistence live outside this module."""

from datetime import timedelta

from telethon import errors, functions, types, utils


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

    async def folder(self, selector):
        result = await self.client(functions.messages.GetDialogFiltersRequest())
        matches = []
        for folder in result.filters:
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
        peer = await self.client.get_input_entity(chat_id)
        if not isinstance(peer, (types.InputPeerChannel, types.InputPeerChat)):
            raise SourceError("configured peer is not a group or channel")
        return peer

    async def list_message(self, source):
        chat, message_id = source
        msg = await self.client.get_messages(chat, ids=message_id)
        if msg is None or getattr(msg, "message", None) is None:
            raise SourceError("list message unavailable")
        return parse_ids(msg.message)

    async def pending(self, peer):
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
                yield request.user_id, users.get(request.user_id) or request.user_id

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
            pass  # An administrator or an earlier attempt already handled the request.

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
