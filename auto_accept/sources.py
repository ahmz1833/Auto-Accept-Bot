"""Validate operator-supplied policy settings without logging their contents."""

import re
from dataclasses import dataclass


class ConfigError(ValueError):
    pass


def table(value, keys):
    if not isinstance(value, dict) or set(value) - set(keys):
        raise ConfigError("unexpected configuration field or type")
    return value


def sequence(value):
    if not isinstance(value, list):
        raise ConfigError("expected an array")
    return value


def integer(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ConfigError("integer outside supported range")
    return value


def chat_id(value):
    return integer(value, -(2**63) + 1, -1)


def message_ref(value):
    if isinstance(value, str):
        match = re.fullmatch(r"https://t\.me/(?:c/([1-9][0-9]{0,11})|([a-zA-Z][a-zA-Z0-9_]{3,31}))/([1-9][0-9]{0,9})", value)
        if not match:
            raise ConfigError("invalid Telegram message link")
        private, public, message = match.groups()
        peer = -(10**12 + int(private)) if private else public.lower()
        return peer, integer(int(message), 1, 2**31 - 1)
    ref = table(value, {"chat_id", "message_id"})
    return chat_id(ref.get("chat_id")), integer(ref.get("message_id"), 1, 2**31 - 1)


@dataclass(frozen=True)
class ListSource:
    ids: frozenset
    messages: tuple

    @classmethod
    def parse(cls, value):
        spec = table(value, {"ids", "messages"})
        ids = frozenset(integer(i, 2, 2**63 - 1) for i in sequence(spec.get("ids", [])))
        messages = tuple(dict.fromkeys(
            message_ref(m) for m in sequence(spec.get("messages", []))
        ))
        return cls(ids, messages)

    async def read(self, telegram):
        ids = set(self.ids)
        for message in self.messages:
            ids.update(await telegram.list_message(message))
        return ids


@dataclass(frozen=True)
class Policy:
    folders: tuple
    chats: tuple
    references: tuple
    whitelist: ListSource
    blacklist: ListSource

    @classmethod
    def parse(cls, value):
        spec = table(value, {"folders", "chats", "references", "whitelist", "blacklist"})
        folders = sequence(spec.get("folders", []))
        for folder in folders:
            if type(folder) is int:
                integer(folder, 1, 2**31 - 1)
            elif not isinstance(folder, str) or not folder.strip():
                raise ConfigError("invalid folder selector")
        chats = tuple(chat_id(i) for i in sequence(spec.get("chats", [])))
        if not folders and not chats:
            raise ConfigError("configure at least one target folder or chat")
        refs = tuple(dict.fromkeys(chat_id(i) for i in sequence(spec.get("references", []))))
        return cls(tuple(dict.fromkeys(folders)), chats, refs,
                   ListSource.parse(spec.get("whitelist", {})),
                   ListSource.parse(spec.get("blacklist", {})))

    async def targets(self, telegram):
        peers = {chat: await telegram.chat(chat) for chat in self.chats}
        for folder in self.folders:
            peers.update(await telegram.folder(folder))
        return peers
