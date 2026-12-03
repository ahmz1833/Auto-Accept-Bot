import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import AsyncMock, Mock

from telethon import errors

from auto_accept.audit import context, emit, failure
from auto_accept.config import Config
from auto_accept.membership import MembershipCache
from auto_accept.rate import Gate
from test_safety import MemoryStore


class AuditTests(unittest.IsolatedAsyncioTestCase):
    async def test_absent_reference_is_a_membership_result(self):
        cfg = Config.decode(b"[policy]\nchats=[-30]")
        gate = Gate(MemoryStore(), lambda: cfg, Mock())
        api = AsyncMock()
        api.roster.return_value = frozenset()
        stream = io.StringIO()
        cache = MembershipCache()
        with redirect_stdout(stream), context(chat_id=-30):
            with self.assertRaises(errors.UserNotParticipantError):
                await gate.call(False, AsyncMock(side_effect=errors.UserNotParticipantError(None)),
                                "GetParticipantRequest")
            await cache.lookup(api, "v1", cfg, -31, 42)
            await cache.lookup(api, "v1", cfg, -31, 42)
        records = [json.loads(line) for line in stream.getvalue().splitlines()]
        self.assertEqual([r["event"] for r in records], ["reference_roster_refreshing", "reference_roster_loaded", "reference_membership", "reference_membership"])
        records = records[2:]
        self.assertEqual([r["source"] for r in records], ["telegram", "cache"])
        self.assertIn("User 42 is absent from reference group -31", records[0]["message"])
        self.assertEqual(records[0]["chat_id"], -30)

    def test_error_chain_has_diagnostics_without_sensitive_message_or_locals(self):
        stream = io.StringIO()
        try:
            try:
                raise ValueError("private-synthetic-session-value")
            except ValueError as exc:
                raise TimeoutError("Authorization: private-synthetic-token") from exc
        except TimeoutError as exc:
            with redirect_stdout(stream):
                emit("rpc_failed", "Telegram timed out while checking membership.",
                     level="error", method="GetParticipantRequest", **failure(exc))
        record = json.loads(stream.getvalue())
        self.assertEqual([e["type"] for e in record["exception_chain"]], ["TimeoutError", "ValueError"])
        self.assertTrue(all(e["frames"] for e in record["exception_chain"]))
        self.assertNotIn("private-synthetic", stream.getvalue())
