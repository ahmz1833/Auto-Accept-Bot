import os
from pathlib import Path
import tempfile
import unittest

from telethon.crypto import AuthKey
from telethon.sessions import SQLiteSession, StringSession

from auto_accept.bootstrap import import_session


class ImportTests(unittest.TestCase):
    def test_offline_import_preserves_dc_and_key(self):
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "test.session"
            sqlite = SQLiteSession(str(source))
            sqlite.set_dc(2, "192.0.2.1", 443)
            sqlite.auth_key = AuthKey(os.urandom(256))
            expected = sqlite.auth_key.key
            sqlite.save()
            sqlite.close()
            result = StringSession(import_session(source))
            self.assertEqual((result.dc_id, result.server_address, result.port), (2, "192.0.2.1", 443))
            self.assertEqual(result.auth_key.key, expected)

    def test_missing_database_cannot_create_new_session(self):
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "missing.session"
            with self.assertRaises(FileNotFoundError):
                import_session(source)
            self.assertFalse(source.exists())
