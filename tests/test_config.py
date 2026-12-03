import unittest

from auto_accept.config import Config, ConfigError


class ConfigTests(unittest.TestCase):
    def test_defaults_to_dry_run(self):
        cfg = Config.decode(b'[policy]\nfolders=["requests"]')
        self.assertTrue(cfg.dry_run)
        self.assertEqual(cfg.scan_seconds, 300)

    def test_requires_destination_for_live_receipts(self):
        raw = b'[worker]\ndry_run=false\n[policy]\nchats=[-2]\n[policy.blacklist]\nids=[42]'
        with self.assertRaises(ConfigError):
            Config.decode(raw)
        self.assertEqual(Config.decode(raw.replace(b"dry_run", b"receipt_chat=-12\ndry_run")).receipt_chat, -12)

    def test_invalid_timing_and_unknown_table(self):
        with self.assertRaises(ConfigError):
            Config.decode(b'[worker]\nscan_seconds=false\n[policy]\nchats=[-12]')
        with self.assertRaises(ConfigError):
            Config.decode(b'[policy]\nfolders=[2]\n[bad]')
