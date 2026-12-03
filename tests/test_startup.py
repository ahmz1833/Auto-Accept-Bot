import json
import os
import subprocess
import sys
import tempfile
import time
from unittest.mock import AsyncMock

from auto_accept.config import Config
from auto_accept.runtime import standby_ready
import unittest


class StartupTests(unittest.TestCase):
    def test_starting_event_precedes_runtime_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            env = dict(os.environ, RUNTIME_DIR=directory)
            env.pop("KUBERNETES_SERVICE_HOST", None)
            proc = subprocess.run(
                [sys.executable, "-m", "auto_accept", "run"], env=env,
                capture_output=True, text=True, timeout=10,
            )
        self.assertEqual(proc.returncode, 1)
        self.assertEqual([json.loads(line)["event"] for line in proc.stdout.splitlines()],
                         ["worker_starting", "startup_failed"])

class StandbyTests(unittest.IsolatedAsyncioTestCase):
    async def test_standby_requires_current_policy_and_available_account(self):
        cfg = Config.decode(b"[policy]\nchats=[-2]")
        st = {"config": "v", "checked": time.time(), "blocked": False}
        kube = AsyncMock()
        for state, budget, expected in (
            (st, {}, True), (dict(st, config="old"), {}, False),
            (dict(st, blocked=True), {}, False), (st, {"hold": "restricted"}, False),
            (st, {"until": time.time() + 300}, False),
        ):
            kube.cached_state.side_effect = [state, budget]
            self.assertEqual(await standby_ready(kube, cfg, "v"), expected)
