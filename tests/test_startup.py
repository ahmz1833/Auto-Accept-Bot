import json
import os
import subprocess
import sys
import tempfile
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
