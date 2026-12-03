"""Exec probes share only a tiny status file with the event loop."""

import os
from pathlib import Path
import time


def directory():
    return Path(os.environ.get("RUNTIME_DIR", "/run/worker"))


def publish(ready):
    path = directory() / "health"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(f"{time.monotonic()} {int(ready)}\n", encoding="ascii")
    tmp.replace(path)


def check(probe):
    try:
        stamp, ready = (directory() / "health").read_text(encoding="ascii").split()
        age = time.monotonic() - float(stamp)
        return 0 <= age < 25 and (probe == "live" or ready == "1")
    except (OSError, ValueError):
        return False


if __name__ == "__main__":
    import sys
    raise SystemExit(0 if len(sys.argv) == 2 and check(sys.argv[1]) else 1)
