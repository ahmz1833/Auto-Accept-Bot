import argparse
import asyncio
import logging
import os

from . import health
from .audit import emit, explain, failure
from .config import Config


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["run", "validate", "live", "ready"])
    parser.add_argument("--config", default=os.environ.get("POLICY_FILE", "/etc/auto-accept/policy.toml"))
    args = parser.parse_args()
    if args.command in ("ready", "live"):
        return int(not health.check(args.command))
    logging.disable(logging.CRITICAL)
    try:
        if args.command == "validate":
            Config.load(args.config)
            print("Policy valid")
        else:
            emit("worker_starting", "Worker process started. Opening the local configuration and Kubernetes client.")
            from .runtime import run
            asyncio.run(run())
    except (asyncio.CancelledError, KeyboardInterrupt):
        return 0
    except Exception as exc:
        emit("startup_failed", f"Startup failed. {explain(exc)} The process will exit.", level="error", **failure(exc))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
