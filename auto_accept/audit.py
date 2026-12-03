"""Structured stdout logs with explicit fields and no third-party message text."""

import json
from datetime import datetime, timezone


def emit(event, **fields):
    print(json.dumps({"time": datetime.now(timezone.utc).isoformat(),
                      "event": event, **fields}, separators=(",", ":")), flush=True)
