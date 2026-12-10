"""Health means a live event loop and storage worker, independent of beacon/Telegram."""
import json
import os
import time
from pathlib import Path


def healthy(path, now=None, max_age=30):
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        now = time.monotonic() if now is None else now
        return all(0 <= now - data[name] < max_age for name in ("loop", "storage"))
    except (OSError, ValueError, KeyError, TypeError):
        return False


if __name__ == "__main__":
    raise SystemExit(0 if healthy(os.environ.get("HEALTH_PATH", "/tmp/ble-power-monitor-health.json")) else 1)
