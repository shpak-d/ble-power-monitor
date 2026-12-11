"""Composition root. Import PowerMonitor directly for integration into another bot."""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from ble_monitor import BLEMonitor, Diagnostics, simulate, wait_or_stop
from config import Config
from database import Database
from power_monitor import PowerMonitor
from hybrid_monitor import HybridSettings, HybridPowerMonitor, wifi_loop
from telegram_bot import DryRunAPI, Outbox, TelegramAPI, TelegramBot, transition_messages

log = logging.getLogger(__name__)


class Service:
    def __init__(self, config):
        self.config = config
        self.hybrid = None if config.test_mode else HybridSettings.from_env()
        self.monitor = (HybridPowerMonitor(self.hybrid, on_count=config.on_count, on_window=config.on_window)
                        if self.hybrid else PowerMonitor(off_timeout=config.off_timeout, on_count=config.on_count,
                            on_window=config.on_window, startup_grace=config.startup_grace))
        self.db = Database(config.database_path)
        self.diagnostics = Diagnostics()
        self.started = time.monotonic()
        self.last_write = self.started
        self.events = asyncio.Queue()  # State changes only; never packet traffic.
        self.scanner = BLEMonitor(config, self.on_packet, self.on_health, self.diagnostics)
        self.last_health = None
        self.had_scanner_error = False

    def on_packet(self, mono, utc, sequence):
        event = self.monitor.packet(mono, utc, sequence)
        if event:
            self.events.put_nowait(("transition", event))

    def on_health(self, healthy):
        if healthy == self.last_health:
            return
        self.last_health = healthy
        now = datetime.now(timezone.utc)
        event = self.monitor.scanner_health(healthy, time.monotonic(), now)
        if event:
            self.events.put_nowait(("transition", event))
        if not healthy:
            self.had_scanner_error = True
            self.message("⚠️ Bluetooth недоступний. Wi-Fi моніторинг продовжується." if self.hybrid else "⚠️ Помилка моніторингу\n\nBluetooth недоступний.\nСтан електропостачання невідомий.")
        elif self.had_scanner_error:
            self.message("✅ BLE-сканування відновлено." if self.hybrid else "✅ Роботу моніторингу відновлено.\nСканування працює; стан електропостачання визначається повторно.")
            self.had_scanner_error = False

    def message(self, text):
        self.events.put_nowait(("message", (uuid4().hex, text, datetime.now(timezone.utc))))

    async def persist(self):
        while True:
            kind, value = await self.events.get()
            try:
                if kind == "transition":
                    await self.db.record(value, transition_messages(value, self.config.zone, hybrid=bool(self.hybrid)), self.config.recipients)
                    log.info("Power state %s -> %s (%s)", value.previous, value.state, value.reason)
                elif kind == "message":
                    key, text, now = value
                    await self.db.enqueue(key, text, self.config.recipients, now)
                elif kind == "heartbeat":
                    await self.db.heartbeat(value)
                self.last_write = time.monotonic()
            finally:
                self.events.task_done()

    async def tick(self, stop):
        last_heartbeat = 0.0
        while not stop.is_set():
            if not self.config.test_mode:
                scanner_healthy = await self.scanner.check_health()
            else:
                scanner_healthy = True
            mono, utc = time.monotonic(), datetime.now(timezone.utc)
            event = self.monitor.tick(mono, utc) if (self.hybrid or scanner_healthy) else None
            if event:
                self.events.put_nowait(("transition", event))
            if mono - last_heartbeat >= 5:
                self.events.put_nowait(("heartbeat", utc))
                last_heartbeat = mono
            payload = json.dumps({"loop": mono, "storage": self.last_write})
            def write_health():
                path = Path(self.config.health_path)
                path.parent.mkdir(parents=True, exist_ok=True)
                temporary = path.with_suffix(".tmp")
                temporary.write_text(payload, encoding="utf-8")
                temporary.replace(path)
            await asyncio.to_thread(write_health)
            await wait_or_stop(stop, self.config.check_interval)

    async def run(self, stop):
        await self.db.open(datetime.now(timezone.utc))
        api = DryRunAPI() if self.config.test_mode else TelegramAPI(self.config.bot_token)
        self.message(("ℹ️ Wi-Fi + BLE монітор запущено.\n" if self.hybrid else "ℹ️ BLE-монітор запущено.\n") + "Поточний стан: невідомий, триває початкове спостереження.\n"
                     "Період недоступності сервісу обліковується як UNKNOWN.")
        try:
            async with asyncio.TaskGroup() as group:
                writer = group.create_task(self.persist(), name="storage")
                workers = [group.create_task(self.tick(stop), name="clock"),
                           group.create_task(Outbox(self.db, api, self.config.telegram_retry_max).run(stop), name="outbox")]
                if self.config.test_mode:
                    workers.append(group.create_task(simulate(self.config, self.on_packet, self.on_health,
                                                              self.diagnostics, stop), name="simulation"))
                else:
                    workers.append(group.create_task(self.scanner.run(stop), name="ble"))
                    if self.hybrid:
                        workers.append(group.create_task(wifi_loop(self.monitor,
                            lambda event: self.events.put_nowait(("transition", event)), stop), name="wifi"))
                    bot = TelegramBot(self.config, self.db, self.monitor, self.diagnostics, self.started, api)
                    workers.append(group.create_task(bot.poll(stop), name="telegram"))
                await stop.wait()
                for task in workers:
                    task.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
                now_mono, now_utc = time.monotonic(), datetime.now(timezone.utc)
                event = (self.monitor.shutdown(now_mono, now_utc) if self.hybrid
                         else self.monitor.scanner_health(False, now_mono, now_utc))
                if event:
                    self.events.put_nowait(("transition", event))
                self.events.put_nowait(("heartbeat", datetime.now(timezone.utc)))
                await self.events.join()
                writer.cancel()
        finally:
            await api.close()
            await self.db.close()
            with contextlib.suppress(FileNotFoundError):
                Path(self.config.health_path).unlink()


class InstanceLock:
    """Prevent two service processes sharing a SQLite timeline/outbox."""
    def __init__(self, path):
        self.path = Path(path + ".lock")
        self.file = None

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.file = self.path.open("a+b")
        self.file.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                if self.path.stat().st_size == 0:
                    self.file.write(b"0")
                    self.file.flush()
                    self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.file.close()
            raise
        return self

    def __exit__(self, *args):
        self.file.close()


async def run(config, run_seconds=None):
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))
    timer = loop.call_later(run_seconds, stop.set) if run_seconds else None
    try:
        with InstanceLock(config.database_path):
            await Service(config).run(stop)
    finally:
        if timer:
            timer.cancel()


def main():
    parser = argparse.ArgumentParser(description="BLE-монітор електропостачання")
    parser.add_argument("--check-config", action="store_true")
    parser.add_argument("--run-seconds", type=float, help="Обмежити тривалість тестового запуску")
    args = parser.parse_args()
    try:
        config = Config.from_env()
        HybridSettings.from_env()
        if args.run_seconds is not None and (not config.test_mode or args.run_seconds <= 0):
            raise ValueError("--run-seconds потребує TEST_MODE=true та додатної тривалості")
        logging.basicConfig(level=config.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
        # HTTP request loggers expose token-bearing Bot API URLs, including in DEBUG.
        for name in ("httpx", "httpcore", "bleak", "dbus_fast"):
            logging.getLogger(name).setLevel(logging.CRITICAL)
        if args.check_config:
            print("Конфігурація коректна; TEST_MODE=" + str(config.test_mode).lower())
            return 0
        asyncio.run(run(config, args.run_seconds))
    except (ValueError, OSError) as error:
        if isinstance(error, ValueError):
            print(f"Помилка конфігурації: {error}")
        else:
            print(f"Не вдалося відкрити файли або блокування ({type(error).__name__})")
        return 1
    except Exception as error:
        log.critical("Service stopped (%s)", type(error).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
