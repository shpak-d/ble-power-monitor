"""Validated environment configuration. Tokens are never included in repr/errors."""
from __future__ import annotations

import math
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from uuid import UUID
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dotenv import load_dotenv


@dataclass(frozen=True)
class Config:
    bot_token: str = field(default="", repr=False)
    admin_chat_id: int = 0
    user_chat_id: int = 0
    tz: str = "Europe/Kyiv"
    adapter_mac: str = "00:1A:7D:DA:71:13"
    beacon_mac: str = "3C:0F:02:A5:4C:8A"
    beacon_uuid: str = "b62a7521-48d3-4e91-a683-10c82056e902"
    beacon_major: int = 1
    beacon_minor: int = 1
    off_timeout: float = 45
    on_count: int = 3
    on_window: float = 15
    startup_grace: float = 60
    check_interval: float = 1
    database_path: str = "/data/power-monitor.sqlite3"
    log_level: str = "INFO"
    test_mode: bool = False
    simulation_file: str = "/data/simulation.json"
    health_path: str = "/tmp/ble-power-monitor-health.json"
    scan_retry_max: float = 60
    telegram_retry_max: float = 300

    @property
    def recipients(self):
        return tuple(dict.fromkeys(x for x in (self.admin_chat_id, self.user_chat_id) if x))

    @property
    def zone(self):
        return ZoneInfo(self.tz)

    @classmethod
    def from_env(cls, env=None):
        if env is None:
            load_dotenv()
            env = os.environ
        defaults = cls()
        def value(key, default):
            return env.get(key, str(default)).strip()
        def number(key, default, kind=float):
            try:
                result = kind(value(key, default))
                if not math.isfinite(result):
                    raise ValueError
                return result
            except (ValueError, OverflowError):
                raise ValueError(f"Некоректне число: {key}") from None
        raw_test = value("TEST_MODE", "false").lower()
        if raw_test not in ("true", "false"):
            raise ValueError("TEST_MODE має бути true або false")
        test = raw_test == "true"
        path = Path(value("DATABASE_PATH", defaults.database_path))
        if test:
            path = path.with_name(path.stem + ".test" + path.suffix)
        result = cls(
            bot_token=value("BOT_TOKEN", ""),
            admin_chat_id=number("ADMIN_CHAT_ID", 0, int),
            user_chat_id=number("USER_CHAT_ID", 0, int),
            tz=value("TZ", defaults.tz),
            adapter_mac=value("BLE_ADAPTER_MAC", defaults.adapter_mac).upper(),
            beacon_mac=value("BEACON_MAC", defaults.beacon_mac).upper(),
            beacon_uuid=value("BEACON_UUID", defaults.beacon_uuid).lower(),
            beacon_major=number("BEACON_MAJOR", 1, int),
            beacon_minor=number("BEACON_MINOR", 1, int),
            off_timeout=number("POWER_OFF_TIMEOUT_SECONDS", 45),
            on_count=number("POWER_ON_PACKET_COUNT", 3, int),
            on_window=number("POWER_ON_WINDOW_SECONDS", 15),
            startup_grace=number("STARTUP_GRACE_SECONDS", 60),
            check_interval=number("CHECK_INTERVAL_SECONDS", 1),
            database_path=str(path), log_level=value("LOG_LEVEL", "INFO").upper(),
            test_mode=test, simulation_file=value("SIMULATION_FILE", defaults.simulation_file),
            health_path=value("HEALTH_PATH", defaults.health_path),
            scan_retry_max=number("SCAN_RETRY_MAX_SECONDS", 60),
            telegram_retry_max=number("TELEGRAM_RETRY_MAX_SECONDS", 300))
        result.validate()
        return result

    def validate(self):
        if not self.test_mode:
            if not re.fullmatch(r"\d+:[A-Za-z0-9_-]{20,}", self.bot_token):
                raise ValueError("Задайте коректний BOT_TOKEN окремого тестового бота")
            if not self.admin_chat_id or not self.user_chat_id:
                raise ValueError("Задайте ADMIN_CHAT_ID та USER_CHAT_ID")
        if self.admin_chat_id < 0:
            raise ValueError("ADMIN_CHAT_ID має бути ID приватного чату")
        if any(abs(x) > 2**63-1 for x in (self.admin_chat_id, self.user_chat_id)):
            raise ValueError("Telegram chat ID виходить за межі int64")
        try:
            ZoneInfo(self.tz)
            UUID(self.beacon_uuid)
        except (ValueError, ZoneInfoNotFoundError):
            raise ValueError("Некоректний TZ або BEACON_UUID") from None
        for address in (self.adapter_mac, self.beacon_mac):
            if not re.fullmatch(r"(?:[0-9A-F]{2}:){5}[0-9A-F]{2}", address):
                raise ValueError("Некоректна MAC-адреса")
        if not all(0 <= x <= 65535 for x in (self.beacon_major, self.beacon_minor)):
            raise ValueError("Major та Minor мають бути в межах 0..65535")
        if self.on_count < 1 or self.on_count > 10000:
            raise ValueError("POWER_ON_PACKET_COUNT має бути в межах 1..10000")
        if any(x <= 0 for x in (self.off_timeout, self.on_window, self.startup_grace,
                                self.check_interval, self.scan_retry_max, self.telegram_retry_max)):
            raise ValueError("Інтервали мають бути додатними")
        if self.check_interval >= self.off_timeout or self.on_window >= self.off_timeout:
            raise ValueError("Інтервал перевірки та вікно відновлення мають бути менші за OFF timeout")
        if self.log_level not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
            raise ValueError("Некоректний LOG_LEVEL")
        if not Path(self.database_path).name or self.database_path == ":memory:":
            raise ValueError("Потрібен шлях до постійної SQLite")
