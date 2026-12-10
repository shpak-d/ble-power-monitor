import asyncio
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import yaml

from config import Config
from database import Database
from healthcheck import healthy
from main import InstanceLock, Service
from power_monitor import State


class ConfigTests(unittest.TestCase):
    def test_safe_test_database(self):
        config = Config.from_env({"TEST_MODE":"true","DATABASE_PATH":"power.sqlite3"})
        self.assertEqual(config.database_path, "power.test.sqlite3")

    def test_production_needs_token_and_ids(self):
        with self.assertRaises(ValueError):
            Config.from_env({})
        config = Config.from_env({"BOT_TOKEN":"123:"+"x"*30,"ADMIN_CHAT_ID":"101","USER_CHAT_ID":"202"})
        self.assertEqual(config.recipients, (101,202))
        self.assertNotIn("x"*30, repr(config))

    def test_invalid_values(self):
        for key,value in (("TEST_MODE","yes"),("TZ","Invalid/Zone"),("BEACON_UUID","bad"),
            ("BLE_ADAPTER_MAC","invalid"),("BEACON_MAJOR","65536"),("BEACON_MINOR","-1"),
            ("POWER_ON_PACKET_COUNT","0"),("POWER_OFF_TIMEOUT_SECONDS","nan"),
            ("POWER_ON_WINDOW_SECONDS","100"),("STARTUP_GRACE_SECONDS","0"),
            ("CHECK_INTERVAL_SECONDS","45"),("LOG_LEVEL","NOPE"),("USER_CHAT_ID","abc")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                Config.from_env({"TEST_MODE":"true",key:value})

    def test_compose_structure(self):
        config = yaml.safe_load(Path("compose.yaml").read_text())
        service = config["services"]["ble-power-monitor"]
        self.assertEqual(service["restart"], "unless-stopped")
        self.assertEqual(service["container_name"], "ble-power-monitor")
        self.assertNotIn("privileged", service)
        self.assertNotIn("network_mode", service)
        self.assertNotIn("devices", service)
        self.assertEqual(service["cap_drop"], ["ALL"])
        self.assertEqual(service["security_opt"], ["no-new-privileges:true", "apparmor:unconfined"])
        self.assertTrue(service["read_only"])
        self.assertIn("/run/dbus/system_bus_socket:/run/dbus/system_bus_socket:ro", service["volumes"])

    def test_health_does_not_depend_on_power(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/"health.json"
            path.write_text(json.dumps({"loop":100,"storage":99}))
            self.assertTrue(healthy(path, now=101))
            self.assertFalse(healthy(path, now=131))
            self.assertFalse(healthy(path, now=50))
            path.write_text("malformed")
            self.assertFalse(healthy(path))

    def test_one_service_per_database(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory)/"power.sqlite3")
            with InstanceLock(path):
                with self.assertRaises(OSError):
                    with InstanceLock(path):
                        self.fail("second instance allowed")


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_end_to_end_simulation_and_shutdown(self):
        with tempfile.TemporaryDirectory() as directory:
            config = replace(Config(), test_mode=True, database_path=str(Path(directory)/"power.test.sqlite3"),
                simulation_file=str(Path(directory)/"simulation.json"),health_path=str(Path(directory)/"health.json"),
                on_count=1,off_timeout=0.2,startup_grace=0.3,check_interval=0.05,admin_chat_id=1,user_chat_id=2)
            service, stop = Service(config), asyncio.Event()
            with patch("main.TelegramAPI", side_effect=AssertionError("real Telegram called")):
                task = asyncio.create_task(service.run(stop))
                try:
                    await self.wait_for(lambda: service.monitor.state == State.ON)
                    self.assertTrue(healthy(config.health_path))
                    Path(config.simulation_file).write_text('{"present":false,"bluetooth":true}')
                    await self.wait_for(lambda: service.monitor.state == State.OFF)
                    self.assertTrue(healthy(config.health_path))
                    Path(config.simulation_file).write_text('{"present":false,"bluetooth":false}')
                    await self.wait_for(lambda: service.monitor.state == State.UNKNOWN)
                    self.assertTrue(healthy(config.health_path))
                    Path(config.simulation_file).write_text('{"present":true,"bluetooth":true}')
                    await self.wait_for(lambda: service.monitor.state == State.ON)
                finally:
                    stop.set()
                    await asyncio.wait_for(task, 5)
            self.assertFalse(Path(config.health_path).exists())
            db = Database(config.database_path)
            from datetime import datetime,timezone
            await db.open(datetime.now(timezone.utc))
            try:
                self.assertEqual(len(await db.history()), 1)
            finally:
                await db.close()

    async def wait_for(self, predicate):
        for _ in range(100):
            if predicate():
                return
            await asyncio.sleep(0.05)
        self.fail("state change timed out")
