import asyncio
import unittest
from dataclasses import replace
from unittest.mock import AsyncMock
from uuid import UUID

from ble_monitor import BLEMonitor, Diagnostics, matches_beacon
from config import Config


def payload(uuid=Config().beacon_uuid, major=1, minor=1):
    return {0x004C: b"\x02\x15" + UUID(uuid).bytes + major.to_bytes(2,"big") + minor.to_bytes(2,"big") + b"\xc5"}


class BeaconTests(unittest.TestCase):
    def test_identity(self):
        cfg = Config()
        self.assertTrue(matches_beacon(payload(), cfg.beacon_uuid, 1, 1))
        for data in (payload("00000000-0000-0000-0000-000000000000"), payload(major=2),
                     payload(minor=2), {0xFFFF: payload()[0x004C]}, {0x004C: b"short"}):
            self.assertFalse(matches_beacon(data, cfg.beacon_uuid, 1, 1))

    def test_only_fresh_manufacturer_signals(self):
        packets, health = [], []
        scanner = BLEMonitor(Config(), lambda *args: packets.append(args), health.append)
        scanner._adapter_path = "/org/bluez/hci0"
        scanner._accept = True
        scanner.health(True)
        path = "/org/bluez/hci0/dev_11_22_33_44_55_66"
        scanner.advertisement(path, {"RSSI": -82})  # Cached RSSI/Connected updates aren't packets.
        scanner.advertisement(path, {"Connected": False})
        self.assertEqual(len(packets), 0)
        scanner.advertisement(path, {"ManufacturerData": payload(), "RSSI": -82})
        scanner.advertisement(path, {"ManufacturerData": payload(), "RSSI": -82})
        self.assertEqual(len(packets), 2)  # Identical payloads from different live signals count.
        self.assertEqual(packets[-1][2], 2)
        scanner.advertisement(path.replace("hci0", "hci1"), {"ManufacturerData": payload()})
        self.assertEqual(len(packets), 2)
        scanner.health(False)
        scanner.advertisement(path, {"ManufacturerData": payload()})
        self.assertEqual(len(packets), 2)

    def test_diagnostics_rolling_buffer(self):
        d = Diagnostics()
        for mono, rssi in ((0,-90), (13,-77), (40,-82), (3620,-80)):
            d.packet(mono, None, rssi, "mac")
        snap = d.snapshot(3621)
        self.assertEqual(snap["minute_count"], 1)
        self.assertEqual(snap["min"], -82)
        self.assertEqual(snap["max"], -80)
        self.assertEqual(snap["average"], -81)
        self.assertEqual(snap["max_gap"], 3580)


class RecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_scan_restart_after_failure(self):
        stop = asyncio.Event()
        health = []
        scanner = BLEMonitor(replace(Config(), scan_retry_max=0.01), lambda *_: None, health.append)
        calls = 0
        async def session(_):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError("adapter missing")
            scanner.health(True)
            stop.set()
        scanner._session = session
        # First delay is one second, further retries are capped.
        await asyncio.wait_for(scanner.run(stop), 2)
        self.assertEqual(calls, 2)
        self.assertEqual(health, [False, True])
        self.assertEqual(scanner.diagnostics.errors, 1)

    async def test_failed_health_probe_forbids_off_decision(self):
        health = []
        scanner = BLEMonitor(Config(), lambda *_: None, health.append)
        scanner.health(True)
        scanner._probe = AsyncMock(side_effect=OSError("bus lost"))
        self.assertFalse(await scanner.check_health())
        self.assertFalse(health[-1])

    async def test_scan_cleanup_invalidates_health_immediately(self):
        health = []
        scanner = BLEMonitor(Config(), lambda *_: None, health.append)
        scanner.health(True)
        scanner._probe = None
        self.assertFalse(await scanner.check_health())
        self.assertEqual(health, [True, False])
