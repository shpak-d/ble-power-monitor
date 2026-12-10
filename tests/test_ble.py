import asyncio
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID

from ble_monitor import BLEMonitor, Diagnostics, matches_beacon
from config import Config
from power_monitor import PowerMonitor, State


def payload(uuid=Config().beacon_uuid, major=1, minor=1):
    return {0x004C: b"\x02\x15" + UUID(uuid).bytes + major.to_bytes(2,"big") + minor.to_bytes(2,"big") + b"\xc5"}


class BeaconTests(unittest.TestCase):
    def test_identity(self):
        cfg = Config()
        self.assertTrue(matches_beacon(payload(), cfg.beacon_uuid, 1, 1))
        for data in (payload("00000000-0000-0000-0000-000000000000"), payload(major=2),
                     payload(minor=2), {0xFFFF: payload()[0x004C]}, {0x004C: b"short"}):
            self.assertFalse(matches_beacon(data, cfg.beacon_uuid, 1, 1))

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


class CallbackTests(unittest.TestCase):
    def setUp(self):
        self.packets = []
        self.engine = PowerMonitor()
        self.utc = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.engine.scanner_health(True, 0, self.utc)
        def receive(mono, utc, sequence):
            self.packets.append((mono, sequence))
            self.engine.packet(mono, utc, sequence)
        self.scanner = BLEMonitor(Config(), receive, lambda *_: None)
        self.scanner._adapter_path = "/org/bluez/hci0"
        self.scanner._accept = True
        self.scanner.health(True)
        self.device = SimpleNamespace(address=Config().beacon_mac)
        self.data = SimpleNamespace(manufacturer_data=payload(), rssi=-82)

    def callback(self, mono, *, device=None, data=None):
        with patch("ble_monitor.time.monotonic", return_value=mono):
            self.scanner.detection_callback(device or self.device, data or self.data)

    def test_live_callbacks_with_identical_payload_restore_on(self):
        for mono in (1, 2, 3):
            self.callback(mono)
        self.assertEqual(self.engine.state, State.ON)
        self.assertEqual(self.packets, [(1,1),(2,2),(3,3)])

    def test_repeated_callback_burst_does_not_confirm_on(self):
        for mono in (1, 1.1, 1.2):
            self.callback(mono)
        self.assertEqual(len(self.packets), 1)
        self.assertEqual(self.engine.state, State.UNKNOWN)
        self.callback(1.31)
        self.callback(1.62)
        self.assertEqual(self.engine.state, State.ON)


    def test_wrong_mac_uuid_major_minor_and_manufacturer_rejected(self):
        variants = [
            (SimpleNamespace(address="00:11:22:33:44:55"), self.data),
            (self.device, SimpleNamespace(manufacturer_data=payload("00000000-0000-0000-0000-000000000000"),rssi=-82)),
            (self.device, SimpleNamespace(manufacturer_data=payload(major=2),rssi=-82)),
            (self.device, SimpleNamespace(manufacturer_data=payload(minor=2),rssi=-82)),
            (self.device, SimpleNamespace(manufacturer_data={0xFFFF:payload()[0x004C]},rssi=-82)),
        ]
        for device, data in variants:
            self.callback(1, device=device, data=data)
        self.assertEqual(self.packets, [])

    def test_mac_case_is_normalized(self):
        self.callback(1, device=SimpleNamespace(address=Config().beacon_mac.lower()))
        self.assertEqual(len(self.packets), 1)

    @unittest.expectedFailure
    def test_cached_callbacks_do_not_hold_on(self):
        """R1: cached callbacks can currently postpone OFF; see REVIEW.md."""
        for mono in (1,2,3):
            self.callback(mono)
        for mono in (10,20,30,40,47):
            self.callback(mono)
        event = self.engine.tick(48, self.utc+timedelta(seconds=48))
        self.assertIsNotNone(event, "Cached callbacks must not postpone OFF")
        self.assertEqual(event.state, State.OFF)
        for mono in (50,51,52):
            self.callback(mono)
        self.assertEqual(self.engine.state, State.OFF)


    def test_bluetooth_recovery_requires_new_fresh_observations(self):
        for mono in (1,2,3):
            self.callback(mono)
        self.scanner.health(False)
        self.engine.scanner_health(False, 5, self.utc)
        self.callback(6)
        self.assertEqual(self.engine.state, State.UNKNOWN)
        self.scanner.health(True)
        self.engine.scanner_health(True, 10, self.utc)
        self.callback(11)
        self.callback(12)
        self.assertEqual(self.engine.state, State.UNKNOWN)
        self.callback(13)
        self.assertEqual(self.engine.state, State.ON)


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

    async def test_scan_error_does_not_log_raw_exception(self):
        stop = asyncio.Event()
        scanner = BLEMonitor(Config(), lambda *_: None, lambda *_: None)
        async def session(_):
            stop.set()
            raise RuntimeError("sensitive-test-value")
        scanner._session = session
        with self.assertLogs("ble_monitor",level="WARNING") as logs:
            await scanner.run(stop)
        self.assertNotIn("sensitive-test-value", "\n".join(logs.output))
        self.assertEqual(scanner.diagnostics.errors, 1)
