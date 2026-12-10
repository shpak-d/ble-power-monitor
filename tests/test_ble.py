import asyncio
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID

from ble_monitor import BLEMonitor, Diagnostics, matches_beacon, safe_error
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
        self.path = "/org/bluez/hci0/dev_" + Config().beacon_mac.replace(":", "_")

    def callback(self, mono, *, proof=True, device=None, data=None, reverse=False, generation=None):
        with patch("ble_monitor.time.monotonic", return_value=mono):
            if proof and not reverse:
                self.scanner._note_radio_update(self.path, {"RSSI"})
            self.scanner.detection_callback(device or self.device, data or self.data, generation=generation)
            if proof and reverse:
                self.scanner._note_radio_update(self.path, {"RSSI"})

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

    def test_one_radio_update_cannot_authorize_repeated_callbacks(self):
        self.callback(1)
        for mono in (2,3,4):
            self.callback(mono, proof=False)
        self.assertEqual(len(self.packets), 1)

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

    def test_cached_callbacks_do_not_hold_on(self):
        for mono in (1,2,3):
            self.callback(mono)
        for mono in (10,20,30,40,47):
            self.callback(mono, proof=False)
        self.assertEqual(self.engine.tick(48, self.utc+timedelta(seconds=48)).state, State.OFF)
        for mono in (50,51,52):
            self.callback(mono, proof=False)
        self.assertEqual(self.engine.state, State.OFF)

    def test_old_radio_update_and_old_callback_expire(self):
        with patch("ble_monitor.time.monotonic", return_value=1):
            self.scanner._note_radio_update(self.path, {"RSSI"})
        self.callback(10, proof=False)
        self.assertEqual(self.packets, [])
        with patch("ble_monitor.time.monotonic", return_value=20):
            self.scanner._note_radio_update(self.path, {"RSSI"})
        self.assertEqual(self.packets, [])
        self.callback(20.1, proof=False)
        self.assertEqual(len(self.packets), 1)

    def test_either_bus_delivery_order_is_supported(self):
        self.callback(1, reverse=True)
        self.assertEqual(len(self.packets), 1)

    def test_unrelated_properties_and_other_device_do_not_authorize_callback(self):
        for names in ({"Connected"},{"ServicesResolved"},{"Alias"}):
            self.scanner._note_radio_update(self.path, names)
        self.scanner._note_radio_update(self.path.replace("hci0","hci1"), {"RSSI"})
        self.callback(1, proof=False)
        self.assertEqual(self.packets, [])

    def test_callback_from_old_session_is_rejected(self):
        self.scanner._generation = 2
        for mono in (1,2,3):
            self.callback(mono, generation=1)
        self.assertEqual(self.packets, [])

    def test_bluetooth_recovery_requires_new_fresh_observations(self):
        for mono in (1,2,3):
            self.callback(mono)
        self.scanner.health(False)
        self.engine.scanner_health(False, 5, self.utc)
        self.callback(6)
        self.assertEqual(self.engine.state, State.UNKNOWN)
        self.scanner.health(True)
        self.engine.scanner_health(True, 10, self.utc)
        for mono in (11,12,13):
            self.callback(mono, proof=False)
        self.assertEqual(self.engine.state, State.UNKNOWN)
        for mono in (20,21,22):
            self.callback(mono)
        self.assertEqual(self.engine.state, State.ON)

    def test_safe_errors_do_not_echo_third_party_message(self):
        for error in (RuntimeError("secret-token"), PermissionError("secret-token"),
                      TimeoutError("secret-token"), FileNotFoundError("secret-token")):
            self.assertNotIn("secret-token", safe_error(error))

    def test_authorization_error_names_are_explained(self):
        error = RuntimeError("secret-token")
        error.dbus_error = "org.freedesktop.DBus.Error.AccessDenied"
        self.assertIn("AppArmor", safe_error(error))
        self.assertNotIn("secret-token", safe_error(error))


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
