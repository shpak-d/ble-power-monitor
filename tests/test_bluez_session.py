"""Exercise the actual scanner session with fake D-Bus and Bleak transports."""
import asyncio
import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

from ble_monitor import BLEMonitor
from config import Config
from test_ble import payload

PATH = "/org/bluez/hci7"
DEVICE = PATH + "/dev_" + Config().beacon_mac.replace(":", "_")


class BlueZSessionTests(unittest.IsolatedAsyncioTestCase):
    async def exercise(self, action):
        stop, ready = asyncio.Event(), asyncio.Event()
        packets, health, calls = [], [], []
        monitor = BLEMonitor(Config(), lambda *args: packets.append(args), health.append)

        class Message:
            def __init__(self, **kwargs):
                self.__dict__.update(kwargs)

        class Bus:
            connected = True
            handler = None
            failure_reply = None

            async def connect(self):
                return self

            def add_message_handler(self, handler):
                self.handler = handler

            async def call(self, message):
                calls.append(message.member)
                body = []
                if message.member == "GetNameOwner":
                    body = [":1.42"]
                elif message.member == "GetManagedObjects":
                    # Snapshot contains a previously cached beacon: it must never count.
                    body = [{PATH: {"org.bluez.Adapter1": {"Address": Config().adapter_mac, "Powered": True}},
                             DEVICE: {"org.bluez.Device1": {"ManufacturerData": payload(), "RSSI": -82}}}]
                elif message.member == "GetAll":
                    if self.failure_reply:
                        return self.failure_reply
                    body = [{"Powered": True, "Discovering": True}]
                return Message(message_type="reply", body=body)

            def disconnect(self):
                self.connected = False

        bus = Bus()

        class Scanner:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                bus.callback = kwargs["detection_callback"]
                self.assert_filter(kwargs)

            def assert_filter(self, kwargs):
                assert kwargs["bluez"]["filters"]["DuplicateData"] is True
                assert kwargs["bluez"]["adapter"] == "hci7"

            async def start(self):
                calls.append("start")
                ready.set()

            async def stop(self):
                calls.append("stop")

        dbus = ModuleType("dbus_fast")
        dbus.BusType = SimpleNamespace(SYSTEM=1)
        dbus.Message, dbus.MessageType = Message, SimpleNamespace(ERROR="error", SIGNAL="signal")
        dbus.unpack_variants = lambda value: value
        aio = ModuleType("dbus_fast.aio")
        aio.MessageBus = lambda **kwargs: bus
        bleak = ModuleType("bleak")
        bleak.BleakScanner = Scanner

        with patch.dict(sys.modules, {"dbus_fast":dbus,"dbus_fast.aio":aio,"bleak":bleak}):
            task = asyncio.create_task(monitor._session(stop))
            try:
                await asyncio.wait_for(ready.wait(), 1)
                await asyncio.sleep(0)
                self.assertEqual(packets, [])
                self.assertTrue(await monitor.check_health())
                self.assertIn("GetAll", calls)
                await action(monitor, bus, Message, packets, health)
            finally:
                stop.set()
                await asyncio.wait_for(task, 2)
        self.assertIn("stop", calls)
        self.assertFalse(bus.connected)

    async def test_cached_objects_ignored_and_live_data_counted(self):
        async def action(monitor, bus, Message, packets, health):
            self.assertEqual(monitor._adapter_path, PATH)
            def signal(changed):
                bus.handler(Message(message_type="signal", sender=":1.42", path=DEVICE,
                    interface="org.freedesktop.DBus.Properties", member="PropertiesChanged",
                    body=["org.bluez.Device1",changed,[]]))
            signal({"RSSI":-80})
            self.assertEqual(packets, [])
            device = SimpleNamespace(address=Config().beacon_mac)
            data = SimpleNamespace(manufacturer_data=payload(), rssi=-80)
            signal({"ManufacturerData":payload()})
            self.assertEqual(packets, [])  # Raw advertising signals are disabled.
            for mono in (1,2,3):
                with patch("ble_monitor.time.monotonic", return_value=mono):
                    signal({"RSSI":-80})
                    bus.callback(device, data)
            self.assertEqual(len(packets), 3)
            self.assertEqual(monitor.diagnostics.last_rssi, -80)
        await self.exercise(action)

    @unittest.expectedFailure
    async def test_cached_property_callbacks_do_not_count_as_reception(self):
        """R1: retain the failing freshness assertion instead of hiding the gap."""
        async def action(monitor, bus, Message, packets, health):
            for mono in (1,2,3):
                with patch("ble_monitor.time.monotonic", return_value=mono):
                    bus.handler(Message(message_type="signal", sender=":1.42", path=DEVICE,
                        interface="org.freedesktop.DBus.Properties", member="PropertiesChanged",
                        body=["org.bluez.Device1",{"Connected":False},[]]))
                    bus.callback(SimpleNamespace(address=Config().beacon_mac),
                        SimpleNamespace(manufacturer_data=payload(), rssi=-82))
            self.assertEqual(packets, [])
        await self.exercise(action)

    @unittest.expectedFailure
    async def test_access_denied_diagnostic_excludes_reply_body(self):
        """R2: acfb423 drops the D-Bus reason; the gap is intentionally unfixed."""
        async def action(monitor, bus, Message, packets, health):
            bus.failure_reply = Message(message_type="error",
                error_name="org.freedesktop.DBus.Error.AccessDenied",body=["secret-token"])
            self.assertFalse(await monitor.check_health())
            reason = getattr(monitor.diagnostics, "last_error", "")
            self.assertNotIn("secret-token", reason)
            self.assertIn("AppArmor", reason)
        await self.exercise(action)

    async def test_powered_off_invalidates_scanner_before_cleanup(self):
        async def action(monitor, bus, Message, packets, health):
            bus.handler(Message(message_type="signal", sender=":1.42", path=PATH,
                interface="org.freedesktop.DBus.Properties", member="PropertiesChanged",
                body=["org.bluez.Adapter1",{"Powered":False},[]]))
            self.assertEqual(health[-1], False)
            self.assertFalse(await monitor.check_health())
        await self.exercise(action)

    async def test_bluez_owner_loss_invalidates_scanner(self):
        async def action(monitor, bus, Message, packets, health):
            bus.handler(Message(message_type="signal", sender="org.freedesktop.DBus", path="/org/freedesktop/DBus",
                interface="org.freedesktop.DBus", member="NameOwnerChanged", body=["org.bluez",":1.42",""]))
            self.assertEqual(health[-1], False)
        await self.exercise(action)
