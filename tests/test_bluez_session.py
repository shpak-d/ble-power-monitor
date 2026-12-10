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
DEVICE = PATH + "/dev_11_22_33_44_55_66"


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
                    body = [{"Powered": True, "Discovering": True}]
                return Message(message_type="reply", body=body)

            def disconnect(self):
                self.connected = False

        bus = Bus()

        class Scanner:
            def __init__(self, **kwargs):
                self.kwargs = kwargs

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
            for _ in range(3):
                signal({"ManufacturerData":payload()})
            self.assertEqual(len(packets), 3)
            self.assertEqual(monitor.diagnostics.last_rssi, -80)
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
