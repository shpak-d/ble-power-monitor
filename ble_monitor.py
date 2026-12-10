"""Bleak owns discovery; only live BlueZ D-Bus signals count as packets."""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

log = logging.getLogger(__name__)
MANUFACTURER_ID = 0x004C


def matches_beacon(manufacturer_data, uuid: str, major: int, minor: int) -> bool:
    data = bytes(manufacturer_data.get(MANUFACTURER_ID, b""))
    return (len(data) == 23 and data[:2] == b"\x02\x15"
            and data[2:18] == UUID(uuid).bytes
            and int.from_bytes(data[18:20], "big") == major
            and int.from_bytes(data[20:22], "big") == minor)


class Diagnostics:
    def __init__(self):
        # At 500 ms advertising this covers >1 hour; also bounded for noisy input.
        self.samples = deque(maxlen=20000)
        self.last_at = None
        self.last_mono = None
        self.last_rssi = None
        self.last_mac = None
        self.errors = 0
        self.scanner = "stopped"
        self.adapter = "unknown"

    def packet(self, mono, utc, rssi, mac):
        gap = mono - self.last_mono if self.last_mono is not None else 0.0
        self.last_at, self.last_mono, self.last_rssi, self.last_mac = utc, mono, rssi, mac
        self.samples.append((mono, rssi, gap))
        self.prune(mono)

    def prune(self, mono):
        while self.samples and self.samples[0][0] < mono - 3600:
            self.samples.popleft()

    def snapshot(self, mono):
        self.prune(mono)
        rssi = [x[1] for x in self.samples if x[1] is not None]
        return {"adapter": self.adapter, "scanner": self.scanner, "last_at": self.last_at,
                "age": mono - self.last_mono if self.last_mono is not None else None,
                "rssi": self.last_rssi, "mac": self.last_mac, "min": min(rssi) if rssi else None,
                "max": max(rssi) if rssi else None, "average": sum(rssi)/len(rssi) if rssi else None,
                "minute_count": sum(x[0] >= mono - 60 for x in self.samples),
                "max_gap": max((x[2] for x in self.samples), default=0), "errors": self.errors}


class BLEMonitor:
    def __init__(self, config, on_packet, on_health, diagnostics=None):
        self.config = config
        self.on_packet, self.on_health = on_packet, on_health
        self.diagnostics = diagnostics or Diagnostics()
        self.sequence = 0
        self._accept = False
        self._adapter_path = None
        self._failed = asyncio.Event()
        self._health = False
        self._owner = None
        self._probe = None
        self._rssi = {}

    async def check_health(self):
        """A timeout decision requires a successful current D-Bus health probe."""
        if not self._health or self._probe is None:
            if self._health:
                self.health(False)
            return False
        try:
            await self._probe()
            return self._health
        except Exception:
            self.health(False)
            self._failed.set()
            return False

    def health(self, healthy):
        self._health = healthy
        self.diagnostics.adapter = "available" if healthy else "unavailable"
        self.diagnostics.scanner = "scanning" if healthy else "retrying"
        self.on_health(healthy)

    def advertisement(self, path, changed):
        """Never read ManufacturerData from a cached BLEDevice/AdvertisementData."""
        if not self._accept or not self._health or not self._adapter_path:
            return
        if not path.startswith(self._adapter_path + "/dev_"):
            return
        if "RSSI" in changed:
            if len(self._rssi) >= 512:
                self._rssi.clear()
            self._rssi[path] = changed["RSSI"]
        if "ManufacturerData" not in changed:
            return
        if not matches_beacon(changed["ManufacturerData"], self.config.beacon_uuid,
                              self.config.beacon_major, self.config.beacon_minor):
            return
        mac = path.rsplit("/dev_", 1)[-1].replace("_", ":")
        mono, utc = time.monotonic(), datetime.now(timezone.utc)
        self.sequence += 1
        self.diagnostics.packet(mono, utc, self._rssi.get(path), mac)
        self.on_packet(mono, utc, self.sequence)

    def detection_callback(self, device, data):
        if not self._accept or not self._health:
            return

        if device.address.upper() != self.config.beacon_mac:
            return

        if not matches_beacon(
            data.manufacturer_data,
            self.config.beacon_uuid,
            self.config.beacon_major,
            self.config.beacon_minor
        ):
            return

        mono = time.monotonic()
        utc = datetime.now(timezone.utc)

        if self.diagnostics.last_mono is not None:
            if mono - self.diagnostics.last_mono < 0.3:
                return

        self.sequence += 1
        self.diagnostics.packet(
            mono, utc, data.rssi, device.address
        )
        self.on_packet(mono, utc, self.sequence)

    async def run(self, stop: asyncio.Event):
        delay = min(1.0, self.config.scan_retry_max)
        while not stop.is_set():
            started = time.monotonic()
            try:
                await self._session(stop)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.diagnostics.errors += 1
                # Class only: never log credentials or raw third-party exceptions.
                log.warning("BLE scan failed (%s); retry in %.1fs", type(error).__name__, delay)
            finally:
                self._accept = False
                if not stop.is_set():
                    self.health(False)
            if stop.is_set():
                break
            if time.monotonic() - started >= 60:
                delay = min(1.0, self.config.scan_retry_max)
            await wait_or_stop(stop, delay)
            delay = min(delay * 2, self.config.scan_retry_max)
        self.diagnostics.scanner = "stopped"

    async def _session(self, stop):
        # Lazy imports keep the pure engine and TEST_MODE portable to Windows.
        from bleak import BleakScanner
        from dbus_fast import BusType, Message, MessageType, unpack_variants
        from dbus_fast.aio import MessageBus

        bus, scanner = None, None
        self._failed.clear()

        async def call(message):
            reply = await asyncio.wait_for(bus.call(message), timeout=5)
            if reply is None or reply.message_type == MessageType.ERROR:
                raise RuntimeError("D-Bus request failed")
            return reply

        def handler(message):
            if message.message_type != MessageType.SIGNAL:
                return
            if message.interface == "org.freedesktop.DBus" and message.member == "NameOwnerChanged":
                if message.body[0] == "org.bluez" and message.body[2] != self._owner:
                    self.health(False)
                    self._failed.set()
                return
            if message.sender != self._owner:
                return
            if message.interface == "org.freedesktop.DBus.Properties" and message.member == "PropertiesChanged":
                interface, changed, invalidated = unpack_variants(message.body)
                if message.path == self._adapter_path and interface == "org.bluez.Adapter1":
                    if (changed.get("Powered") is False or changed.get("Discovering") is False
                            or "Powered" in invalidated or "Discovering" in invalidated):
                        self.health(False)
                        self._failed.set()
                if interface == "org.bluez.Device1":
                    pass
            elif message.interface == "org.freedesktop.DBus.ObjectManager":
                if message.member == "InterfacesAdded":
                    path, interfaces = unpack_variants(message.body)
                    if "org.bluez.Device1" in interfaces:
                        pass
                elif message.member == "InterfacesRemoved" and message.body[0] == self._adapter_path:
                    self.health(False)
                    self._failed.set()

        try:
            bus = MessageBus(bus_type=BusType.SYSTEM)
            await asyncio.wait_for(bus.connect(), timeout=5)
            owner = await call(Message(destination="org.freedesktop.DBus", path="/org/freedesktop/DBus",
                                       interface="org.freedesktop.DBus", member="GetNameOwner",
                                       signature="s", body=["org.bluez"]))
            self._owner = owner.body[0]
            bus.add_message_handler(handler)
            for rule in ("type='signal',sender='org.bluez'",
                         "type='signal',interface='org.freedesktop.DBus',member='NameOwnerChanged',arg0='org.bluez'"):
                await call(Message(destination="org.freedesktop.DBus", path="/org/freedesktop/DBus",
                                   interface="org.freedesktop.DBus", member="AddMatch", signature="s", body=[rule]))

            async def objects():
                reply = await call(Message(destination="org.bluez", path="/",
                                           interface="org.freedesktop.DBus.ObjectManager", member="GetManagedObjects"))
                return unpack_variants(reply.body[0])

            adapters = await objects()
            self._adapter_path = next((path for path, interfaces in adapters.items()
                if interfaces.get("org.bluez.Adapter1", {}).get("Address", "").upper() == self.config.adapter_mac), None)
            if not self._adapter_path or not adapters[self._adapter_path]["org.bluez.Adapter1"].get("Powered"):
                raise RuntimeError("Configured adapter unavailable or powered off")
            scanner = BleakScanner(
                detection_callback=self.detection_callback,
                bluez={"adapter": self._adapter_path.rsplit("/", 1)[-1],
                                         "filters": {"DuplicateData": True}})
            await asyncio.wait_for(scanner.start(), timeout=15)
            if self._failed.is_set():
                raise RuntimeError("Scanner failed while starting")
            self.health(True)
            self._accept = True

            async def probe():
                if not bus.connected or self._failed.is_set():
                    raise RuntimeError("D-Bus unavailable")
                reply = await call(Message(destination="org.bluez", path=self._adapter_path,
                    interface="org.freedesktop.DBus.Properties", member="GetAll",
                    signature="s", body=["org.bluez.Adapter1"]))
                properties = unpack_variants(reply.body[0])
                if not properties.get("Powered") or not properties.get("Discovering"):
                    raise RuntimeError("Discovery unavailable")

            self._probe = probe
            while not stop.is_set():
                if self._failed.is_set() or not bus.connected:
                    raise RuntimeError("D-Bus or discovery lost")
                await wait_or_stop(stop, self.config.check_interval)
        finally:
            self._probe = None
            self._accept = False
            self._rssi.clear()
            if not stop.is_set():
                self.health(False)
            if scanner:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(scanner.stop(), timeout=5)
            if bus:
                bus.disconnect()


async def wait_or_stop(stop, seconds):
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def simulate(config, on_packet, on_health, diagnostics, stop):
    """Edit JSON {present, bluetooth, rssi} while the service is running."""
    sequence = 0
    previous_health = None
    while not stop.is_set():
        def read():
            try:
                return json.loads(Path(config.simulation_file).read_text(encoding="utf-8-sig"))
            except FileNotFoundError:
                return {"present": True, "bluetooth": True, "rssi": -82}
        try:
            data = await asyncio.to_thread(read)
            healthy = data.get("bluetooth", True) is True
            present = data.get("present", True) is True
            rssi = int(data.get("rssi", -82))
        except (ValueError, OSError, TypeError, AttributeError):
            healthy, present, rssi = False, False, -82
        if healthy != previous_health:
            diagnostics.scanner = "simulation" if healthy else "retrying"
            diagnostics.adapter = "simulated" if healthy else "unavailable"
            diagnostics.errors += int(not healthy)
            on_health(healthy)
            previous_health = healthy
        if healthy and present:
            sequence += 1
            mono, utc = time.monotonic(), datetime.now(timezone.utc)
            diagnostics.packet(mono, utc, rssi, config.beacon_mac)
            on_packet(mono, utc, sequence)
        await wait_or_stop(stop, 1)
