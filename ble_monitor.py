"""Receive beacon observations through Bleak; D-Bus checks health and freshness."""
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
MIN_CALLBACK_INTERVAL = 0.3
CALLBACK_SOURCE_WINDOW = 2.0
# A cached Connected/ServicesResolved/Alias change is not evidence of reception.
RADIO_PROPERTIES = frozenset({"RSSI", "TxPower", "ManufacturerData", "ServiceData",
                              "AdvertisingData", "AdvertisingFlags"})


class MonitoringError(Exception):
    """A controlled diagnostic; never constructed from a third-party error body."""


DBUS_ERRORS = {
    "org.freedesktop.DBus.Error.AccessDenied": "D-Bus відмовив у доступі; перевірте AppArmor та політики хоста",
    "org.freedesktop.DBus.Error.AuthFailed": "D-Bus відхилив авторизацію; перевірте UID контейнера",
    "org.freedesktop.DBus.Error.ServiceUnknown": "служба BlueZ недоступна на системному D-Bus",
    "org.freedesktop.DBus.Error.NameHasNoOwner": "служба BlueZ не має власника на D-Bus",
    "org.freedesktop.DBus.Error.Disconnected": "з'єднання із системним D-Bus втрачено",
    "org.freedesktop.DBus.Error.NoReply": "D-Bus не відповів на запит",
    "org.freedesktop.DBus.Error.UnknownObject": "Bluetooth-адаптер більше не доступний у BlueZ",
    "org.bluez.Error.NotReady": "Bluetooth-адаптер не готовий або вимкнений",
    "org.bluez.Error.NotAuthorized": "BlueZ відмовив у доступі до сканування",
    "org.bluez.Error.InProgress": "BlueZ ще обробляє попередній запит сканування",
    "org.bluez.Error.Failed": "BlueZ не зміг виконати запит сканування",
}


def safe_error(error):
    if isinstance(error, MonitoringError):
        return str(error)
    name = getattr(error, "dbus_error", None) or getattr(error, "type", None)
    if name in DBUS_ERRORS:
        return DBUS_ERRORS[name]
    if isinstance(error, PermissionError):
        return "немає доступу до D-Bus; перевірте сокет, AppArmor та UID контейнера"
    if isinstance(error, FileNotFoundError):
        return "системний D-Bus сокет не знайдено; перевірте його монтування"
    if isinstance(error, TimeoutError):
        return "перевищено час очікування відповіді D-Bus або запуску сканера"
    if isinstance(error, ConnectionError):
        return "з'єднання із системним D-Bus втрачено або відхилено"
    if type(error).__name__ == "AuthError":
        return "D-Bus відхилив авторизацію; перевірте AppArmor, UID та user namespaces"
    reason = getattr(getattr(error, "reason", None), "name", None)
    unavailable = {"NO_BLUETOOTH": "Bluetooth-адаптер недоступний",
                   "POWERED_OFF": "Bluetooth-адаптер вимкнений",
                   "DENIED_BY_SYSTEM": "доступ до Bluetooth заборонений політиками системи",
                   "NO_BLE_CENTRAL_ROLE": "адаптер не підтримує необхідну роль BLE central"}
    if reason in unavailable:
        return unavailable[reason]
    return f"помилка BLE/D-Bus ({type(error).__name__}); сканування буде відновлено"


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
        self.last_error = None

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
                "max_gap": max((x[2] for x in self.samples), default=0), "errors": self.errors,
                "last_error": self.last_error}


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
        self._reported_health = None
        self._owner = None
        self._probe = None
        self._pending_detection = None
        self._radio_update_at = None
        self._generation = 0
        self._failure_reason = None

    def fail(self, error):
        if self._failure_reason is None:
            self._failure_reason = MonitoringError(safe_error(error))
            self.diagnostics.errors += 1
            self.diagnostics.last_error = str(self._failure_reason)
            log.warning("Помилка моніторингу: %s", self._failure_reason)
        self.health(False)
        self._failed.set()

    async def check_health(self):
        """A timeout decision requires a successful current D-Bus health probe."""
        if not self._health or self._probe is None:
            if self._health:
                self.fail(MonitoringError("сканер не має активної перевірки D-Bus"))
            return False
        try:
            await self._probe()
            return self._health
        except Exception as error:
            self.fail(error)
            return False

    def health(self, healthy):
        self._health = healthy
        if not healthy:
            self._pending_detection = self._radio_update_at = None
        self.diagnostics.adapter = "available" if healthy else "unavailable"
        self.diagnostics.scanner = "scanning" if healthy else "retrying"
        if healthy != self._reported_health:
            self._reported_health = healthy
            self.on_health(healthy)

    def _note_radio_update(self, path, property_names):
        """Provenance only: no payload decoding or independent D-Bus receiver.

        BlueZ and Bleak use separate bus connections, so either notification may
        arrive first. One live radio update can authorize at most one callback.
        Cached snapshots and unrelated property changes never authorize one.
        """
        if not self._accept or not self._health:
            return
        expected = f"{self._adapter_path}/dev_{self.config.beacon_mac.replace(':', '_')}"
        if path != expected or RADIO_PROPERTIES.isdisjoint(property_names):
            return
        self._radio_update_at = time.monotonic()
        self._deliver_detection()

    def detection_callback(self, device, data, *, generation=None):
        if not self._accept or not self._health:
            return
        if generation is not None and generation != self._generation:
            return  # Delayed callback from an earlier scanner session.
        if device.address.upper() != self.config.beacon_mac:
            return
        if not matches_beacon(
            data.manufacturer_data,
            self.config.beacon_uuid,
            self.config.beacon_major,
            self.config.beacon_minor
        ):
            return

        self._pending_detection = (time.monotonic(), datetime.now(timezone.utc),
                                   data.rssi, device.address.upper())
        self._deliver_detection()

    def _deliver_detection(self):
        if self._pending_detection is None or self._radio_update_at is None:
            return
        mono, utc, rssi, address = self._pending_detection
        if abs(mono - self._radio_update_at) > CALLBACK_SOURCE_WINDOW:
            if mono < self._radio_update_at:
                self._pending_detection = None
            else:
                self._radio_update_at = None
            return
        self._pending_detection = self._radio_update_at = None
        if (self.diagnostics.last_mono is not None
                and mono - self.diagnostics.last_mono < MIN_CALLBACK_INTERVAL):
            return
        self.sequence += 1
        self.diagnostics.packet(mono, utc, rssi, address)
        self.on_packet(mono, utc, self.sequence)

    async def run(self, stop: asyncio.Event):
        delay = min(1.0, self.config.scan_retry_max)
        while not stop.is_set():
            started = time.monotonic()
            self._failure_reason = None
            try:
                await self._session(stop)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.fail(error)
                log.warning("Повторне сканування через %.1f с", delay)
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
        self._generation += 1
        generation = self._generation

        async def call(message):
            try:
                reply = await asyncio.wait_for(bus.call(message), timeout=5)
            except Exception as error:
                raise MonitoringError(f"{message.member}: {safe_error(error)}") from None
            if reply is None:
                raise MonitoringError(f"{message.member}: D-Bus не повернув відповідь")
            if reply.message_type == MessageType.ERROR:
                reason = DBUS_ERRORS.get(reply.error_name, "D-Bus повернув невідому помилку")
                raise MonitoringError(f"{message.member}: {reason}")
            return reply

        def handler(message):
            if generation != self._generation:
                return
            if message.message_type != MessageType.SIGNAL:
                return
            if message.interface == "org.freedesktop.DBus" and message.member == "NameOwnerChanged":
                if message.body[0] == "org.bluez" and message.body[2] != self._owner:
                    self.fail(MonitoringError("служба BlueZ зупинилася або змінила власника D-Bus"))
                return
            if message.sender != self._owner:
                return
            if message.interface == "org.freedesktop.DBus.Properties" and message.member == "PropertiesChanged":
                interface, changed, invalidated = message.body
                if message.path == self._adapter_path and interface == "org.bluez.Adapter1":
                    changed = unpack_variants(changed)
                    if (changed.get("Powered") is False or changed.get("Discovering") is False
                            or "Powered" in invalidated or "Discovering" in invalidated):
                        self.fail(MonitoringError("адаптер вимкнений або сканування BlueZ припинилося"))
                if interface == "org.bluez.Device1":
                    self._note_radio_update(message.path, changed.keys())
            elif message.interface == "org.freedesktop.DBus.ObjectManager":
                if message.member == "InterfacesAdded":
                    path, interfaces = message.body
                    if "org.bluez.Device1" in interfaces:
                        self._note_radio_update(path, interfaces["org.bluez.Device1"].keys())
                elif message.member == "InterfacesRemoved" and message.body[0] == self._adapter_path:
                    self.fail(MonitoringError("Bluetooth-адаптер видалено з BlueZ"))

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
            if not self._adapter_path:
                raise MonitoringError("адаптер із заданим BLE_ADAPTER_MAC не знайдено")
            if not adapters[self._adapter_path]["org.bluez.Adapter1"].get("Powered"):
                raise MonitoringError("налаштований Bluetooth-адаптер вимкнений")
            def callback(device, data):
                self.detection_callback(device, data, generation=generation)
            scanner = BleakScanner(
                detection_callback=callback,
                bluez={"adapter": self._adapter_path.rsplit("/", 1)[-1],
                                         "filters": {"DuplicateData": True}})
            await asyncio.wait_for(scanner.start(), timeout=15)
            if self._failed.is_set():
                raise self._failure_reason or MonitoringError("сканер не зміг запуститися")
            self.health(True)
            self._accept = True

            async def probe():
                if not bus.connected or self._failed.is_set():
                    raise self._failure_reason or MonitoringError("з'єднання із системним D-Bus втрачено")
                reply = await call(Message(destination="org.bluez", path=self._adapter_path,
                    interface="org.freedesktop.DBus.Properties", member="GetAll",
                    signature="s", body=["org.bluez.Adapter1"]))
                properties = unpack_variants(reply.body[0])
                if not properties.get("Powered") or not properties.get("Discovering"):
                    raise MonitoringError("адаптер вимкнений або виявлення BlueZ не працює")

            self._probe = probe
            while not stop.is_set():
                if self._failed.is_set() or not bus.connected:
                    raise self._failure_reason or MonitoringError("з'єднання D-Bus або сканування втрачено")
                await wait_or_stop(stop, self.config.check_interval)
        finally:
            self._probe = None
            self._accept = False
            self._pending_detection = self._radio_update_at = None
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
