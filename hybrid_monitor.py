"""Optional Wi-Fi + BLE power monitoring; no external ping executable needed."""
import asyncio
import errno
import ipaddress
import math
import os
import socket
import struct
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from power_monitor import PowerMonitor, State


@dataclass(frozen=True)
class HybridSettings:
    esp_ip: str = "192.168.0.180"
    router_ip: str = "192.168.0.1"
    interval: float = 2
    timeout: float = 1
    off_timeout: float = 15
    ble_timeout: float = 15
    on_count: int = 2
    fail_count: int = 3

    @classmethod
    def from_env(cls):
        flag = os.getenv("HYBRID_ENABLED", "false").lower().strip()
        if flag not in ("true", "false"):
            raise ValueError("HYBRID_ENABLED must be true or false")
        if flag == "false":
            return None
        def number(key, default, cast=float):
            n = cast(os.getenv(key, str(default)))
            if not math.isfinite(n) or n <= 0:
                raise ValueError(f"Invalid {key}")
            return n
        s = cls(
            str(ipaddress.IPv4Address(os.getenv("ESP_IP", "192.168.0.180"))),
            str(ipaddress.IPv4Address(os.getenv("ROUTER_IP", "192.168.0.1"))),
            number("PING_INTERVAL_SECONDS", 2),
            number("PING_TIMEOUT_SECONDS", 1),
            number("HYBRID_OFF_TIMEOUT_SECONDS", 15),
            number("HYBRID_BLE_TIMEOUT_SECONDS", 15),
            number("WIFI_ON_COUNT", 2, int),
            number("WIFI_FAIL_COUNT", 3, int))
        if (s.esp_ip == s.router_ip or s.timeout > s.interval
                or s.fail_count * s.interval > s.off_timeout
                or s.ble_timeout > s.off_timeout):
            raise ValueError("Inconsistent hybrid IPs or timing")
        return s


def ping(ip, timeout):
    """True = matching echo reply; False = no response; None = local error."""
    nonce = os.urandom(12)
    seq = 1
    started = time.monotonic()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_ICMP) as s:
            s.settimeout(timeout)
            s.connect((ip, 0))
            s.send(struct.pack("!BBHHH", 8, 0, 0, 0, seq) + nonce)
            while True:
                remaining = timeout - (time.monotonic() - started)
                if remaining <= 0:
                    return False, None
                s.settimeout(remaining)
                data = s.recv(1024)
                if len(data) >= 8:
                    typ, code, _, _, reply_seq = struct.unpack("!BBHHH", data[:8])
                    if typ == 0 and code == 0 and reply_seq == seq and data[8:] == nonce:
                        return True, (time.monotonic() - started) * 1000
    except TimeoutError:
        return False, None
    except OSError as e:
        if e.errno in (errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ECONNREFUSED):
            return False, None
        return None, None


class HybridPowerMonitor(PowerMonitor):
    def __init__(self, settings, *, on_count=3, on_window=15, start_mono=None):
        super().__init__(off_timeout=settings.off_timeout, on_count=on_count,
                         on_window=on_window, startup_grace=settings.off_timeout)
        self.settings = settings
        self.started = time.monotonic() if start_mono is None else start_mono
        self.evidence = None
        self.probe_at = None
        self.esp = self.router = None
        self.esp_ms = self.router_ms = None
        self.successes = self.failures = 0
        self.first_wifi = None
        self.wifi_last = None
        self.total = self.lost = self.errors = 0

    def scanner_health(self, healthy, mono, utc):
        if healthy != self.healthy:
            self.healthy = healthy
            self.healthy_since = mono if healthy else None
            self._packets.clear()
            self.last_packet_mono = None
        # A failed BLE scanner does not invalidate a working Wi-Fi channel.
        return None

    def note(self, mono, utc):
        if self.evidence is None or mono >= self.evidence[0]:
            self.evidence = (mono, utc)

    def turn_on(self, mono, utc, first):
        if self.state == State.ON:
            return None
        known = self.state == State.OFF
        return self._change(State.ON, mono, utc, first[0], first[1],
                            "signal_restored" if known else "observation", known)

    def packet(self, mono, utc, sequence):
        if not self.healthy or sequence <= self._last_sequence:
            return None
        if self.last_packet_mono is not None and mono <= self.last_packet_mono:
            return None
        if self.last_packet_mono is None or mono - self.last_packet_mono > self.settings.ble_timeout:
            self._packets.clear()
        self._last_sequence = sequence
        self.last_packet_mono, self.last_packet_at = mono, utc
        self.note(mono, utc)
        if self.state == State.ON:
            return None
        self._packets.append((mono, utc))
        while self._packets and mono - self._packets[0][0] > self.on_window:
            self._packets.popleft()
        if len(self._packets) >= self.on_count:
            first = self._packets[0]
            self.first_packet_at = first[1]
            return self.turn_on(mono, utc, first)
        return None

    def wifi_result(self, esp, router, mono, utc, esp_ms=None, router_ms=None):
        if self.probe_at is not None and mono - self.probe_at > self.settings.interval + self.settings.timeout + 2:
            self.successes = self.failures = 0
            self.first_wifi = None
        self.probe_at = mono
        self.esp, self.router = esp, router
        self.esp_ms, self.router_ms = esp_ms, router_ms
        if esp is True:
            self.total += 1
            self.failures = 0
            if self.successes == 0:
                self.first_wifi = (mono, utc)
            self.successes += 1
            self.wifi_last = mono
            self.note(mono, utc)
            if self.successes >= self.settings.on_count:
                self.first_packet_at = None
                return self.turn_on(mono, utc, self.first_wifi)
        else:
            self.successes = 0
            self.first_wifi = None
            if esp is False:
                self.total += 1
                self.lost += 1
                self.failures += 1
            else:
                self.errors += 1
                self.failures = 0
        return None

    def tick(self, mono, utc):
        anchor = self.evidence[0] if self.evidence else self.started
        if mono - anchor < self.settings.off_timeout:
            return None
        recent = (self.probe_at is not None and
                  mono - self.probe_at <= self.settings.interval + self.settings.timeout + 2)
        if not recent or self.esp is None or not self.healthy:
            # Local instrumentation failures are not evidence of a mains outage.
            return self._change(State.UNKNOWN, mono, utc, mono, utc, "monitor_error", False)
        if self.esp is False and self.failures >= self.settings.fail_count:
            known = self.state == State.ON and self.evidence is not None
            first = self.evidence if known else (mono, utc)
            self.first_packet_at = None
            return self._change(State.OFF, mono, utc, first[0], first[1],
                                "signal_lost" if known else "observation", known)
        return None

    def shutdown(self, mono, utc):
        return self._change(State.UNKNOWN, mono, utc, mono, utc, "monitor_stopped", False)

    def debug_text(self, mono):
        def status(x):
            return "OK" if x is True else "немає відповіді" if x is False else "невідомо/помилка"
        def latency(x):
            return f" ({x:.1f} мс)" if x is not None else ""
        age = f"{mono-self.evidence[0]:.1f} с" if self.evidence else "невідомо"
        ble_age = f"{mono-self.last_packet_mono:.1f} с" if self.last_packet_mono is not None else "невідомо"
        loss = 100*self.lost/self.total if self.total else 0
        return (f"\n\nГібридний моніторинг\nESP32 {self.settings.esp_ip}: {status(self.esp)}{latency(self.esp_ms)}"
                f"\nРоутер {self.settings.router_ip}: {status(self.router)}{latency(self.router_ms)}"
                f"\nWi-Fi успіхів/невдач поспіль: {self.successes}/{self.failures}"
                f"\nВтрати ping ESP32: {loss:.1f}% ({self.lost}/{self.total})"
                f"\nЛокальні помилки ping: {self.errors}\nОстання ознака роботи ESP32: {age}"
                f"\nВік BLE: {ble_age}\nТайм-аут OFF: {self.settings.off_timeout:g} с")


async def wifi_loop(monitor, emit, stop):
    settings = monitor.settings
    while not stop.is_set():
        start = time.monotonic()
        (esp, esp_ms), (router, router_ms) = await asyncio.gather(
            asyncio.to_thread(ping, settings.esp_ip, settings.timeout),
            asyncio.to_thread(ping, settings.router_ip, settings.timeout))
        mono, utc = time.monotonic(), datetime.now(timezone.utc)
        for event in (monitor.wifi_result(esp, router, mono, utc, esp_ms, router_ms),
                      monitor.tick(mono, utc)):
            if event:
                emit(event)
        try:
            await asyncio.wait_for(stop.wait(), max(0.01, settings.interval - (time.monotonic()-start)))
        except TimeoutError:
            pass
