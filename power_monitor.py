"""Pure synchronous state machine: no BLE, database or Telegram dependencies."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import uuid4


class State(StrEnum):
    ON = "ON"
    OFF = "OFF"
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class Transition:
    event_id: str
    previous: State
    state: State
    effective_at: datetime
    confirmed_at: datetime
    last_packet_at: datetime | None
    first_packet_at: datetime | None
    reason: str
    boundary_known: bool
    previous_seconds: float | None


class PowerMonitor:
    def __init__(self, *, off_timeout=45.0, on_count=3, on_window=15.0,
                 startup_grace=60.0):
        self.off_timeout = off_timeout
        self.on_count = on_count
        self.on_window = on_window
        self.startup_grace = startup_grace
        self.state = State.UNKNOWN
        self.healthy = False
        self.healthy_since: float | None = None
        self.last_packet_mono: float | None = None
        self.last_packet_at: datetime | None = None
        self.first_packet_at: datetime | None = None
        self.confirmed_at: datetime | None = None
        self.since: datetime | None = None
        self._since_mono: float | None = None
        self._duration_known = False
        self._packets: deque[tuple[float, datetime]] = deque(maxlen=on_count)
        self._last_sequence = -1

    def scanner_health(self, healthy: bool, mono: float, utc: datetime) -> Transition | None:
        if healthy == self.healthy:
            return None
        self.healthy = healthy
        self._packets.clear()
        if healthy:
            self.healthy_since = mono
            # Old packets must not be used to infer OFF after scanner recovery.
            self.last_packet_mono = None
            return None
        self.healthy_since = None
        return self._change(State.UNKNOWN, mono, utc, mono, utc, "scanner_error", False)

    def packet(self, mono: float, utc: datetime, sequence: int) -> Transition | None:
        """sequence is assigned by the source only to a fresh advertisement signal."""
        if not self.healthy or sequence <= self._last_sequence:
            return None
        if self.last_packet_mono is not None and mono <= self.last_packet_mono:
            return None
        self._last_sequence = sequence
        self.last_packet_mono, self.last_packet_at = mono, utc
        if self.state == State.ON:
            return None
        self._packets.append((mono, utc))
        while self._packets and mono - self._packets[0][0] > self.on_window:
            self._packets.popleft()
        if len(self._packets) < self.on_count:
            return None
        first_mono, self.first_packet_at = self._packets[0]
        return self._change(State.ON, mono, utc, first_mono, self.first_packet_at,
                            "signal_restored" if self.state == State.OFF else "observation",
                            self.state == State.OFF)

    def tick(self, mono: float, utc: datetime) -> Transition | None:
        if not self.healthy or self.healthy_since is None or self.state == State.OFF:
            return None
        if self.state == State.UNKNOWN and mono - self.healthy_since < self.startup_grace:
            return None
        anchor = self.last_packet_mono if self.last_packet_mono is not None else self.healthy_since
        if mono - anchor < self.off_timeout:
            return None
        known = self.state == State.ON
        effective_mono = anchor if known else mono
        effective_utc = self.last_packet_at if known else utc
        self._packets.clear()
        self.first_packet_at = None
        return self._change(State.OFF, mono, utc, effective_mono, effective_utc,
                            "signal_lost" if known else "observation", known)

    def _change(self, state, mono, utc, effective_mono, effective_utc, reason, known):
        if self.state == state:
            return None
        duration = (max(0, effective_mono - self._since_mono)
                    if self._since_mono is not None and self._duration_known else None)
        event = Transition(uuid4().hex, self.state, state, effective_utc, utc,
                           self.last_packet_at, self.first_packet_at, reason, known, duration)
        self.state, self.since = state, effective_utc
        self._since_mono, self.confirmed_at = effective_mono, utc
        # Initial observation and recovery from UNKNOWN have an unknown true onset.
        self._duration_known = known
        self._packets.clear()
        return event

    def duration(self, mono: float) -> float | None:
        if self._duration_known and self._since_mono is not None:
            return max(0, mono - self._since_mono)
        return None
