"""SQLite transactions run in a worker thread; no writes per advertisement."""
from __future__ import annotations

import asyncio
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path

from power_monitor import State, Transition


def stamp(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("UTC-aware datetime required")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def parse(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS transitions (
 event_id TEXT PRIMARY KEY, previous TEXT NOT NULL, state TEXT NOT NULL,
 effective_at TEXT NOT NULL, confirmed_at TEXT NOT NULL, last_packet_at TEXT,
 first_packet_at TEXT, reason TEXT NOT NULL, boundary_known INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS outages (
 id INTEGER PRIMARY KEY, start TEXT NOT NULL, end TEXT,
 start_known INTEGER NOT NULL, uncertain INTEGER NOT NULL DEFAULT 0);
CREATE UNIQUE INDEX IF NOT EXISTS one_open_outage ON outages((1)) WHERE end IS NULL;
CREATE TABLE IF NOT EXISTS periods (
 id INTEGER PRIMARY KEY, state TEXT NOT NULL CHECK(state IN ('ON','OFF','UNKNOWN')),
 start TEXT NOT NULL, end TEXT, outage_id INTEGER REFERENCES outages(id));
CREATE UNIQUE INDEX IF NOT EXISTS one_open_period ON periods((1)) WHERE end IS NULL;
CREATE INDEX IF NOT EXISTS periods_time ON periods(start, end);
CREATE TABLE IF NOT EXISTS notifications (
 id INTEGER PRIMARY KEY, event_key TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL,
 text TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS deliveries (
 notification_id INTEGER NOT NULL REFERENCES notifications(id), chat_id INTEGER NOT NULL,
 attempts INTEGER NOT NULL DEFAULT 0, next_attempt REAL NOT NULL DEFAULT 0,
 delivered_at TEXT, last_error TEXT,
 PRIMARY KEY(notification_id, chat_id));
CREATE INDEX IF NOT EXISTS pending_deliveries ON deliveries(chat_id, notification_id)
 WHERE delivered_at IS NULL;
PRAGMA user_version=1;
"""


class Database:
    def __init__(self, path: str):
        self.path = path
        self._lock = threading.Lock()
        self._connection = None

    async def _run(self, fn, *args):
        def locked():
            with self._lock:
                return fn(*args)
        return await asyncio.to_thread(locked)

    async def open(self, now: datetime):
        return await self._run(self._open, now)

    def _open(self, now):
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        db = self._connection = sqlite3.connect(self.path, check_same_thread=False)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA busy_timeout=5000")
        if db.execute("PRAGMA user_version").fetchone()[0] > 1:
            raise RuntimeError("Непідтримувана версія SQLite schema")
        db.executescript(SCHEMA)
        previous = self._get("current_state")
        wall = stamp(now)
        with db:
            current = db.execute("SELECT * FROM periods WHERE end IS NULL").fetchone()
            if current:
                # Only the time covered by a durable heartbeat is attributable.
                last = self._get("heartbeat") or current["start"]
                boundary = min(wall, max(current["start"], last))
                db.execute("UPDATE periods SET end=? WHERE id=?", (boundary, current["id"]))
                db.execute("INSERT INTO periods(state,start,end) VALUES('UNKNOWN',?,?)",
                           (boundary, wall))
                db.execute("UPDATE outages SET uncertain=1 WHERE end IS NULL")
            db.execute("INSERT INTO periods(state,start) VALUES('UNKNOWN',?)", (wall,))
            self._set("current_state", State.UNKNOWN)
            self._set("heartbeat", wall)
        return previous

    def _get(self, key):
        row = self._connection.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row[0] if row else None

    def _set(self, key, value):
        self._connection.execute("INSERT INTO meta(key,value) VALUES(?,?) "
                                 "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))

    def _enqueue(self, key, text, recipients, now):
        db = self._connection
        db.execute("INSERT OR IGNORE INTO notifications(event_key,created_at,text) VALUES(?,?,?)",
                   (key, stamp(now), text))
        notification = db.execute("SELECT id FROM notifications WHERE event_key=?", (key,)).fetchone()[0]
        db.executemany("INSERT OR IGNORE INTO deliveries(notification_id,chat_id) VALUES(?,?)",
                       [(notification, chat) for chat in recipients])

    async def enqueue(self, key, text, recipients, now):
        def save():
            with self._connection:
                self._enqueue(key, text, recipients, now)
        await self._run(save)

    async def record(self, event: Transition, messages, recipients):
        def save():
            db = self._connection
            with db:
                if db.execute("SELECT 1 FROM transitions WHERE event_id=?", (event.event_id,)).fetchone():
                    return False
                db.execute("INSERT INTO transitions VALUES(?,?,?,?,?,?,?,?,?)", (
                    event.event_id, event.previous, event.state, stamp(event.effective_at),
                    stamp(event.confirmed_at), stamp(event.last_packet_at) if event.last_packet_at else None,
                    stamp(event.first_packet_at) if event.first_packet_at else None,
                    event.reason, int(event.boundary_known)))
                current = db.execute("SELECT * FROM periods WHERE end IS NULL").fetchone()
                # Small wall-clock corrections cannot create negative/overlapping periods.
                boundary = max(current["start"], stamp(event.effective_at))
                db.execute("UPDATE periods SET end=? WHERE id=?", (boundary, current["id"]))
                outage = db.execute("SELECT id FROM outages WHERE end IS NULL").fetchone()
                outage_id = outage[0] if outage else None
                if event.state == State.OFF and outage_id is None:
                    cursor = db.execute("INSERT INTO outages(start,start_known,uncertain) VALUES(?,?,?)",
                                        (boundary, int(event.boundary_known), int(not event.boundary_known)))
                    outage_id = cursor.lastrowid
                if event.state == State.UNKNOWN and outage_id:
                    db.execute("UPDATE outages SET uncertain=1 WHERE id=?", (outage_id,))
                if event.state == State.ON and outage_id:
                    db.execute("UPDATE outages SET end=? WHERE id=?", (boundary, outage_id))
                db.execute("INSERT INTO periods(state,start,outage_id) VALUES(?,?,?)",
                           (event.state, boundary, outage_id if event.state == State.OFF else None))
                self._set("current_state", event.state)
                self._set("heartbeat", stamp(event.confirmed_at))
                for index, message in enumerate(messages):
                    self._enqueue(f"{event.event_id}:{index}", message, recipients, event.confirmed_at)
            return True
        return await self._run(save)

    async def heartbeat(self, now):
        def save():
            with self._connection:
                self._set("heartbeat", stamp(now))
        await self._run(save)

    async def get_meta(self, key, default=None):
        result = await self._run(self._get, key)
        return result if result is not None else default

    async def set_meta(self, key, value):
        def save():
            with self._connection:
                self._set(key, str(value))
        await self._run(save)

    async def pending(self, now_timestamp):
        """Only each recipient's oldest pending message is eligible."""
        def fetch():
            return [dict(row) for row in self._connection.execute(
                "SELECT d.*,n.text FROM deliveries d JOIN notifications n ON n.id=d.notification_id "
                "WHERE d.delivered_at IS NULL AND d.next_attempt<=? AND NOT EXISTS ("
                "SELECT 1 FROM deliveries older WHERE older.chat_id=d.chat_id "
                "AND older.delivered_at IS NULL AND older.notification_id<d.notification_id) "
                "ORDER BY d.notification_id,d.chat_id", (now_timestamp,))]
        return await self._run(fetch)

    async def delivered(self, notification_id, chat_id, now):
        def save():
            with self._connection:
                self._connection.execute("UPDATE deliveries SET delivered_at=?,last_error=NULL "
                                         "WHERE notification_id=? AND chat_id=?",
                                         (stamp(now), notification_id, chat_id))
        await self._run(save)

    async def retry(self, notification_id, chat_id, next_attempt, error):
        def save():
            with self._connection:
                self._connection.execute("UPDATE deliveries SET attempts=attempts+1,next_attempt=?,last_error=? "
                                         "WHERE notification_id=? AND chat_id=?",
                                         (next_attempt, error, notification_id, chat_id))
        await self._run(save)

    async def queue_size(self):
        return await self._run(lambda: self._connection.execute(
            "SELECT count(*) FROM deliveries WHERE delivered_at IS NULL").fetchone()[0])

    async def history(self, limit=10):
        return await self._run(lambda: [dict(r) for r in self._connection.execute(
            "SELECT * FROM outages ORDER BY id DESC LIMIT ?", (limit,))])

    async def statistics(self, start: datetime, end: datetime, now: datetime):
        lo, hi = stamp(start), stamp(min(end, now))
        def calculate():
            rows = self._connection.execute(
                "SELECT * FROM periods WHERE start<? AND (end IS NULL OR end>?) ORDER BY start", (hi, lo))
            totals = {state.value: 0.0 for state in State}
            outage_ids = set()
            observed_off = 0.0
            longest = 0.0
            previous_outage = None
            for row in rows:
                seconds = max(0.0, (parse(min(row["end"] or hi, hi)) - parse(max(row["start"], lo))).total_seconds())
                totals[row["state"]] += seconds
                if row["state"] == State.OFF and seconds:
                    outage_ids.add(row["outage_id"])
                    observed_off = observed_off + seconds if previous_outage == row["outage_id"] else seconds
                    longest = max(longest, observed_off)
                    previous_outage = row["outage_id"]
                else:
                    observed_off, previous_outage = 0.0, None
            # Full duration of reliable completed outages ending in this calendar period.
            completed = self._connection.execute(
                "SELECT start,end FROM outages WHERE end>? AND end<=? AND uncertain=0 AND start_known=1",
                (lo, hi)).fetchall()
            durations = [(parse(r["end"]) - parse(r["start"])).total_seconds() for r in completed]
            return {**totals, "count": len(outage_ids), "longest": longest,
                    "average": sum(durations) / len(durations) if durations else None,
                    "completed": len(durations)}
        return await self._run(calculate)

    async def close(self):
        if self._connection:
            await self._run(self._connection.close)
            self._connection = None
