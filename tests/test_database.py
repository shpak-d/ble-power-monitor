import asyncio
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from database import Database
from power_monitor import State, Transition
from telegram_bot import period_bounds

BASE = datetime(2026, 1, 4, 20, tzinfo=timezone.utc)  # Sunday, Kyiv 22:00


def event(previous, state, seconds, *, known=True, event_id=None):
    now = BASE + timedelta(seconds=seconds)
    return Transition(event_id or uuid4().hex, previous, state, now, now, None, None,
                      "signal_lost" if state == State.OFF else "signal_restored", known, None)


class DatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = str(Path(self.temp.name)/"test.sqlite3")
        self.db = Database(self.path)
        await self.db.open(BASE)

    async def asyncTearDown(self):
        await self.db.close()
        self.temp.cleanup()

    async def record(self, previous, state, seconds, **kwargs):
        value = event(previous, state, seconds, **kwargs)
        await self.db.record(value, ["повідомлення"], (1, 2))
        return value

    async def test_atomic_transition_outbox_and_idempotence(self):
        value = await self.record(State.UNKNOWN, State.ON, 1)
        self.assertFalse(await self.db.record(value, ["дубль"], (1, 2)))
        self.assertEqual(await self.db.queue_size(), 2)
        self.assertEqual(await self.db.get_meta("current_state"), "ON")

    async def test_restart_during_outage_no_duplicate_episode(self):
        await self.record(State.UNKNOWN, State.ON, 1, known=False)
        await self.record(State.ON, State.OFF, 10)
        await self.db.heartbeat(BASE+timedelta(seconds=20))
        await self.db.close()
        self.db = Database(self.path)
        self.assertEqual(await self.db.open(BASE+timedelta(seconds=100)), "OFF")
        self.assertEqual(await self.db.get_meta("current_state"), "UNKNOWN")
        await self.record(State.UNKNOWN, State.OFF, 160, known=False)
        self.assertEqual(len(await self.db.history()), 1)
        await self.record(State.OFF, State.ON, 200)
        stats = await self.db.statistics(BASE, BASE+timedelta(seconds=300), BASE+timedelta(seconds=300))
        self.assertEqual(stats["OFF"], 50)  # 10..20 and 160..200; no downtime attribution.
        self.assertEqual(stats["UNKNOWN"], 141)
        self.assertIsNone(stats["average"])
        self.assertEqual(stats["count"], 1)
        self.assertEqual(stats["longest"], 40)
        self.assertEqual((await self.db.history())[0]["uncertain"], 1)

    async def test_unknown_excluded_from_on_off(self):
        await self.record(State.UNKNOWN, State.ON, 10)
        await self.record(State.ON, State.UNKNOWN, 20)
        await self.record(State.UNKNOWN, State.OFF, 40, known=False)
        stats = await self.db.statistics(BASE, BASE+timedelta(seconds=60), BASE+timedelta(seconds=60))
        self.assertEqual((stats["ON"], stats["OFF"], stats["UNKNOWN"]), (10, 20, 30))

    async def test_outage_crosses_midnight_and_week(self):
        await self.record(State.UNKNOWN, State.ON, 0)
        await self.record(State.ON, State.OFF, 3600)  # Sunday 23:00 Kyiv
        await self.record(State.OFF, State.ON, 10800)  # Monday 01:00 Kyiv
        from zoneinfo import ZoneInfo
        now = BASE + timedelta(seconds=14400)
        for kind in ("today", "week"):
            start, end = period_bounds(kind, now, ZoneInfo("Europe/Kyiv"))
            stats = await self.db.statistics(start, end, now)
            self.assertEqual(stats["OFF"], 3600)
            self.assertEqual(stats["count"], 1)
            self.assertEqual(stats["longest"], 3600)
            self.assertEqual(stats["average"], 7200)  # Full completed outage.
        stats = await self.db.statistics(BASE, BASE+timedelta(seconds=7200), now)
        self.assertEqual(stats["OFF"], 3600)
        self.assertIsNone(stats["average"])

    async def test_longest_and_average(self):
        await self.record(State.UNKNOWN, State.ON, 0)
        await self.record(State.ON, State.OFF, 10)
        await self.record(State.OFF, State.ON, 30)
        await self.record(State.ON, State.OFF, 40)
        await self.record(State.OFF, State.ON, 100)
        stats = await self.db.statistics(BASE, BASE+timedelta(seconds=120), BASE+timedelta(seconds=120))
        self.assertEqual(stats["count"], 2)
        self.assertEqual(stats["longest"], 60)
        self.assertEqual(stats["average"], 40)

    async def test_month_boundary_clips_off_time(self):
        from zoneinfo import ZoneInfo
        zone = ZoneInfo("Europe/Kyiv")
        midnight = datetime(2026,2,1,tzinfo=zone).astimezone(timezone.utc)
        start = (midnight - BASE).total_seconds() - 3600
        await self.record(State.UNKNOWN, State.ON, 0)
        await self.record(State.ON, State.OFF, start)
        await self.record(State.OFF, State.ON, start+7200)
        now = midnight+timedelta(hours=2)
        lo, hi = period_bounds("month", now, zone)
        stats = await self.db.statistics(lo, hi, now)
        self.assertEqual(stats["OFF"], 3600)
        self.assertEqual(stats["count"], 1)
        self.assertEqual(stats["average"], 7200)

    async def test_transaction_rolls_back_transition_if_outbox_fails(self):
        from unittest.mock import patch
        with patch.object(self.db,"_enqueue",side_effect=OSError("storage failed")):
            with self.assertRaises(OSError):
                await self.record(State.UNKNOWN, State.OFF, 1)
        self.assertEqual(await self.db.get_meta("current_state"), "UNKNOWN")
        self.assertEqual(await self.db.history(), [])
        self.assertEqual(await self.db.queue_size(), 0)

    async def test_pending_head_of_line_per_recipient(self):
        await self.db.enqueue("a", "a", (1, 2), BASE)
        await self.db.enqueue("b", "b", (1, 2), BASE)
        pending = await self.db.pending(BASE.timestamp())
        self.assertEqual(len(pending), 2)
        await self.db.delivered(pending[0]["notification_id"], 1, BASE)
        await self.db.retry(pending[1]["notification_id"], 2, BASE.timestamp()+100, "offline")
        pending = await self.db.pending(BASE.timestamp()+1)
        self.assertEqual([(r["chat_id"], r["text"]) for r in pending], [(1, "b")])

    async def test_queue_survives_restart(self):
        await self.db.enqueue("persist", "message", (1,), BASE)
        await self.db.close()
        self.db = Database(self.path)
        await self.db.open(BASE+timedelta(seconds=10))
        self.assertEqual(await self.db.queue_size(), 1)
        self.assertEqual((await self.db.pending(BASE.timestamp()))[0]["text"], "message")

    async def test_sql_parameterization(self):
        malicious = "'); DROP TABLE notifications; --"
        await self.db.enqueue(malicious, malicious, (1,), BASE)
        self.assertEqual((await self.db.pending(BASE.timestamp()))[0]["text"], malicious)

    async def test_database_calls_do_not_block_event_loop(self):
        import time
        blocked = asyncio.create_task(self.db._run(lambda: time.sleep(0.1)))
        marker = asyncio.Event()
        asyncio.get_running_loop().call_later(0.02, marker.set)
        await asyncio.wait_for(marker.wait(), 0.08)
        await blocked
