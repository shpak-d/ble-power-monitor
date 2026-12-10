"""Unfixed review findings, explicitly reported as expected failures.

Assertions express the desired safeguards, not the defective current behavior.
No runtime fixes are authorized. See REVIEW.md for impact and recommendations.
"""
import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from ble_monitor import BLEMonitor
from config import Config
from database import Database
from power_monitor import State, Transition
from telegram_bot import Outbox, TelegramError
from test_ble import payload

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class CachedCallbackIssues(unittest.TestCase):
    def setUp(self):
        self.received = []
        self.scanner = BLEMonitor(Config(), lambda *args: self.received.append(args), lambda *_: None)
        self.scanner._accept = True
        self.scanner.health(True)
        self.device = SimpleNamespace(address=Config().beacon_mac)
        self.cached = SimpleNamespace(manufacturer_data=payload(),rssi=-82)

    @unittest.expectedFailure
    def test_one_cached_observation_is_not_recounted(self):
        """R1: the same old observation is currently recounted after 0.3s."""
        for mono in (1,2,3):
            with patch("ble_monitor.time.monotonic",return_value=mono):
                self.scanner.detection_callback(self.device,self.cached)
        self.assertEqual(len(self.received),1)

    @unittest.expectedFailure
    def test_callback_from_previous_session_is_not_counted(self):
        """R1: a retained callback has no scanner-session identity."""
        old_callback = self.scanner.detection_callback
        self.scanner.health(False)
        self.scanner._accept = False
        self.scanner.health(True)
        self.scanner._accept = True
        with patch("ble_monitor.time.monotonic",return_value=10):
            old_callback(self.device,self.cached)
        self.assertEqual(self.received,[])


class StorageAndDeliveryIssues(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = str(Path(self.temp.name)/"review.sqlite3")
        self.db = Database(self.path)
        await self.db.open(NOW)

    async def asyncTearDown(self):
        await self.db.close()
        self.temp.cleanup()

    @unittest.expectedFailure
    async def test_restart_with_clock_rollback_has_no_negative_periods(self):
        """R3: reopen at +5s after a state starting at +10s."""
        at = NOW+timedelta(seconds=10)
        event = Transition("clock-case",State.UNKNOWN,State.ON,at,at,None,None,"observation",False,None)
        await self.db.record(event,[],())
        await self.db.heartbeat(NOW+timedelta(seconds=20))
        await self.db.close()
        self.db = Database(self.path)
        await self.db.open(NOW+timedelta(seconds=5))
        invalid = await self.db._run(lambda: self.db._connection.execute(
            "SELECT state,start,end FROM periods WHERE end<start").fetchall())
        self.assertEqual(invalid,[])

    @unittest.expectedFailure
    async def test_slow_first_recipient_does_not_block_second(self):
        """R4: delivery awaits recipient 1 before even trying recipient 2."""
        await self.db.enqueue("slow","message",(101,202),NOW)
        entered, release, second = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def send(chat,text):
            if chat == 101:
                entered.set()
                await release.wait()
            else:
                second.set()
        api = AsyncMock()
        api.send.side_effect = send
        task = asyncio.create_task(Outbox(self.db,api).step(NOW))
        try:
            await asyncio.wait_for(entered.wait(),1)
            await asyncio.sleep(0)
            self.assertTrue(second.is_set())
        finally:
            release.set()
            await asyncio.wait_for(task,1)

    @unittest.expectedFailure
    async def test_bot_wide_429_pause_survives_worker_restart(self):
        """R5: next_attempt is persisted only for the failed recipient."""
        await self.db.enqueue("flood","message",(101,202),NOW)
        api = AsyncMock()
        api.send.side_effect = [TelegramError(429,37),None]
        self.assertEqual(await Outbox(self.db,api).step(NOW),37)
        await Outbox(self.db,api).step(NOW+timedelta(seconds=1))
        self.assertEqual(api.send.await_count,1)
