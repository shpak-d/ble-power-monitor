import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import httpx

from ble_monitor import Diagnostics
from config import Config
from database import Database
from power_monitor import PowerMonitor, State, Transition
from telegram_bot import (DryRunAPI, Outbox, TelegramAPI, TelegramBot, TelegramError,
                          period_bounds, transition_messages)

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class TelegramTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Database(str(Path(self.temp.name)/"test.sqlite3"))
        await self.db.open(NOW)
        self.config = replace(Config(), admin_chat_id=101, user_chat_id=202)
        self.api = AsyncMock()
        self.bot = TelegramBot(self.config, self.db, PowerMonitor(), Diagnostics(), 0, self.api)

    async def asyncTearDown(self):
        await self.db.close()
        self.temp.cleanup()

    async def test_unauthorized_command_and_callback(self):
        self.assertIsNone(await self.bot.command("status", 123, 123))
        for update in ({"update_id": 1, "message": {"chat":{"id":123}, "text":"/status"}},
                       {"update_id": 2, "callback_query": {"id":"x", "data":"status", "message":{"chat":{"id":123}}}}):
            await self.bot.handle_update(update)
        self.assertEqual(await self.db.queue_size(), 0)
        self.api.call.assert_not_called()

    async def test_debug_only_admin_and_sender(self):
        for chat, user in ((202,202), (101,202)):
            self.assertIn("лише адміністратору", await self.bot.command("debug", chat, user))
        response = await self.bot.command("debug", 101, 101, NOW, 10)
        self.assertIn("RSSI", response)
        self.assertIn("Помилок сканування", response)

    async def test_all_commands_work(self):
        for command in ("start","help","status","today","week","month","history","debug"):
            self.assertTrue(await self.bot.command(command, 101, 101, NOW, 100))

    async def test_command_update_is_idempotent(self):
        update = {"update_id":123, "message":{"chat":{"id":202}, "from":{"id":202}, "text":"/status"}}
        await self.bot.handle_update(update)
        await self.bot.handle_update(update)
        self.assertEqual(await self.db.queue_size(), 1)

    async def test_inline_menu_callback(self):
        await self.bot.handle_update({"update_id":1,"callback_query":{"id":"a","data":"today",
            "from":{"id":202},"message":{"chat":{"id":202}}}})
        self.assertEqual(await self.db.queue_size(), 1)
        self.api.call.assert_awaited_once_with("answerCallbackQuery", {"callback_query_id":"a"})

    async def test_telegram_unavailable_then_retry(self):
        await self.db.enqueue("a", "first", (1,), NOW)
        await self.db.enqueue("b", "second", (1,), NOW)
        self.api.send.side_effect = [TelegramError(), None, None]
        worker = Outbox(self.db, self.api)
        await worker.step(NOW)
        self.assertEqual(await self.db.queue_size(), 2)
        await worker.step(NOW+timedelta(seconds=1))
        self.assertEqual(self.api.send.await_count, 1)  # No hot loop.
        await worker.step(NOW+timedelta(seconds=2))
        await worker.step(NOW+timedelta(seconds=3))
        self.assertEqual(await self.db.queue_size(), 0)
        self.assertEqual([c.args[1] for c in self.api.send.await_args_list], ["first","first","second"])

    async def test_delivery_state_independent_per_recipient(self):
        await self.db.enqueue("a", "first", (1,2), NOW)
        self.api.send.side_effect = [TelegramError(), None]
        await Outbox(self.db,self.api).step(NOW)
        self.assertEqual(await self.db.queue_size(), 1)
        pending = await self.db.pending(NOW.timestamp()+10)
        self.assertEqual(pending[0]["chat_id"], 1)

    async def test_second_recipient_progresses_while_first_is_offline(self):
        for key in ("first","second"):
            await self.db.enqueue(key,key,(101,202),NOW)
        successful = []
        offline = True
        async def send(chat, text):
            if chat == 101 and offline:
                raise TelegramError()
            successful.append((chat,text))
        self.api.send.side_effect = send
        worker = Outbox(self.db,self.api)
        await worker.step(NOW)
        await worker.step(NOW+timedelta(seconds=1))
        self.assertEqual(successful, [(202,"first"),(202,"second")])
        self.assertEqual(await self.db.queue_size(), 2)
        offline = False
        await worker.step(NOW+timedelta(seconds=2))
        await worker.step(NOW+timedelta(seconds=3))
        self.assertEqual(successful[-2:], [(101,"first"),(101,"second")])
        self.assertEqual(await self.db.queue_size(), 0)

    async def test_429_retry_after_and_global_pause(self):
        await self.db.enqueue("a", "first", (1,2), NOW)
        self.api.send.side_effect = TelegramError(429, 37)
        self.assertEqual(await Outbox(self.db,self.api).step(NOW), 37)
        self.assertEqual(self.api.send.await_count, 1)
        self.assertEqual(await self.db.queue_size(), 2)

    async def test_dryrun_sends_without_http(self):
        await DryRunAPI().send(1, "test")

    async def test_api_429_and_token_not_in_error(self):
        api = TelegramAPI("123:SECRET")
        await api.client.aclose()
        api.client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(429,
            json={"ok":False,"error_code":429,"parameters":{"retry_after":7}})))
        try:
            with self.assertRaises(TelegramError) as caught:
                await api.send(1, "text")
            self.assertEqual(caught.exception.retry_after, 7)
            self.assertNotIn("SECRET", str(caught.exception))
        finally:
            await api.close()

    async def test_network_exception_redacts_token(self):
        api = TelegramAPI("123:SECRET")
        await api.client.aclose()
        def fail(request):
            raise httpx.ConnectError(str(request.url), request=request)
        api.client = httpx.AsyncClient(transport=httpx.MockTransport(fail))
        try:
            with self.assertRaises(TelegramError) as caught:
                await api.send(1, "text")
            self.assertNotIn("SECRET", str(caught.exception))
            self.assertIsNone(caught.exception.__cause__)
        finally:
            await api.close()


class FormattingTests(unittest.TestCase):
    def test_initial_detection_is_not_restoration(self):
        event = Transition("id", State.UNKNOWN, State.ON, NOW, NOW, NOW, NOW, "observation", False, None)
        text = transition_messages(event, ZoneInfo("Europe/Kyiv"))[0]
        self.assertIn("Поточний визначений стан", text)
        self.assertNotIn("Електроенергію відновлено", text)
        self.assertIn("невідомі", text)

    def test_month_and_year_boundary(self):
        zone = ZoneInfo("Europe/Kyiv")
        start, end = period_bounds("month", datetime(2026,12,30,tzinfo=timezone.utc), zone)
        self.assertEqual(start.astimezone(zone).day, 1)
        self.assertEqual(end.astimezone(zone).year, 2027)
        self.assertEqual(end.astimezone(zone).month, 1)

    def test_dst_calendar_days(self):
        zone = ZoneInfo("Europe/Kyiv")
        for date, hours in ((datetime(2026,3,29,12,tzinfo=timezone.utc),23),
                            (datetime(2026,10,25,12,tzinfo=timezone.utc),25)):
            start,end = period_bounds("today", date, zone)
            self.assertEqual((end-start).total_seconds(), hours*3600)
