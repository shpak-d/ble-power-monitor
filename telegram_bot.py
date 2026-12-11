"""Small async Telegram Bot API client, commands and durable outbox worker."""
from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone

import httpx

from ble_monitor import wait_or_stop
from database import parse
from power_monitor import State

log = logging.getLogger(__name__)
NAMES = {State.ON: "🟢 Електроенергія присутня", State.OFF: "🔴 Електроенергія відсутня",
         State.UNKNOWN: "⚪ Стан електропостачання невідомий"}
MENU = {"inline_keyboard": [
    [{"text": "Поточний стан", "callback_data": "status"}],
    [{"text": "Сьогодні", "callback_data": "today"}, {"text": "Тиждень", "callback_data": "week"},
     {"text": "Місяць", "callback_data": "month"}],
    [{"text": "Історія", "callback_data": "history"}]]}
HELP = ("/start — привітання та меню\n/help — команди\n/status — поточний стан\n"
        "/today — сьогодні\n/week — календарний тиждень\n/month — поточний місяць\n"
        "/history — останні 10 відключень\n/debug — діагностика (адміністратор)")


def duration(seconds):
    if seconds is None:
        return "невідомо"
    seconds = max(0, int(seconds))
    hours, rest = divmod(seconds, 3600)
    minutes, seconds = divmod(rest, 60)
    return f"{hours} год {minutes} хв {seconds} с"


def local_time(value, zone):
    return value.astimezone(zone).strftime("%d.%m.%Y %H:%M:%S") if value else "невідомо"


def transition_messages(event, zone, *, hybrid=False):
    if event.state == State.UNKNOWN:
        return ["⚠️ Стан електропостачання невідомий: помилка каналів моніторингу."] if hybrid and event.reason == "monitor_error" else []
    if event.reason == "observation":
        return [f"ℹ️ Поточний визначений стан\n\n{NAMES[event.state]}\n"
                f"Спостереження з: {local_time(event.effective_at, zone)}\n"
                "Час початку та попередня тривалість невідомі."]
    if event.state == State.OFF:
        return [f"🔴 Електроенергія відсутня\n\n🕒 Відключено: ~{local_time(event.effective_at, zone)}\n"
                f"⏱ Світло було: {duration(event.previous_seconds)}\n\n" +
                ("" if hybrid else "Оцінка за BLE: можливі несправність маячка або радіоперешкоди.")]
    return [f"🟢 Електроенергію відновлено\n\n🕒 Відновлено: ~{local_time(event.effective_at, zone)}\n"
            f"⏱ Світла не було: {duration(event.previous_seconds)}"]


def period_bounds(kind, now, zone):
    local = now.astimezone(zone)
    start = local.replace(hour=0, minute=0, second=0, microsecond=0)
    if kind == "week":
        start -= timedelta(days=start.weekday())
        end = start + timedelta(days=7)
    elif kind == "month":
        start = start.replace(day=1)
        end = (start.replace(year=start.year+1, month=1) if start.month == 12
               else start.replace(month=start.month+1))
    else:
        end = start + timedelta(days=1)
    return start.astimezone(timezone.utc), end.astimezone(timezone.utc)


class TelegramError(Exception):
    def __init__(self, code=0, retry_after=None):
        self.code, self.retry_after = code, retry_after
        super().__init__(f"Telegram API error {code}")


class TelegramAPI:
    def __init__(self, token):
        self._token = token
        # Keep polling independent of notification timeouts/connections.
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(40, connect=10))

    async def call(self, method, payload):
        try:
            response = await self.client.post(f"https://api.telegram.org/bot{self._token}/{method}", json=payload)
            data = response.json()
        except (httpx.HTTPError, ValueError):
            # HTTPX exceptions may contain the request URL with the bot token.
            raise TelegramError() from None
        if not isinstance(data, dict):
            raise TelegramError(response.status_code)
        if response.status_code >= 400 or not data.get("ok"):
            retry = data.get("parameters", {}).get("retry_after")
            raise TelegramError(data.get("error_code", response.status_code), retry)
        return data.get("result")

    async def send(self, chat_id, text):
        await self.call("sendMessage", {"chat_id": chat_id, "text": text, "reply_markup": MENU})

    async def close(self):
        await self.client.aclose()


class DryRunAPI:
    """TEST_MODE has no network path, even if a real token is configured."""
    async def send(self, chat_id, text):
        log.info("TEST notification for %s: %s", chat_id, text)

    async def close(self):
        pass


class Outbox:
    def __init__(self, db, api, retry_max=300):
        self.db, self.api, self.retry_max = db, api, retry_max

    async def step(self, now=None):
        now = now or datetime.now(timezone.utc)
        for item in await self.db.pending(now.timestamp()):
            try:
                await self.api.send(item["chat_id"], item["text"])
            except TelegramError as error:
                backoff = min(self.retry_max, 2 ** min(item["attempts"]+1, 16))
                delay = max(backoff, float(error.retry_after or 0), 1)
                await self.db.retry(item["notification_id"], item["chat_id"],
                                    now.timestamp() + delay, f"telegram:{error.code}")
                if error.code == 429:
                    # Bot-wide flood control: persist and stop this batch too.
                    return delay
            else:
                await self.db.delivered(item["notification_id"], item["chat_id"], datetime.now(timezone.utc))
        return 0

    async def run(self, stop):
        while not stop.is_set():
            delay = await self.step()
            await wait_or_stop(stop, max(1, delay))


class TelegramBot:
    def __init__(self, config, db, monitor, diagnostics, started_mono, api):
        self.config, self.db, self.monitor = config, db, monitor
        self.diagnostics, self.started = diagnostics, started_mono
        self.api = api

    async def command(self, command, chat_id, user_id, now=None, mono=None):
        if chat_id not in self.config.recipients:
            return None
        now, mono = now or datetime.now(timezone.utc), time.monotonic() if mono is None else mono
        if command == "debug" and (chat_id != self.config.admin_chat_id or user_id != self.config.admin_chat_id):
            return "Діагностика доступна лише адміністратору."
        if command == "start":
            return "Вітаю! Це окремий тестовий BLE-монітор електропостачання.\n\n" + HELP
        if command == "help":
            return HELP
        if command == "status":
            m = self.monitor
            return (f"{NAMES[m.state]}\nТривалість: {duration(m.duration(mono))}\n"
                    f"Спостерігається з: {local_time(m.since, self.config.zone)}\n"
                    f"Підтверджено: {local_time(m.confirmed_at, self.config.zone)}\n" +
                    ("ON/OFF визначаються за Wi-Fi + BLE; час переходів приблизний." if hasattr(m, "debug_text") else "ON/OFF визначаються за BLE; час переходів приблизний."))
        if command in ("today", "week", "month"):
            start, end = period_bounds(command, now, self.config.zone)
            stats = await self.db.statistics(start, end, now)
            title = {"today": "Сьогодні", "week": "Поточний календарний тиждень", "month": "Поточний місяць"}[command]
            return (f"📊 {title}\nВідключень зі спостереженням у періоді: {stats['count']}\n"
                    f"Світло було: {duration(stats['ON'])}\nСвітла не було: {duration(stats['OFF'])}\n"
                    f"Стан невідомий: {duration(stats['UNKNOWN'])}\n"
                    f"Найдовше безперервне відключення в періоді: {duration(stats['longest'])}\n"
                    f"Середня тривалість завершених: {duration(stats['average'])}\n"
                    "Середнє — повні відключення, завершені в періоді, без прогалин UNKNOWN.\n"
                    "Час до першого запуску сервісу не охоплено статистикою.")
        if command == "history":
            history = await self.db.history()
            if not history:
                return "Зафіксованих відключень ще немає."
            lines = ["📜 Останні 10 відключень"]
            for row in history:
                onset = ("~" if row["start_known"] else "початок невідомий; помічено ") + local_time(parse(row["start"]), self.config.zone)
                end = "~" + local_time(parse(row["end"]), self.config.zone) if row["end"] else "триває / завершення ще не визначено"
                note = " (містить невідомий час)" if row["uncertain"] else ""
                lines.append(f"{onset} → {end}{note}")
            return "\n\n".join(lines)
        if command == "debug":
            d = self.diagnostics.snapshot(mono)
            rssi = lambda value: "невідомо" if value is None else f"{value:.1f} dBm"
            return (f"🔧 BLE діагностика\nСтан: {self.monitor.state}\nАдаптер: {d['adapter']}\n"
                    f"Сканер: {d['scanner']}\nОстанній пакет: {local_time(d['last_at'], self.config.zone)}\n"
                    f"Час від пакета: {duration(d['age'])}\nОстанній RSSI: {rssi(d['rssi'])}\n"
                    f"RSSI за годину min/max/avg: {rssi(d['min'])} / {rssi(d['max'])} / {rssi(d['average'])}\n"
                    f"Пакетів за хвилину: {d['minute_count']}\nМаксимальна пауза за годину: {d['max_gap']:.1f} с\n"
                    f"Помилок сканування: {d['errors']}\nУ черзі доставок: {await self.db.queue_size()}\n"
                    f"Час роботи: {duration(mono-self.started)}\nMAC маячка: {d['mac'] or 'невідомо'}\n"
                    f"Очікуваний MAC (діагностика): {self.config.beacon_mac}\n"
                    "RSSI-буфер: останні 20000 пакетів, не більше години.") + (self.monitor.debug_text(mono) if hasattr(self.monitor, "debug_text") else "")
        return "Невідома команда. /help"

    async def handle_update(self, update):
        callback = update.get("callback_query")
        message = callback.get("message", {}) if callback else update.get("message", {})
        chat = message.get("chat", {})
        chat_id = chat.get("id")
        if chat_id not in self.config.recipients:
            return  # No data and no response to unauthorized chats.
        user_id = (callback or message).get("from", {}).get("id")
        if callback:
            command = callback.get("data", "")
            if command not in ("status", "today", "week", "month", "history"):
                return
        else:
            text = message.get("text", "")
            if not text.startswith("/"):
                return
            command = text.split()[0][1:].split("@", 1)[0].lower()
        result = await self.command(command, chat_id, user_id)
        if result:
            await self.db.enqueue(f"update:{update['update_id']}", result, (chat_id,), datetime.now(timezone.utc))
        if callback:
            try:
                await self.api.call("answerCallbackQuery", {"callback_query_id": callback["id"]})
            except TelegramError:
                pass  # The useful response is already durable.

    async def poll(self, stop):
        offset = int(await self.db.get_meta("telegram_offset", "0"))
        delay = 1.0
        while not stop.is_set():
            try:
                updates = await self.api.call("getUpdates", {"offset": offset, "timeout": 25,
                    "allowed_updates": ["message", "callback_query"]})
                for update in updates:
                    await self.handle_update(update)
                    offset = update["update_id"] + 1
                    await self.db.set_meta("telegram_offset", offset)
                delay = 1
            except TelegramError as error:
                wait = max(delay, float(error.retry_after or 0))
                log.warning("Telegram polling unavailable (code=%s)", error.code)
                await wait_or_stop(stop, wait)
                delay = min(delay*2, self.config.telegram_retry_max)
