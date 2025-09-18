#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
WB Slots Bot — refactored for local macOS dev
---------------------------------------------
Что изменено:
- Токены читаются из .env (без хардкода)
- TLS-проверка включена (никаких костылей с отключением)
- Данные берём из официальных эндпоинтов WB Supplies API:
    * GET /api/v1/warehouses — справочник складов
    * GET /api/v1/acceptance/coefficients — календарь приёмки по дням
  Слот = день, где allowUnload == true и coefficient in {0,1} (0 — бесплатно, 1 — платно)
- Конвертация времени к московскому времени. Если тайзона «Europe/Moscow» недоступна
  (например, в песочнице без tzdata), автоматически используем фиксированную зону UTC+03:00.
- Уважение rate limit: читаем 429/Retry-After, экспоненциальный бэк-офф с джиттером
- Интервалы опроса разнесены: склады редко, календарь чаще
- Парсинг в Telegram: HTML включён глобально
- Простая персистентность на SQLite: подписки, настройки, дедуп уведомлений

Команды в TG:
/start — зарегистрировать пользователя
/warehouses — показать активные склады (первые 20)
/sub <id> — подписаться на склад по ID
/unsub <id> — отписаться
/list — мои подписки
/free_only on|off — учитывать только бесплатные дни (coef=0)
/monitor_on — включить мониторинг
/monitor_off — выключить мониторинг
/status — показать состояние

Запуск:
1) Создайте файл .env или data.env рядом со скриптом (без кавычек и пробелов вокруг =):
   TG_BOT_TOKEN=123:abc...
   WB_SUPPLIES_TOKEN=... (категория Supplies)
   # Можно назвать иначе и указать ENV_FILE=/путь/к/файлу
2) Установите зависимости:
   python3 -m venv .venv && source .venv/bin/activate
   pip install -U aiogram aiohttp python-dotenv
3) Запуск бота:
   python wb_bot_refactored.py

Самотесты:
- Запустите с ключом --selftest, чтобы выполнить быстрые проверки без сети:
   python wb_bot_refactored.py --selftest
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import random
import sqlite3
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from aiohttp import ClientResponse
from dotenv import load_dotenv

# Попробуем импортировать поддержку тайзон
try:
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError  # Python 3.9+
except Exception:  # на всякий
    ZoneInfo = None
    ZoneInfoNotFoundError = Exception

# Попробуем импортировать aiogram. Для --selftest он не обязателен, но для бота нужен.
try:
    from aiogram import Bot, Dispatcher
    from aiogram.enums import ParseMode
    from aiogram.filters import Command, CommandStart
    from aiogram.types import Message
except Exception as _aiogram_import_error:  # noqa: N816
    Bot = Dispatcher = ParseMode = Command = CommandStart = Message = None  # типы-заглушки

# =======================
# Конфигурация, логирование и тайзона
# =======================
APP_NAME = "wb-bot"

# Логирование — раньше, чтобы можно было логировать фоллбек тайзоны
HOME = Path.home()
LOG_PATH = HOME / "Library" / "Logs" / f"{APP_NAME}.log"
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
logger = logging.getLogger(APP_NAME)
logger.setLevel(logging.INFO)
fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
fh = logging.FileHandler(LOG_PATH, encoding="utf-8")
fh.setFormatter(fmt)
ch = logging.StreamHandler()
ch.setFormatter(fmt)
logger.addHandler(fh)
logger.addHandler(ch)

# Файлы и каталоги под macOS (и кросс-платформенно)
DATA_DIR = HOME / "Library" / "Application Support" / "WB Bot"
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "wb_bot.db"

# чтение переменных окружения из файла (можно назвать .env или data.env)
ENV_FILE = os.getenv("ENV_FILE")
if ENV_FILE:
    load_dotenv(ENV_FILE)
else:
    # сначала пробуем .env, если его нет — data.env
    if not load_dotenv(".env"):
        load_dotenv("data.env")

TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN")
WB_SUPPLIES_TOKEN = os.getenv("WB_SUPPLIES_TOKEN")

# Тайзона: стараемся взять Europe/Moscow, иначе — фиксированный UTC+03:00 (MSK)
def _resolve_msk_tz():
    try:
        if ZoneInfo is not None:
            return ZoneInfo("Europe/Moscow")
    except ZoneInfoNotFoundError as e:
        logger.warning("ZoneInfo 'Europe/Moscow' not found; falling back to fixed UTC+03:00. %s", e)
    except Exception as e:
        logger.warning("ZoneInfo unavailable; falling back to fixed UTC+03:00. %s", e)
    # Фикс. тайзона: Москва сейчас постоянно UTC+3 (без переходов с 2014)
    return timezone(timedelta(hours=3), name="MSK")

MSK = _resolve_msk_tz()

# Интервалы (сек)
WAREHOUSE_REFRESH_SEC = int(os.getenv("WAREHOUSE_REFRESH_SEC", "1800"))  # 30 мин по умолчанию
COEFFICIENT_POLL_SEC = int(os.getenv("COEFFICIENT_POLL_SEC", "75"))      # ~минутный опрос
COEFFICIENT_JITTER_SEC = int(os.getenv("COEFFICIENT_JITTER_SEC", "15"))   # ±15 сек

# Ограничения вывода
MAX_WAREHOUSES_LIST = 20
MAX_DATES_PER_WAREHOUSE = 6

# =======================
# DB слой (SQLite)
# =======================
class DB:
    def __init__(self, path: Path):
        self.path = path
        self._init()

    def _init(self):
        with self.connect() as con:
            cur = con.cursor()
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    created_at TEXT NOT NULL
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS settings (
                    user_id INTEGER PRIMARY KEY,
                    free_only INTEGER DEFAULT 0,
                    monitoring INTEGER DEFAULT 0,
                    FOREIGN KEY(user_id) REFERENCES users(user_id)
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS subscriptions (
                    user_id INTEGER NOT NULL,
                    warehouse_id TEXT NOT NULL,
                    UNIQUE(user_id, warehouse_id)
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS sent_events (
                    user_id INTEGER NOT NULL,
                    event_hash TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (user_id, event_hash)
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS warehouses (
                    id TEXT PRIMARY KEY,
                    name TEXT,
                    is_active INTEGER
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT
                );
                """
            )
            con.commit()

    @contextmanager
    def connect(self):
        con = sqlite3.connect(self.path)
        try:
            yield con
        finally:
            con.close()

    # --- users / settings ---
    def ensure_user(self, user_id: int):
        now = datetime.now(timezone.utc).isoformat()
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("INSERT OR IGNORE INTO users(user_id, created_at) VALUES(?, ?)", (user_id, now))
            cur.execute("INSERT OR IGNORE INTO settings(user_id, free_only, monitoring) VALUES(?, 0, 0)", (user_id,))
            con.commit()

    def set_monitoring(self, user_id: int, on: bool):
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("UPDATE settings SET monitoring=? WHERE user_id=?", (1 if on else 0, user_id))
            con.commit()

    def set_free_only(self, user_id: int, on: bool):
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("UPDATE settings SET free_only=? WHERE user_id=?", (1 if on else 0, user_id))
            con.commit()

    def get_settings(self, user_id: int) -> Tuple[bool, bool]:
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("SELECT free_only, monitoring FROM settings WHERE user_id=?", (user_id,))
            row = cur.fetchone()
            if not row:
                return False, False
            return (row[0] == 1, row[1] == 1)

    # --- subscriptions ---
    def add_sub(self, user_id: int, wh_id: str) -> bool:
        with self.connect() as con:
            cur = con.cursor()
            try:
                cur.execute("INSERT INTO subscriptions(user_id, warehouse_id) VALUES(?, ?)", (user_id, wh_id))
                con.commit()
                return True
            except sqlite3.IntegrityError:
                return False

    def del_sub(self, user_id: int, wh_id: str) -> bool:
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("DELETE FROM subscriptions WHERE user_id=? AND warehouse_id=?", (user_id, wh_id))
            con.commit()
            return cur.rowcount > 0

    def list_subs(self, user_id: int) -> List[str]:
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("SELECT warehouse_id FROM subscriptions WHERE user_id=? ORDER BY warehouse_id", (user_id,))
            return [r[0] for r in cur.fetchall()]

    # --- sent events (dedup) ---
    def was_sent(self, user_id: int, event_hash: str) -> bool:
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("SELECT 1 FROM sent_events WHERE user_id=? AND event_hash=?", (user_id, event_hash))
            return cur.fetchone() is not None

    def mark_sent(self, user_id: int, event_hash: str):
        now = datetime.now(timezone.utc).isoformat()
        with self.connect() as con:
            cur = con.cursor()
            cur.execute(
                "INSERT OR REPLACE INTO sent_events(user_id, event_hash, created_at) VALUES(?, ?, ?)",
                (user_id, event_hash, now),
            )
            con.commit()

    # --- warehouses cache ---
    def save_warehouses(self, items: List[Dict[str, Any]]):
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("DELETE FROM warehouses")
            cur.executemany(
                "INSERT OR REPLACE INTO warehouses(id, name, is_active) VALUES(?, ?, ?)",
                [(str(x.get("ID")), x.get("name", ""), 1 if x.get("isActive", True) else 0) for x in items],
            )
            con.commit()

    def get_warehouses(self, only_active: bool = True) -> List[Dict[str, Any]]:
        with self.connect() as con:
            cur = con.cursor()
            if only_active:
                cur.execute("SELECT id, name, is_active FROM warehouses WHERE is_active=1 ORDER BY name LIMIT ?", (500,))
            else:
                cur.execute("SELECT id, name, is_active FROM warehouses ORDER BY name LIMIT ?", (500,))
            rows = cur.fetchall()
            return [{"ID": r[0], "name": r[1], "isActive": bool(r[2])} for r in rows]

    def set_meta(self, key: str, value: str):
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)", (key, value))
            con.commit()

    def get_meta(self, key: str) -> Optional[str]:
        with self.connect() as con:
            cur = con.cursor()
            cur.execute("SELECT value FROM meta WHERE key=?", (key,))
            row = cur.fetchone()
            return row[0] if row else None

# =======================
# Клиент WB Supplies API
# =======================
@dataclass
class DayEntry:
    date_msk: datetime
    allow: bool
    coef: Optional[int]
    box_type_id: Optional[int]
    box_type_name: Optional[str]

class WBClient:
    BASE = "https://supplies-api.wildberries.ru"

    def __init__(self, token: str):
        self.token = token
        self.headers = {"Authorization": token}

    async def _request(self, session: aiohttp.ClientSession, method: str, url: str, **kwargs) -> ClientResponse:
        """HTTP с ретраями и уважением 429/5xx."""
        attempt = 0
        while True:
            attempt += 1
            try:
                resp = await session.request(method, url, headers=self.headers, **kwargs)
            except aiohttp.ClientError as e:
                # сетевые ошибки — бэк-офф
                wait = min(60, (2 ** min(attempt, 6)) + random.random())
                logger.warning(f"HTTP error {e}; retry in {wait:.1f}s")
                await asyncio.sleep(wait)
                continue

            if resp.status == 429:
                ra = resp.headers.get("Retry-After")
                # WB иногда отдаёт X-RateLimit-*; уважаем Retry-After, если есть
                try:
                    wait = float(ra) if ra else min(60, (2 ** min(attempt, 6)) + random.random())
                except Exception:
                    wait = min(60, (2 ** min(attempt, 6)) + random.random())
                logger.info(f"Rate limited (429). Sleeping {wait:.1f}s")
                await asyncio.sleep(wait)
                continue

            if 500 <= resp.status < 600:
                wait = min(60, (2 ** min(attempt, 6)) + random.random())
                logger.warning(f"WB {resp.status}; retry in {wait:.1f}s")
                await asyncio.sleep(wait)
                continue

            return resp

    async def get_warehouses(self) -> List[Dict[str, Any]]:
        url = f"{self.BASE}/api/v1/warehouses"
        timeout = aiohttp.ClientTimeout(total=20)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            resp = await self._request(session, "GET", url)
            if resp.status != 200:
                text = await resp.text()
                raise RuntimeError(f"Warehouses failed: {resp.status} {text}")
            return await resp.json()

    async def get_coefficients(self) -> List[Dict[str, Any]]:
        url = f"{self.BASE}/api/v1/acceptance/coefficients"
        timeout = aiohttp.ClientTimeout(total=20)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            resp = await self._request(session, "GET", url)
            if resp.status != 200:
                text = await resp.text()
                raise RuntimeError(f"Coefficients failed: {resp.status} {text}")
            return await resp.json()

    @staticmethod
    def to_msk(iso_z: str) -> datetime:
        dt = datetime.fromisoformat(iso_z.replace("Z", "+00:00"))
        return dt.astimezone(MSK)

    async def build_calendar(self) -> Dict[str, List[DayEntry]]:
        """Возвращает: warehouse_id -> [DayEntry...], отсортированные по дате."""
        raw = await self.get_coefficients()
        cal: Dict[str, List[DayEntry]] = {}
        for it in raw:
            wh = str(it.get("warehouseID")) if it.get("warehouseID") is not None else None
            date_str = it.get("date")
            if not wh or not date_str:
                continue
            day = DayEntry(
                date_msk=self.to_msk(date_str),
                allow=bool(it.get("allowUnload")),
                coef=it.get("coefficient"),
                box_type_id=it.get("boxTypeID"),
                box_type_name=it.get("boxTypeName"),
            )
            cal.setdefault(wh, []).append(day)
        for days in cal.values():
            days.sort(key=lambda d: d.date_msk)
        return cal

# =======================
# Форматирование статусов
# =======================

def format_days_list(days: List[DayEntry], free_only: bool, any_cost: bool = False) -> Tuple[str, int]:
    """
    Возвращает (текст, count).
    Логика отбора:
      - Всегда игнорируем дни с allow == False.
      - Если any_cost=True → берём любые коэффициенты (0,1,2,3,...) при allow=True.
      - Иначе, если free_only=True → берём только coef == 0.
      - Иначе (дефолт) → берём coef in {0,1}.
    Метка цены:
      - coef == 0 → «бесплатно»
      - иначе → «платно»
    """
    shown: List[str] = []
    count = 0

    for d in days:
        if not d.allow:
            continue

        if any_cost:
            take = True
        elif free_only:
            take = (d.coef == 0)
        else:
            take = (d.coef in (0, 1))

        if not take:
            continue

        count += 1
        if len(shown) < MAX_DATES_PER_WAREHOUSE:
            price_tag = "<b>бесплатно</b>" if d.coef == 0 else "платно"
            shown.append(f"• {d.date_msk.strftime('%d.%m.%Y')} — {price_tag}")

    text = "\n".join(shown) if shown else "нет доступных дней"
    return text, count



# =======================
# Telegram-бот и мониторинг
# =======================

db: Optional[DB] = None
wb: Optional['WBClient'] = None
bot = None

def escape_html(s: str) -> str:
    return (s or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

# Кэш в памяти
WAREHOUSES_CACHE: List[Dict[str, Any]] = []
CALENDAR_CACHE: Dict[str, List[DayEntry]] = {}

async def refresh_warehouses(force: bool = False):
    """Редкий опрос справочника складов и запись в БД."""
    assert db is not None and wb is not None
    now = datetime.now(timezone.utc)
    last_raw = db.get_meta("warehouses_refreshed_at")
    should = True
    if not force and last_raw:
        try:
            last = datetime.fromisoformat(last_raw)
            if (now - last).total_seconds() < WAREHOUSE_REFRESH_SEC:
                should = False
        except Exception:
            pass
    if not should:
        return
    try:
        items = await wb.get_warehouses()
        db.save_warehouses(items)
        db.set_meta("warehouses_refreshed_at", now.isoformat())
        global WAREHOUSES_CACHE
        WAREHOUSES_CACHE = db.get_warehouses(only_active=True)
        logger.info(f"Warehouses refreshed: {len(WAREHOUSES_CACHE)} active")
    except Exception as e:
        logger.error(f"Failed to refresh warehouses: {e}")

async def refresh_calendar():
    """Частый опрос календаря; просто обновляет кэш в памяти."""
    assert wb is not None
    global CALENDAR_CACHE
    try:
        CALENDAR_CACHE = await wb.build_calendar()
        logger.info(f"Calendar refreshed: {sum(len(v) for v in CALENDAR_CACHE.values())} entries")
    except Exception as e:
        logger.error(f"Failed to refresh calendar: {e}")

async def notify_subscribers():
    assert db is not None
    # Получаем всех пользователей с мониторингом и их подписки
    with db.connect() as con:
        cur = con.cursor()
        cur.execute(
            "SELECT s.user_id, s.warehouse_id, st.free_only, st.monitoring "
            "FROM subscriptions s JOIN settings st ON s.user_id=st.user_id "
            "WHERE st.monitoring=1"
        )
        rows = cur.fetchall()

    # Группируем по пользователям
    per_user: Dict[int, List[Tuple[str, bool]]] = {}
    for user_id, wh_id, free_only, monitoring in rows:
        per_user.setdefault(int(user_id), []).append((str(wh_id), bool(free_only)))

    for user_id, subs in per_user.items():
        parts: List[str] = []
        sent_any = False
        for wh_id, free_only in subs:
            days = CALENDAR_CACHE.get(wh_id, [])
            text, count = format_days_list(days, free_only=free_only)
            # уникальный хэш события: wh_id + список первых дат + free_only
            head_dates = ",".join([d.date_msk.strftime("%Y-%m-%d") for d in days if d.allow and (d.coef in (0, 1))][:MAX_DATES_PER_WAREHOUSE])
            ev_hash = f"{wh_id}|{head_dates}|free={int(free_only)}"
            if count > 0 and not db.was_sent(user_id, ev_hash):
                wh_name = next((w["name"] for w in WAREHOUSES_CACHE if w["ID"] == wh_id), wh_id)
                parts.append(f"<b>{escape_html(wh_name)}</b> (ID {wh_id})\n{text}")
                db.mark_sent(user_id, ev_hash)
                sent_any = True

        if sent_any and parts:
            body = "\n\n".join(parts)
            try:
                assert bot is not None
                await bot.send_message(chat_id=user_id, text=body)
            except Exception as e:
                logger.warning(f"Failed to send message to {user_id}: {e}")

# =======================
# Хендлеры Telegram (если aiogram установлен)
# =======================

def register_handlers(dp):
    @dp.message(CommandStart())
    async def cmd_start(message: Message):
        assert db is not None
        db.ensure_user(message.from_user.id)
        await message.answer(
            "Привет! Я слежу за приёмкой WB и шепчу, когда появляются доступные дни.\n\n"
            "Команды:\n"
            "<code>/warehouses</code> — список складов (первые 20)\n"
            "<code>/sub &lt;id&gt;</code> — подписка на склад\n"
            "<code>/unsub &lt;id&gt;</code> — отписка\n"
            "<code>/list</code> — мои подписки\n"
            "<code>/free_only on|off</code> — учитывать только бесплатные дни\n"
            "<code>/monitor_on</code> / <code>/monitor_off</code> — мониторинг\n"
            "<code>/status</code> — состояние"
        )

    @dp.message(Command("warehouses"))
    async def cmd_warehouses(message: Message):
        await refresh_warehouses(force=False)
        items = db.get_warehouses(only_active=True)
        if not items:
            return await message.answer("Пока нет данных о складах. Попробуйте снова через минуту.")
        body = ["<b>Активные склады (первые %d):</b>" % MAX_WAREHOUSES_LIST]
        for w in items[:MAX_WAREHOUSES_LIST]:
            body.append(f"• {escape_html(w['name'])} — <code>{w['ID']}</code>")
        await message.answer("\n".join(body))

    @dp.message(Command("sub"))
    async def cmd_sub(message: Message):
        parts = (message.text or "").split()
        if len(parts) != 2:
            return await message.answer("Формат: <code>/sub &lt;warehouse_id&gt;</code>")
        wh_id = parts[1]
        db.ensure_user(message.from_user.id)
        ok = db.add_sub(message.from_user.id, wh_id)
        if ok:
            await message.answer(f"Ок, подписал на склад <code>{wh_id}</code>.")
        else:
            await message.answer("Уже подписан.")

    @dp.message(Command("unsub"))
    async def cmd_unsub(message: Message):
        parts = (message.text or "").split()
        if len(parts) != 2:
            return await message.answer("Формат: <code>/unsub &lt;warehouse_id&gt;</code>")
        wh_id = parts[1]
        ok = db.del_sub(message.from_user.id, wh_id)
        if ok:
            await message.answer("Готово, отписал.")
        else:
            await message.answer("Такой подписки не было.")

    @dp.message(Command("list"))
    async def cmd_list(message: Message):
        subs = db.list_subs(message.from_user.id)
        if not subs:
            return await message.answer("Подписок нет. Добавьте через <code>/sub &lt;id&gt;</code>.")
        names = {w["ID"]: w["name"] for w in WAREHOUSES_CACHE}
        lines = []
        for wid in subs:
            nm = names.get(wid, wid)
            lines.append(f"• {escape_html(nm)} — <code>{wid}</code>")
        await message.answer("<b>Мои подписки:</b>\n" + "\n".join(lines))

    @dp.message(Command("free_only"))
    async def cmd_free_only(message: Message):
        parts = (message.text or "").split()
        if len(parts) != 2 or parts[1] not in {"on", "off"}:
            return await message.answer("Формат: <code>/free_only on</code> или <code>/free_only off</code>")
        db.set_free_only(message.from_user.id, parts[1] == "on")
        await message.answer(f"Режим 'только бесплатные' — {parts[1]}.")

    @dp.message(Command("monitor_on"))
    async def cmd_monitor_on(message: Message):
        db.set_monitoring(message.from_user.id, True)
        await message.answer("Мониторинг включён. Я напишу, когда появятся доступные дни.")

    @dp.message(Command("monitor_off"))
    async def cmd_monitor_off(message: Message):
        db.set_monitoring(message.from_user.id, False)
        await message.answer("Мониторинг выключен.")

    @dp.message(Command("status"))
    async def cmd_status(message: Message):
        free_only, monitoring = db.get_settings(message.from_user.id)
        subs = db.list_subs(message.from_user.id)
        last_wh = db.get_meta("warehouses_refreshed_at") or "—"
        body = (
            "<b>Статус</b>\n"
            f"Мониторинг: {'включён' if monitoring else 'выключен'}\n"
            f"Только бесплатные: {'да' if free_only else 'нет'}\n"
            f"Подписок: {len(subs)}\n"
            f"Обновление складов: {escape_html(last_wh)}\n"
        )
        await message.answer(body)

# =======================
# Фоновый мониторинг
# =======================

async def monitor_loop():
    assert db is not None and wb is not None
    await refresh_warehouses(force=True)
    await refresh_calendar()

    while True:
        await refresh_warehouses(force=False)
        await refresh_calendar()

        try:
            await notify_subscribers()
        except Exception as e:
            logger.exception(f"notify_subscribers failed: {e}")

        base = COEFFICIENT_POLL_SEC
        jitter = random.uniform(-COEFFICIENT_JITTER_SEC, COEFFICIENT_JITTER_SEC)
        await asyncio.sleep(max(30, base + jitter))

# =======================
# Самотесты (unit-like) — без сети
# =======================

def run_selftest() -> int:
    print("[SELFTEST] start")

    # 1) to_msk — сдвиг должен быть +03:00
    dt = WBClient.to_msk("2025-01-01T00:00:00Z")
    assert dt.utcoffset() == timedelta(hours=3), f"Ожидали UTC+03:00, получили {dt.utcoffset()}"

    # проверка перехода даты при добавлении 3 часов
    dt2 = WBClient.to_msk("2024-12-31T22:00:00Z")
    assert dt2.day in (1, 31), "День должен быть валидным после конверсии"

    # 2) format_days_list
    base = datetime(2025, 1, 1, 12, 0, tzinfo=MSK)
    days = [
        DayEntry(base + timedelta(days=0), True, 0, None, None),  # free
        DayEntry(base + timedelta(days=1), True, 1, None, None),  # paid
        DayEntry(base + timedelta(days=2), True, 2, None, None),  # not a slot
        DayEntry(base + timedelta(days=3), False, 0, None, None),  # not allowed
    ]
    text_all, count_all = format_days_list(days, free_only=False)
    assert count_all == 2, f"Ожидали 2 слота (0 и 1), получили {count_all}\n{text_all}"
    assert "бесплатно" in text_all and "платно" in text_all, "Должны присутствовать обе отметки"

    text_free, count_free = format_days_list(days, free_only=True)
    assert count_free == 1 and "бесплатно" in text_free and "платно" not in text_free, "Фильтр free_only не сработал"

    # 3) DB — базовые операции на временном файле
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "test.db"
        test_db = DB(p)
        test_db.ensure_user(42)
        test_db.set_free_only(42, True)
        fo, mon = test_db.get_settings(42)
        assert fo is True and mon is False, "Настройки записались некорректно"
        assert test_db.add_sub(42, "123"), "Подписка не добавилась"
        assert not test_db.add_sub(42, "123"), "Дублирующая подписка должна быть отвергнута"
        subs = test_db.list_subs(42)
        assert subs == ["123"], f"Подписки не совпали: {subs}"
        test_db.mark_sent(42, "hash1")
        assert test_db.was_sent(42, "hash1"), "Дедуп не сработал"
        assert test_db.del_sub(42, "123"), "Удаление подписки не сработало"

    print("[SELFTEST] ok")
    return 0

# =======================
# Точка входа
# =======================

async def on_startup():
    # стартуем фоновый мониторинг
    asyncio.create_task(monitor_loop())

async def run_bot_async():
    global db, wb, bot

    if Bot is None:
        raise RuntimeError("aiogram не установлен. Установите зависимости и перезапустите.")

    if not TG_BOT_TOKEN or not WB_SUPPLIES_TOKEN:
        raise RuntimeError("Задайте TG_BOT_TOKEN и WB_SUPPLIES_TOKEN в .env / data.env / ENV_FILE")

    db = DB(DB_PATH)
    wb = WBClient(WB_SUPPLIES_TOKEN)
    bot = Bot(TG_BOT_TOKEN, parse_mode=ParseMode.HTML)

    dp = Dispatcher()
    register_handlers(dp)
    dp.startup.register(on_startup)

    await dp.start_polling(bot)

def main_cli() -> int:
    parser = argparse.ArgumentParser(description="WB Slots Bot")
    parser.add_argument("--selftest", action="store_true", help="run self tests and exit")
    args = parser.parse_args()

    if args.selftest:
        return run_selftest()

    try:
        # Environments like Jupyter already run an event loop — don't call asyncio.run there
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop and loop.is_running():
            loop.create_task(run_bot_async())
            logger.info("Detected running event loop; bot started as background task.")
            return 0
        else:
            asyncio.run(run_bot_async())
            return 0
    except (KeyboardInterrupt, SystemExit):
        logger.info("Stopped.")
        return 0

if __name__ == "__main__":
    # Avoid raising SystemExit in notebook/sandbox runners
    _exit_code = main_cli()
    # Optionally log the exit code for visibility
    logger.info("Exited with code %s", _exit_code)