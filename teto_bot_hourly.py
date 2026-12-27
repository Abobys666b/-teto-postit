# -*- coding: utf-8 -*-
"""
TETO POSTIT v2 — медиа только по message_id, ничего не скачивается на хост.
Переписано так, чтобы очередь не ебала сама себя дублями.
"""
import asyncio
import html
import json
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
)

# ============================ ЕБАНЫЙ КОНФИГ ============================
# ТОКЕН БЕРЁМ ИЗ ОКРУЖЕНИЯ, ЧТОБЫ НЕ ХРАНИТЬ КЛЮЧИ В ФАЙЛЕ КАК ДИБИЛЫ
TOKEN = os.getenv("BOT_TOKEN") or os.getenv("TOKEN") or "ВСТАВЬ_СЮДА"

CHANNEL_ID = -1002130614493
ADMIN_ID = 6936783270
VEXX_ID = 8021778299
ALL_ADMINS = {ADMIN_ID, VEXX_ID}

TZ_CHANNEL = ZoneInfo("Europe/Saratov")
TZ_MSK = ZoneInfo("Europe/Moscow")
TZ_EKB = ZoneInfo("Asia/Yekaterinburg")

DB_PATH = "bot.db"

ALBUM_WAIT = 1.8
PREVIEW_WAIT = 3.0
PUBLISH_GAP = 3
LOOP_SLEEP = 10
MAX_ALBUM = 10
CAP_LIMIT = 1024
TEXT_LIMIT = 4096

SWEEP_EVERY = 600
CLEANUP_EVERY = 86400
BACKUP_EVERY = 86400

CLEANUP_REJECTED_DAYS = 30
CLEANUP_LOGS_DAYS = 30
CLEANUP_HISTORY_DAYS = 90

REASONS = [
    ("format", "🚫 Не формат"),
    ("quality", "📉 Плохое качество"),
    ("duplicate", "👯 Дубликат"),
    ("forbidden", "⛔ Запрещённый контент"),
    ("other", "📄 Другое"),
    ("none", "🤷 Без причины"),
]
REASON_MAP = dict(REASONS)

BAN_REASONS = [
    ("spam", "📨 Спам"),
    ("ads", "💰 Реклама"),
    ("shock", "⛔ Шок-контент"),
    ("dupes", "👯 Дубликаты"),
    ("rules", "🚫 Нарушение правил"),
    ("other", "📄 Другое"),
]
BAN_REASON_MAP = dict(BAN_REASONS)

MEDIA_LABEL = {
    "photo": "🖼 Фото",
    "video": "🎬 Видео",
    "animation": "🌀 Гифка",
    "album": "🗂 Альбом",
    "document": "📎 Файл",
    "other": "📦 Другое",
}

DEFAULTS = {
    "paused": False,
    "quiet_from": 0,
    "quiet_to": 7,
    "interval_min": 60,
    "place": "near",
    "grid": False,
    "grid_hours": [9, 12, 15, 18, 21],
    "low_threshold": 2,
    "low_every": 1800,
    "attribution": True,
    "signature": "",
    "dup_mode": "warn",
    "max_per_hour": 5,
    "cooldown": 20,
    "notify_publish": False,
    "notify_user_publish": False,
    "autobackup": True,
    "legacy_published": 0,
    "pub_total": 0,
    "last_low_notify": 0,
    "last_cleanup": 0,
    "last_sweep": 0,
    "last_backup": 0,
    "last_pend_notify": 0,
}

SETTINGS = dict(DEFAULTS)

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("TETO")


def esc(t):
    # ЭКРАНИРУЕМ ТЕКСТ, ЧТОБЫ HTML НЕ СЪЕБАЛСЯ
    return html.escape(str(t) if t is not None else "", quote=False)


def chunks(lst, n):
    # РЕЖЕМ СПИСОК НА КУСКИ, КАК КОЛБАСУ
    for i in range(0, len(lst), n):
        yield lst[i:i + n]


def visible_len(h):
    return len(html.unescape(re.sub(r"<[^>]+>", "", h or "")))


def split_caption(cap):
    """
    РЕЖЕМ ПОДПИСЬ ТАК, ЧТОБЫ НЕ БЫЛО ПОВТОРОВ И ОБРЕЗАННЫХ ТЕГОВ.
    ПУСТЫЕ ОГРЫЗКИ ВЫКИДЫВАЕМ НАХУЙ.
    """
    if cap is None:
        return None, None

    cap = str(cap)
    if not cap.strip():
        return None, None

    plain = html.unescape(re.sub(r"<[^>]+>", "", cap))
    if len(plain) <= CAP_LIMIT:
        return cap, None

    cut = plain.rfind(" ", 0, CAP_LIMIT + 1)
    if cut < CAP_LIMIT // 2:
        cut = CAP_LIMIT

    first = plain[:cut].rstrip()
    rest = plain[cut:].lstrip()
    return esc(first), esc(rest) if rest else None


def S(k):
    return SETTINGS.get(k, DEFAULTS.get(k))


# ============================ БД, СУКА ============================
_con = None
_lock = asyncio.Lock()


def _sync(fn):
    res = fn(_con)
    _con.commit()
    return res


async def db(fn):
    async with _lock:
        return await asyncio.to_thread(_sync, fn)


async def all_(sql, p=()):
    return await db(lambda c: c.execute(sql, p).fetchall())


async def one(sql, p=()):
    return await db(lambda c: c.execute(sql, p).fetchone())


async def ex(sql, p=()):
    return await db(lambda c: c.execute(sql, p).lastrowid)


SCHEMA = [
    """CREATE TABLE IF NOT EXISTS posts(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        slot INTEGER,
        caption TEXT,
        caption_html TEXT,
        source TEXT,
        author_id INTEGER,
        chat_id INTEGER,
        msg_ids TEXT,
        created_at INTEGER,
        media_type TEXT,
        uniq TEXT,
        status TEXT DEFAULT 'queued',
        draft_group INTEGER,
        attempts INTEGER DEFAULT 0,
        sugg_id INTEGER
    )""",
    """CREATE TABLE IF NOT EXISTS published_history(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        post_id INTEGER,
        published_at INTEGER,
        source TEXT,
        author_id INTEGER,
        media_type TEXT,
        media_count INTEGER,
        caption_short TEXT,
        caption TEXT,
        caption_html TEXT,
        chat_id INTEGER,
        msg_ids TEXT,
        uniq TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS batches(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER,
        username TEXT,
        is_anon INTEGER,
        status TEXT,
        created_at INTEGER,
        last_sent INTEGER
    )""",
    """CREATE TABLE IF NOT EXISTS sugg_posts(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        batch_id INTEGER,
        caption TEXT,
        status TEXT,
        pos INTEGER,
        chat_id INTEGER,
        msg_ids TEXT,
        reject_reason TEXT,
        reviewed_by INTEGER,
        reviewed_at INTEGER,
        created_at INTEGER,
        media_type TEXT,
        uniq TEXT,
        dup_note TEXT
    )""",
    """CREATE TABLE IF NOT EXISTS blacklist(
        user_id INTEGER PRIMARY KEY,
        username TEXT,
        reason TEXT,
        banned_by INTEGER,
        banned_at INTEGER
    )""",
    """CREATE TABLE IF NOT EXISTS audit_log(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts INTEGER,
        admin_id INTEGER,
        action TEXT,
        details TEXT
    )""",
    "CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT)",
    "CREATE INDEX IF NOT EXISTS idx_posts_slot ON posts(slot)",
    "CREATE INDEX IF NOT EXISTS idx_posts_status ON posts(status)",
    "CREATE INDEX IF NOT EXISTS idx_posts_uniq ON posts(uniq)",
    "CREATE INDEX IF NOT EXISTS idx_hist_time ON published_history(published_at)",
    "CREATE INDEX IF NOT EXISTS idx_hist_uniq ON published_history(uniq)",
    "CREATE INDEX IF NOT EXISTS idx_sugg_status ON sugg_posts(status)",
    "CREATE INDEX IF NOT EXISTS idx_sugg_batch ON sugg_posts(batch_id)",
    "CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_log(ts)",
]

OLD_TABLES = [
    ("plan.db", "posts", ["id", "slot", "caption", "source", "author_id", "chat_id", "msg_ids", "created_at", "media_type"]),
    ("plan.db", "published_history", ["id", "post_id", "published_at", "source", "author_id", "media_type", "media_count", "caption_short"]),
    ("proposed.db", "batches", ["id", "user_id", "username", "is_anon", "status", "created_at", "last_sent"]),
    ("proposed.db", "sugg_posts", ["id", "batch_id", "caption", "status", "pos", "chat_id", "msg_ids",
                                    "reject_reason", "reviewed_by", "reviewed_at", "created_at", "media_type"]),
    ("main.db", "blacklist", ["user_id", "username", "reason", "banned_by", "banned_at"]),
    ("main.db", "audit_log", ["id", "ts", "admin_id", "action", "details"]),
    ("main.db", "settings", ["key", "value"]),
]


def _import_old(con):
    # ЕСЛИ ТУТ ВАЛЯЮТСЯ СТАРЫЕ БАЗЫ, ПЕРЕНОСИМ ИХ, ЧТОБЫ НЕ ПОТЕРЯТЬ ХЛАМ
    for path, table, cols in OLD_TABLES:
        if not os.path.exists(path):
            continue

        try:
            old = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=15)
            have = {r[1] for r in old.execute(f"PRAGMA table_info({table})")}
            use = [c for c in cols if c in have]

            if use:
                rows = old.execute(f"SELECT {','.join(use)} FROM {table}").fetchall()
                con.executemany(
                    f"INSERT OR IGNORE INTO {table}({','.join(use)}) VALUES({','.join('?' * len(use))})",
                    rows
                )
                log.info("Импорт %s.%s: %s строк", path, table, len(rows))

            old.close()
        except Exception as e:
            log.warning("Импорт %s.%s пропущен: %s", path, table, e)

    con.execute("UPDATE posts SET status='queued' WHERE status IS NULL")

    for pid, cap in con.execute("SELECT id,caption FROM posts WHERE source='sugg' AND caption_html IS NULL").fetchall():
        con.execute("UPDATE posts SET caption_html=? WHERE id=?", (esc(cap or ""), pid))

    for f, key in (("stats.json", "legacy_published"), ("block.json", None)):
        if not os.path.exists(f):
            continue

        try:
            with open(f, "r", encoding="utf-8") as fh:
                data = json.load(fh)

            if key:
                con.execute(
                    "INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)",
                    (key, json.dumps(int(data.get("sent", {}).get("posts", 0))))
                )
                con.execute(
                    "INSERT OR IGNORE INTO settings(key,value) VALUES('paused',?)",
                    (json.dumps(bool(data.get("paused", False))),)
                )
            else:
                for uid, uname in data.items():
                    try:
                        con.execute(
                            "INSERT OR REPLACE INTO blacklist VALUES(?,?,?,?,?)",
                            (int(uid), str(uname), "Импорт из старого списка", 0, int(time.time()))
                        )
                    except Exception:
                        pass
        except Exception:
            pass


async def init_db():
    global _con

    def setup(c):
        for sql in SCHEMA:
            c.execute(sql)

        migrations = {
            "posts": {
                "caption_html": "TEXT",
                "source": "TEXT",
                "author_id": "INTEGER",
                "chat_id": "INTEGER",
                "msg_ids": "TEXT",
                "created_at": "INTEGER",
                "media_type": "TEXT",
                "uniq": "TEXT",
                "status": "TEXT DEFAULT 'queued'",
                "draft_group": "INTEGER",
                "attempts": "INTEGER DEFAULT 0",
                "sugg_id": "INTEGER",
            },
            "published_history": {
                "post_id": "INTEGER",
                "published_at": "INTEGER",
                "source": "TEXT",
                "author_id": "INTEGER",
                "media_type": "TEXT",
                "media_count": "INTEGER",
                "caption_short": "TEXT",
                "caption": "TEXT",
                "caption_html": "TEXT",
                "chat_id": "INTEGER",
                "msg_ids": "TEXT",
                "uniq": "TEXT",
            },
            "batches": {
                "user_id": "INTEGER",
                "username": "TEXT",
                "is_anon": "INTEGER DEFAULT 1",
                "status": "TEXT",
                "created_at": "INTEGER",
                "last_sent": "INTEGER",
            },
            "sugg_posts": {
                "batch_id": "INTEGER",
                "caption": "TEXT",
                "status": "TEXT",
                "pos": "INTEGER",
                "chat_id": "INTEGER",
                "msg_ids": "TEXT",
                "reject_reason": "TEXT",
                "reviewed_by": "INTEGER",
                "reviewed_at": "INTEGER",
                "created_at": "INTEGER",
                "media_type": "TEXT",
                "uniq": "TEXT",
                "dup_note": "TEXT",
            },
        }

        for table, columns in migrations.items():
            present = {row[1] for row in c.execute(f"PRAGMA table_info({table})")}
            for column, definition in columns.items():
                if column not in present:
                    c.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")

        # ЕСЛИ БОТ СДОХ ПОСЛЕ ОТПРАВКИ, НЕ НАДО ДАВАТЬ ЭТОМУ ПОСТУ ВТОРУЮ ЖИЗНЬ
        # И ДРАТЬ КАНАЛ ДУБЛЯМИ. ПУСТЬ ЛУЧШЕ ВИСИТ КАК НЕЯСНЫЙ, БЛЯТЬ.
        c.execute("UPDATE posts SET status='uncertain' WHERE status='publishing'")

        if not c.execute("SELECT 1 FROM settings WHERE key='migrated'").fetchone():
            _import_old(c)
            c.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('migrated','true')")

    def opener():
        global _con
        _con = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
        _con.row_factory = sqlite3.Row
        _con.execute("PRAGMA synchronous=NORMAL")
        setup(_con)
        _con.commit()

    await asyncio.to_thread(opener)

    for k, v in (await all_("SELECT key,value FROM settings")):
        try:
            SETTINGS[k] = json.loads(v)
        except Exception:
            SETTINGS[k] = v

    if "pub_total" not in SETTINGS:
        h = (await one("SELECT COUNT(*) FROM published_history"))[0]
        await set_setting("pub_total", int(h) + int(S("legacy_published") or 0))


async def set_setting(k, v):
    SETTINGS[k] = v
    await ex(
        "INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (k, json.dumps(v, ensure_ascii=False))
    )


# ============================ ВРЕМЯ / СЛОТЫ ============================
def get_tz(uid):
    if uid == VEXX_ID:
        return TZ_EKB
    if uid == ADMIN_ID:
        return TZ_CHANNEL
    return TZ_MSK


def fmt_time(ts, uid=ADMIN_ID):
    try:
        return datetime.fromtimestamp(int(ts), get_tz(uid)).strftime("%H:%M %d.%m.%Y")
    except Exception:
        return str(ts)


def is_quiet_ts(ts):
    qf, qt = int(S("quiet_from")), int(S("quiet_to"))
    if qf == qt:
        return False

    h = datetime.fromtimestamp(int(ts), TZ_CHANNEL).hour
    return (qf <= h < qt) if qf < qt else (h >= qf or h < qt)


def shift_out_of_quiet(ts):
    # ВЫНОСИМ СЛОТ ИЗ НОЧНЫХ ЧАСОВ, ЧТОБЫ БОТ НЕ ПОСТИЛ, КАК БАБУШКА В 3 НОЧИ
    ts = int(ts)
    if not is_quiet_ts(ts):
        return ts

    qt = int(S("quiet_to"))
    dt = datetime.fromtimestamp(ts, TZ_CHANNEL)
    target = dt.replace(hour=qt, minute=0, second=0, microsecond=0)

    if target <= dt:
        target += timedelta(days=1)

    return int(target.timestamp())


def grid_next(ts):
    hours = sorted({int(h) % 24 for h in (S("grid_hours") or [12])})
    dt = datetime.fromtimestamp(int(ts), TZ_CHANNEL)

    for day in range(400):
        d = dt + timedelta(days=day)
        for h in hours:
            c = int(d.replace(hour=h, minute=0, second=0, microsecond=0).timestamp())
            if c >= int(ts) and not is_quiet_ts(c):
                return c

    return int(ts)


def step_sec():
    return max(5, int(S("interval_min"))) * 60


def interval_next(ts):
    # СЛЕДУЮЩИЙ ЦЕЛЫЙ ЧАС: 07:00, 08:00, И ДАЛЕЕ ПО БОРЩУ
    dt = datetime.fromtimestamp(int(ts), TZ_CHANNEL)
    boundary = dt.replace(minute=0, second=0, microsecond=0)

    if int(boundary.timestamp()) < int(ts):
        boundary += timedelta(hours=1)

    return shift_out_of_quiet(int(boundary.timestamp()))


def next_cand(ts):
    return grid_next(ts) if S("grid") else interval_next(ts)


def day_start(offset=0):
    base = datetime.now(TZ_CHANNEL).replace(hour=0, minute=0, second=0, microsecond=0)
    return base + timedelta(days=offset)


def get_day_range(name):
    if name == "today":
        s = day_start(0)
    elif name == "tomorrow":
        s = day_start(1)
    elif name == "week":
        s = day_start(0)
        return int(s.timestamp()), int((s + timedelta(days=7)).timestamp())
    else:
        return None

    return int(s.timestamp()), int((s + timedelta(days=1)).timestamp())


async def allocate_slots(count=1, place=None):
    place = place or S("place")
    used = {r[0] for r in await all_("SELECT slot FROM posts WHERE slot IS NOT NULL")}
    step = step_sec()
    now = int(time.time())

    if S("grid"):
        base = max(used) + step if (place == "end" and used) else now + step
    else:
        base = max(used) + 1 if (place == "end" and used) else now + 1

    cand = next_cand(base)
    out = []

    for _ in range(count):
        guard = 0
        while (cand in used or cand <= now) and guard < 5000:
            cand = next_cand(cand + step)
            guard += 1

        used.add(cand)
        out.append(cand)
        cand = next_cand(cand + step)

    return out


async def find_free(ts, exclude_pid=0):
    used = {r[0] for r in await all_("SELECT slot FROM posts WHERE slot IS NOT NULL AND id<>?", (exclude_pid,))}
    cand = next_cand(int(ts))
    guard = 0

    while cand in used and guard < 5000:
        cand = next_cand(cand + step_sec())
        guard += 1

    return cand


async def reschedule_quiet_posts():
    rows = await all_("SELECT id,slot FROM posts WHERE status='queued' AND slot IS NOT NULL ORDER BY slot,id")
    used = set()
    moved = []

    for pid, slot in rows:
        if S("grid"):
            if not is_quiet_ts(slot):
                used.add(slot)
                continue
            new = next_cand(slot)
        else:
            new = next_cand(slot)

        while new in used:
            new = next_cand(new + step_sec())

        if new != slot:
            await ex("UPDATE posts SET slot=? WHERE id=?", (new, pid))
            moved.append((pid, slot, new))

        used.add(new)

    return moved


# ============================ ОБЩЕЕ ============================
bot = Bot(token=TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher(storage=MemoryStorage())
router = Router()
dp.include_router(router)


class AdminStates(StatesGroup):
    waiting_move = State()
    waiting_caption = State()
    waiting_setting = State()
    waiting_shift = State()
    waiting_ban = State()


async def safe_send(chat_id, text, kb=None):
    # ЕСЛИ НЕ ДОШЛО — НЕ ПАДАЕМ, А ТИХО ГЛОТАЕМ ЭТО ДЕРЬМО
    try:
        await bot.send_message(chat_id, text, reply_markup=kb)
        return True
    except Exception:
        return False


async def show(q, text, kb=None):
    try:
        await q.message.edit_text(text, reply_markup=kb)
    except TelegramBadRequest as e:
        if "message is not modified" in str(e):
            return

        try:
            await q.message.answer(text, reply_markup=kb)
        except Exception:
            pass


async def audit(admin_id, action, details="", notify=True):
    ts = int(time.time())
    await ex("INSERT INTO audit_log(ts,admin_id,action,details) VALUES(?,?,?,?)", (ts, admin_id, action, details))

    if not notify:
        return

    who = "🤖 Система" if not admin_id else f"👤 <code>{admin_id}</code>"
    await safe_send(ADMIN_ID, f"🧾 <b>ЛОГ</b>\n━━━━━━━━━━\n<b>{esc(action)}</b>\n{details}\n{who}\n🕒 {fmt_time(ts)}")


async def is_blocked(uid):
    return await one("SELECT 1 FROM blacklist WHERE user_id=?", (uid,)) is not None


async def block_user(uid, uname, reason, by):
    await ex("INSERT OR REPLACE INTO blacklist VALUES(?,?,?,?,?)", (uid, uname, reason, by, int(time.time())))
    await ex("DELETE FROM posts WHERE source='sugg' AND author_id=? AND status='queued'", (uid,))


async def queue_count():
    return (await one("SELECT COUNT(*) FROM posts WHERE status='queued'"))[0]


async def pending_count():
    return (await one("SELECT COUNT(*) FROM sugg_posts WHERE status='pending'"))[0]


async def failed_count():
    # СЮДА ЖЕ ЗАСОВЫВАЕМ uncertain, ПОТОМУ ЧТО ЭТО ТОЖЕ СБОЙ, БЛЯТЬ
    return (await one("SELECT COUNT(*) FROM posts WHERE status IN ('failed','uncertain')"))[0]


async def total_published():
    return int(S("pub_total") or 0)


async def published_between(a, b=None):
    if b is None:
        return (await one("SELECT COUNT(*) FROM published_history WHERE published_at>=?", (a,)))[0]
    return (await one("SELECT COUNT(*) FROM published_history WHERE published_at>=? AND published_at<?", (a, b)))[0]


async def sugg_stats():
    data = {"pending": 0, "accepted": 0, "rejected": 0, "draft": 0}

    for st, cnt in await all_("SELECT status,COUNT(*) FROM sugg_posts GROUP BY status"):
        data[st or "pending"] = cnt

    data["total"] = data["pending"] + data["accepted"] + data["rejected"]

    week = int(day_start(-6).timestamp())
    data["week_new"] = (await one("SELECT COUNT(*) FROM sugg_posts WHERE COALESCE(created_at,0)>=?", (week,)))[0]
    data["week_acc"] = (await one("SELECT COUNT(*) FROM sugg_posts WHERE status='accepted' AND COALESCE(reviewed_at,0)>=?", (week,)))[0]
    data["week_rej"] = (await one("SELECT COUNT(*) FROM sugg_posts WHERE status='rejected' AND COALESCE(reviewed_at,0)>=?", (week,)))[0]
    data["banned"] = (await one("SELECT COUNT(*) FROM blacklist"))[0]

    dec = data["accepted"] + data["rejected"]
    data["rate"] = round(data["accepted"] / dec * 100, 1) if dec else 0.0
    return data


def detect_media_type(msgs):
    if len(msgs) > 1:
        return "album"

    m = msgs[0]
    if m.photo:
        return "photo"
    if m.video:
        return "video"
    if m.animation:
        return "animation"
    if m.document:
        return "document"
    return "other"


def uniq_of(m):
    if m.photo:
        return m.photo[-1].file_unique_id

    for a in ("video", "animation", "document"):
        o = getattr(m, a, None)
        if o:
            return o.file_unique_id

    return None


FLOOD, MUTE = {}, {}


def check_flood(uid):
    # АНТИСПАМ, ЧТОБЫ ОДИН УЁБОК НЕ ЗАВАЛИЛ БОТА СООБЩЕНИЯМИ
    if uid in ALL_ADMINS:
        return False

    now = time.time()
    if MUTE.get(uid, 0) > now:
        return True

    MUTE.pop(uid, None)
    arr = [t for t in FLOOD.get(uid, []) if now - t < 2] + [now]
    FLOOD[uid] = arr

    if len(arr) >= 8:
        MUTE[uid] = now + 5
        FLOOD[uid] = []
        return True

    return False


async def can_submit(uid):
    now = int(time.time())

    cnt = (await one(
        """SELECT COUNT(*) FROM sugg_posts s JOIN batches b ON b.id=s.batch_id
           WHERE b.user_id=? AND COALESCE(s.created_at,0)>=?""",
        (uid, now - 3600)
    ))[0]

    if cnt >= int(S("max_per_hour")):
        return False, f"⏳ Лимит <b>{S('max_per_hour')}</b> заявок в час. Попробуй позже."

    last = (await one("SELECT MAX(created_at) FROM batches WHERE user_id=?", (uid,)))[0] or 0
    cd = int(S("cooldown"))

    if now - last < cd:
        return False, f"⏳ Помедленнее, подожди {cd - (now - last)} сек."

    return True, ""


async def dup_info(uniq):
    if not uniq or S("dup_mode") == "off":
        return None

    r = await one("SELECT published_at FROM published_history WHERE uniq=? ORDER BY published_at DESC LIMIT 1", (uniq,))
    if r:
        return f"👯 Уже выходил {fmt_time(r[0])}"

    r = await one("SELECT id FROM posts WHERE uniq=? AND status='queued' LIMIT 1", (uniq,))
    if r:
        return f"👯 Уже стоит в очереди (пост #{r[0]})"

    return None


def attribution(username, uid, anon):
    if not S("attribution"):
        return ""

    if anon:
        return "Предложил — Анон."

    if username:
        return f"Предложил — @{username}"

    return f'Предложил — <a href="tg://user?id={uid}">автор</a>'


def render_caption(p):
    cap = p["caption_html"]

    # ЕСЛИ caption_html ВАЩЕ НЕ ЗАДАЛИ, ЛЕПИМ ОБЫЧНУЮ ПОДПИСЬ И СИГНАТУРУ
    if cap is None:
        sig = S("signature")
        if not sig:
            return None

        base = esc(p["caption"] or "")
        cap = (base + "\n\n" if base else "") + esc(sig)
        return cap if str(cap).strip() else None

    # ЕСЛИ АДМИН СКАЗАЛ "-", ЗНАЧИТ НИКАКОЙ ПОДПИСИ, ДАЖЕ СИГНАТУРЫ
    if str(cap).strip() == "":
        return None

    return cap


# ============================ КЛАВИАТУРЫ ============================
def B(t, d):
    return InlineKeyboardButton(text=t, callback_data=d)


def reply_kb(paused):
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="🏠 Гл. Меню"), KeyboardButton(text="🗂 План")],
            [KeyboardButton(text="📊 Статистика"), KeyboardButton(text="🚫 Черный список 🚫")],
            [KeyboardButton(text="▶️ Возобновить постинг" if paused else "⏸ Пауза постинга")],
            [KeyboardButton(text="ℹ️ Помощь"), KeyboardButton(text="🔽 Скрыть клавиатуру")],
        ],
        resize_keyboard=True
    )


def user_kb():
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="📊 Мои заявки"), KeyboardButton(text="ℹ️ Правила")]],
        resize_keyboard=True
    )


async def main_kb():
    paused = S("paused")
    return InlineKeyboardMarkup(inline_keyboard=[
        [B(f"📦 Очередь · {await queue_count()}", "planf:all:0"),
         B(f"📥 На проверке · {await pending_count()}", "pend:0")],
        [B("📨 Предложенные", "hist:0"), B("📣 Опубликованные", "ph:0")],
        [B("📊 Статистика", "m:stats"), B("🧾 Журнал событий", "log:0")],
        [B("🛡 Чёрный список", "m:blacklist"),
         B(f"⚠️ Ошибки · {await failed_count()}", "fail:0")],
        [B("⚙️ Настройки", "m:settings"), B("🧹 Обслуживание", "m:cleanup")],
        [B("▶️ Запустить" if paused else "⏸ Приостановить", "m:pause"),
         B("↻ Обновить экран", "m:main")],
        [B("📄 Отчёт", "st:report"), B("💾 Резервная копия", "m:backup")],
        [B("↕️ Сдвинуть очередь", "m:shift"), B("🗑 Очистить очередь", "m:clearq")],
        [B("❔ Справка", "m:help")],
    ])


def back_kb(cb="m:main"):
    return InlineKeyboardMarkup(inline_keyboard=[[B("⬅️ Назад", cb)]])


def stats_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [B("📈 По дням", "st:days"), B("🕐 По часам", "st:hours")],
        [B("📥 Предложка", "st:sugg"), B("🏆 Топ авторов", "st:top")],
        [B("📄 HTML-отчёт", "st:report")],
        [B("⬅️ Назад", "m:main")],
    ])


def review_kb(spid, bid, multi):
    rows = [
        [B("✅ Принять", f"r:acc:{spid}"), B("⏭ В конец", f"r:accend:{spid}")],
        [B("❌ Отклонить", f"r:rej:{spid}")]
    ]

    if multi:
        rows.append([B("✅ Принять все", f"r:accall:{bid}"), B("❌ Отклонить все", f"r:rejall:{bid}")])

    rows.append([B("🚫 Забанить", f"r:ban:{bid}")])
    rows.append([B("⬅️ К ожидающим", "pend:0")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def post_kb(pid, page, flt):
    return InlineKeyboardMarkup(inline_keyboard=[
        [B("👀 Предпросмотр", f"prev:{pid}:{page}:{flt}"), B("✏️ Подпись", f"cap:{pid}:{page}:{flt}")],
        [B("🕒 Следующий слот", f"mvnext:{pid}:{page}:{flt}"), B("⏭ В конец", f"mvend:{pid}:{page}:{flt}")],
        [B("📅 Указать дату", f"mvdate:{pid}:{page}:{flt}"), B("🗑 Удалить", f"del:{pid}:{page}:{flt}")],
        [B("⬅️ Назад", f"planf:{flt}:{page}")],
    ])


async def main_text(uid):
    q, pend = await queue_count(), await pending_count()
    today = await published_between(int(day_start(0).timestamp()))
    nxt = (await one("SELECT MIN(slot) FROM posts WHERE status='queued'"))[0]

    tz = "Екатеринбург" if uid == VEXX_ID else ("Саратов" if uid == ADMIN_ID else "Москва")
    mode = "по сетке · " + ", ".join(str(h) for h in S("grid_hours")) if S("grid") else f"интервал · {S('interval_min')} мин"
    status = "⏸ ПРИОСТАНОВЛЕН" if S("paused") else "🟢 АКТИВЕН"
    next_slot = fmt_time(nxt, uid) if nxt else "нет запланированных постов"

    return (
        "╭━━━━━━━━━━━━━━━━━━━━╮\n"
        "       <b>T E T O   P O S T I T</b>\n"
        "       <i>панель управления</i>\n"
        "╰━━━━━━━━━━━━━━━━━━━━╯\n\n"
        f"<b>{status}</b>\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        " <b>КОНТЕНТ</b>\n"
        f"  📦 В очереди             <b>{q}</b>\n"
        f"  📥 Ожидают проверки      <b>{pend}</b>\n"
        f"  📣 Опубликовано сегодня <b>{today}</b>\n"
        f"  🏆 Всего публикаций     <b>{await total_published()}</b>\n\n"
        " <b>РАСПИСАНИЕ</b>\n"
        f"  🕒 Следующий пост: <b>{next_slot}</b>\n"
        f"  ⚙️ Режим: {mode}\n"
        f"  🌙 Тихие часы: {S('quiet_from'):02d}:00–{S('quiet_to'):02d}:00\n"
        f"  🌍 Часовой пояс: {tz}\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        "<i>Выберите нужный раздел ниже.</i>"
    )


async def stats_text():
    return (
        "📊 <b>Статистика</b>\n━━━━━━━━━━━━━━━━\n"
        f"📦 В очереди: <b>{await queue_count()}</b>\n"
        f"✅ Всего опубликовано: <b>{await total_published()}</b>\n\n"
        f"📅 Сегодня: <b>{await published_between(int(day_start(0).timestamp()))}</b>\n"
        f"📅 Вчера: <b>{await published_between(int(day_start(-1).timestamp()), int(day_start(0).timestamp()))}</b>\n"
        f"🗓 За 7 дней: <b>{await published_between(int(day_start(-6).timestamp()))}</b>\n"
        f"🗓 За 30 дней: <b>{await published_between(int(day_start(-29).timestamp()))}</b>"
    )


# ============================ КОПИРОВАНИЕ МЕДИА ============================
class PublishError(Exception):
    """
    ЕСЛИ ОТправка УЖЕ ЧТО-ТО ПОСЛАЛА, НО ПОТОМ СДОХЛА,
    МЫ ДОЛЖНЫ ЗНАТЬ, ЧТО УЖЕ УШЛО, ЧТОБЫ НЕ ПОВТОРЯТЬ ЭТО, БЛЯТЬ.
    """
    def __init__(self, message, sent_ids=None, original=None):
        super().__init__(message)
        self.sent_ids = sent_ids or []
        self.original = original


def _get_msg_id(obj):
    if obj is None:
        return None
    if isinstance(obj, int):
        return obj
    return getattr(obj, "message_id", None)


async def copy_media(dst, src, ids, cap):
    """
    ТОЛЬКО СЕРВЕРНЫЕ КОПИИ. НИЧЕГО НЕ СКАЧИВАЕТСЯ.
    ЕСЛИ ВСЁ УПАДЁТ ПОСЛЕ ЧАСТИЧНОЙ ОТПРАВКИ, ВЕРНЁМ СПИСОК ТОГО, ЧТО УЖЕ УШЛО.
    """
    if not ids:
        return []

    media_cap, extra = split_caption(cap)
    sent = []
    first = None

    try:
        if len(ids) == 1:
            if media_cap is None:
                res = await bot.copy_message(chat_id=dst, from_chat_id=src, message_id=ids[0])
            else:
                res = await bot.copy_message(chat_id=dst, from_chat_id=src, message_id=ids[0], caption=media_cap)

            mid = _get_msg_id(res)
            if mid:
                sent.append(mid)

        else:
            for part in chunks(ids, MAX_ALBUM):
                res = await bot.copy_messages(
                    chat_id=dst,
                    from_chat_id=src,
                    message_ids=part,
                    remove_caption=bool(media_cap is not None)
                )

                if res:
                    for obj in res:
                        mid = _get_msg_id(obj)
                        if mid:
                            sent.append(mid)

                if first is None and sent:
                    first = sent[0]

            if media_cap is not None and first:
                try:
                    await bot.edit_message_caption(chat_id=dst, message_id=first, caption=media_cap or None)
                except TelegramBadRequest:
                    if media_cap:
                        msg = await bot.send_message(dst, media_cap)
                        mid = _get_msg_id(msg)
                        if mid:
                            sent.append(mid)

            if extra:
                msg = await bot.send_message(dst, extra)
                mid = _get_msg_id(msg)
                if mid:
                    sent.append(mid)

        return sent

    except TelegramRetryAfter as e:
        raise PublishError(str(e), sent, e)

    except Exception as e:
        raise PublishError(str(e), sent, e)


# ============================ ПРИЁМ МЕДИА ============================
INBOX = {}
PREVIEW_TASKS = {}


@router.message(F.chat.type == "private", F.photo | F.video | F.animation | F.document)
async def handle_media(message: Message, state: FSMContext):
    uid = message.from_user.id
    is_admin = uid in ALL_ADMINS

    if not is_admin and await is_blocked(uid):
        return

    if message.document and not (message.document.mime_type or "").startswith(("image/", "video/")):
        return await message.answer("⚠️ Принимаю фото, видео, гифки и файлы-картинки/видео.")

    if not is_admin:
        if check_flood(uid):
            return

        ok, why = await can_submit(uid)
        if not ok:
            return await message.answer(why)

    if is_admin and await state.get_state():
        await state.clear()

    key = (uid, is_admin)
    box = INBOX.setdefault(key, {"groups": {}, "task": None})
    gid = message.media_group_id or f"s{message.message_id}"
    box["groups"].setdefault(gid, []).append(message)

    if box["task"]:
        box["task"].cancel()

    box["task"] = asyncio.create_task(flush_inbox(key))


async def flush_inbox(key):
    try:
        await asyncio.sleep(ALBUM_WAIT)
        box = INBOX.pop(key, None)
        if not box:
            return

        uid, is_admin = key
        items = []

        for _, msgs in box["groups"].items():
            msgs = sorted(msgs, key=lambda m: m.message_id)
            items.append({
                "chat_id": uid,
                "msg_ids": [m.message_id for m in msgs],
                "cap": msgs[0].caption or "",
                "media_type": detect_media_type(msgs),
                "uniq": uniq_of(msgs[0]),
            })

        items.sort(key=lambda i: i["msg_ids"][0])

        if is_admin:
            await admin_draft(uid, items)
        else:
            await user_draft(uid, items)

    except asyncio.CancelledError:
        pass
    except Exception:
        log.exception("Ошибка сборки медиа")


async def admin_draft(uid, items):
    gid = int(time.time() * 1000)
    now = int(time.time())

    for it in items:
        await ex(
            """INSERT INTO posts(caption,caption_html,source,author_id,chat_id,msg_ids,created_at,
                                 media_type,uniq,status,draft_group)
               VALUES(?,?,?,?,?,?,?,?,?,'draft',?)""",
            (it["cap"], None, "admin", uid, it["chat_id"], json.dumps(it["msg_ids"]),
             now, it["media_type"], it["uniq"], gid)
        )

    if uid in PREVIEW_TASKS:
        PREVIEW_TASKS[uid].cancel()

    PREVIEW_TASKS[uid] = asyncio.create_task(admin_preview(uid))


async def admin_preview(uid):
    try:
        await asyncio.sleep(PREVIEW_WAIT)

        rows = await all_("SELECT id,draft_group,uniq FROM posts WHERE author_id=? AND status='draft' ORDER BY id", (uid,))
        if not rows:
            return

        gid = rows[0]["draft_group"]
        rows = [r for r in rows if r["draft_group"] == gid]
        slots = await allocate_slots(len(rows))
        dups = [d for d in [await dup_info(r["uniq"]) for r in rows] if d]

        txt = (
            "📦 <b>Предпросмотр пачки</b>\n━━━━━━━━━━\n"
            f"Постов: <b>{len(rows)}</b>\n"
            f"Первый слот: <b>{fmt_time(slots[0], uid)}</b>\n"
            f"Последний: <b>{fmt_time(slots[-1], uid)}</b>"
        )

        if dups:
            txt += "\n\n⚠️ " + "\n⚠️ ".join(dups[:3])

        if S("paused"):
            txt += "\n\n⏰ Постинг на паузе."

        kb = InlineKeyboardMarkup(inline_keyboard=[
            [B("✅ Отложить", f"a:ok:{gid}"), B("⏭ В конец", f"a:end:{gid}")],
            [B("❌ Отмена", f"a:no:{gid}")]
        ])

        await bot.send_message(uid, txt, reply_markup=kb)

    except asyncio.CancelledError:
        pass
    except Exception:
        log.exception("Ошибка предпросмотра")


async def user_draft(uid, items):
    now = int(time.time())
    kept, blocked = [], []

    for it in items:
        d = await dup_info(it["uniq"])
        if d and S("dup_mode") == "block":
            blocked.append(d)
            continue
        kept.append((it, d))

    if blocked and not kept:
        return await safe_send(uid, "👯 <b>Это уже было.</b>\n" + "\n".join(blocked[:3]))

    bid = await ex(
        "INSERT INTO batches(user_id,username,is_anon,status,created_at,last_sent) VALUES(?,?,?,?,?,?)",
        (uid, None, 1, "draft", now, now)
    )

    for pos, (it, d) in enumerate(kept):
        await ex(
            """INSERT INTO sugg_posts(batch_id,caption,status,pos,chat_id,msg_ids,created_at,media_type,uniq,dup_note)
               VALUES(?,?,?,?,?,?,?,?,?,?)""",
            (bid, it["cap"], "draft", pos, it["chat_id"], json.dumps(it["msg_ids"]),
             now, it["media_type"], it["uniq"], d)
        )

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [B("👻 Анонимно", f"u:anon:{bid}"), B("👤 С именем", f"u:non:{bid}")],
        [B("❌ Отмена", f"u:cancel:{bid}")]
    ])

    txt = f"📨 <b>Как предложить?</b>\nПостов: <b>{len(kept)}</b>"

    if blocked:
        txt += "\n\n👯 Пропущено дубликатов: " + str(len(blocked))

    await safe_send(uid, txt, kb)


@router.callback_query(F.data.startswith("a:"))
async def admin_draft_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, act, gid = q.data.split(":")
    gid = int(gid)

    rows = await all_("SELECT id FROM posts WHERE author_id=? AND status='draft' AND draft_group=?", (uid, gid))
    if not rows:
        return await q.answer("Пачка устарела", show_alert=True)

    if act == "no":
        await ex("DELETE FROM posts WHERE author_id=? AND status='draft' AND draft_group=?", (uid, gid))
        await q.answer("Отменено")
        return await show(q, "❌ Отменено.", back_kb())

    slots = await allocate_slots(len(rows), "end" if act == "end" else None)

    for slot, r in zip(slots, rows):
        await ex("UPDATE posts SET slot=?,status='queued' WHERE id=?", (slot, r["id"]))

    await q.answer("Отложено!")
    await show(
        q,
        f"✅ <b>В очереди!</b>\nПостов: <b>{len(rows)}</b>\n"
        f"🕒 Первый: <b>{fmt_time(slots[0], uid)}</b>\n🕒 Последний: <b>{fmt_time(slots[-1], uid)}</b>",
        InlineKeyboardMarkup(inline_keyboard=[[B("🗂 Очередь", "planf:all:0")], [B("🏠 Меню", "m:main")]])
    )

    await audit(uid, "Добавлены посты", f"Количество: <b>{len(rows)}</b>\nПервый: {fmt_time(slots[0], uid)}")


# ============================ ПОЛЬЗОВАТЕЛЬ ============================
@router.message(CommandStart())
@router.message(Command("menu"))
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id

    if uid in ALL_ADMINS:
        return await message.answer(await main_text(uid), reply_markup=reply_kb(S("paused")))

    if await is_blocked(uid):
        return

    await message.answer(
        "👋 <b>Привет!</b>\nКидай арты, видео, гифки или альбом — уйдёт в предложку.\n"
        "Медиа никуда не скачивается, хранится прямо тут, в чате со мной.",
        reply_markup=user_kb()
    )


@router.message(F.text == "📊 Мои заявки")
@router.message(Command("my"))
async def my_requests(message: Message):
    uid = message.from_user.id
    if uid in ALL_ADMINS:
        return

    rows = await all_(
        """SELECT s.id,s.status,s.reject_reason,p.slot FROM sugg_posts s
           JOIN batches b ON b.id=s.batch_id LEFT JOIN posts p ON p.sugg_id=s.id
           WHERE b.user_id=? ORDER BY s.id DESC LIMIT 8""",
        (uid,)
    )

    cnt = {"pending": 0, "accepted": 0, "rejected": 0}
    for st, c in await all_(
        """SELECT s.status,COUNT(*) FROM sugg_posts s JOIN batches b ON b.id=s.batch_id
           WHERE b.user_id=? GROUP BY s.status""",
        (uid,)
    ):
        if st in cnt:
            cnt[st] = c

    txt = (
        "📊 <b>Мои заявки</b>\n━━━━━━━━━━\n"
        f"⏳ Ожидают: <b>{cnt['pending']}</b>\n"
        f"✅ Принято: <b>{cnt['accepted']}</b>\n"
        f"❌ Отклонено: <b>{cnt['rejected']}</b>\n\n"
    )

    if not rows:
        txt += "Пока пусто. Кидай арт 🎨"
    else:
        lines = []
        for sid, st, reason, slot in rows:
            mark = {"pending": "⏳", "accepted": "✅", "rejected": "❌"}.get(st, "📝")
            line = f"{mark} #{sid}"

            if slot:
                pos = (await one("SELECT COUNT(*) FROM posts WHERE status='queued' AND slot<?", (slot,)))[0] + 1
                line += f" — {fmt_time(slot, uid)} (позиция {pos})"
            elif st == "rejected" and reason:
                line += f" — {esc(reason)}"

            lines.append(line)

        txt += "\n".join(lines)

    await message.answer(txt, reply_markup=user_kb())


@router.message(F.text == "ℹ️ Правила")
async def user_rules(message: Message):
    await message.answer(
        "ℹ️ <b>Правила</b>\n━━━━━━━━━━\n"
        f"• Не больше <b>{S('max_per_hour')}</b> заявок в час\n"
        "• Фото, видео, гифки, альбомы (до 10 в альбоме)\n" +
        ("• Дубликаты блокируются\n" if S("dup_mode") == "block" else
         "• Дубликаты отмечаются предупреждением\n" if S("dup_mode") == "warn" else
         "• Проверка дубликатов выключена\n") +
        "• Без рекламы и шок-контента\n"
        "• Подпись до 1024 символов — иначе уйдёт отдельным сообщением"
    )


@router.callback_query(F.data.startswith("u:"))
async def user_cb(q: CallbackQuery):
    uid = q.from_user.id

    if await is_blocked(uid):
        return await q.answer("Заблокировано", show_alert=True)

    if check_flood(uid):
        return await q.answer("Помедленнее", show_alert=True)

    parts = q.data.split(":")
    act, bid = parts[1], int(parts[2])

    batch = await one("SELECT * FROM batches WHERE id=? AND user_id=?", (bid, uid))
    if not batch:
        return await q.answer("Заявка устарела", show_alert=True)

    if act == "cancel":
        await ex("DELETE FROM sugg_posts WHERE batch_id=? AND status='draft'", (bid,))
        await ex("DELETE FROM batches WHERE id=?", (bid,))
        await q.answer("Отменено")
        return await show(q, "❌ Отменено.")

    if batch["status"] != "draft":
        return await q.answer("Уже отправлено", show_alert=True)

    if act in ("anon", "non"):
        await ex("UPDATE batches SET is_anon=? WHERE id=?", (int(act == "anon"), bid))
        kb = InlineKeyboardMarkup(inline_keyboard=[[B("✅ Подтверждаю", f"u:ok:{bid}")], [B("❌ Отмена", f"u:cancel:{bid}")]])
        await q.answer()
        return await show(q, f"📨 Отправить <b>{'анонимно' if act == 'anon' else 'с твоим именем'}</b>?", kb)

    if act != "ok":
        return await q.answer("?", show_alert=True)

    items = await all_("SELECT * FROM sugg_posts WHERE batch_id=? AND status='draft' ORDER BY pos", (bid,))
    if not items:
        return await q.answer("Пусто, отправь медиа заново", show_alert=True)

    anon = bool(batch["is_anon"])
    uname = q.from_user.username
    now = int(time.time())

    await ex("UPDATE batches SET status='pending',username=?,last_sent=? WHERE id=?", (uname, now, bid))
    await ex("UPDATE sugg_posts SET status='pending' WHERE batch_id=? AND status='draft'", (bid,))

    await q.answer("Отправлено!")
    await show(q, "✅ Отправлено админам на рассмотрение 🎉")

    author = "👻 Анонимно" if anon else (f"👤 @{esc(uname)}" if uname else f'👤 <a href="tg://user?id={uid}">автор</a>')
    multi = len(items) > 1

    for it in items:
        head = (
            f"📥 <b>Новая предложка #{it['id']}</b>\n━━━━━━━━━━\n{author}\n"
            f"Пачка: <code>{bid}</code> · {MEDIA_LABEL.get(it['media_type'], '📦 Другое')}"
        )

        if it["dup_note"]:
            head += f"\n⚠️ {esc(it['dup_note'])}"

        if it["caption"]:
            head += f"\n💬 {esc(it['caption'])[:600]}"

        for admin in ALL_ADMINS:
            try:
                await copy_media(admin, it["chat_id"], json.loads(it["msg_ids"]), None)
                await bot.send_message(admin, head, reply_markup=review_kb(it["id"], bid, multi))
            except Exception as e:
                log.error("Не отправил админу %s: %s", admin, e)


# ============================ РЕВЬЮ ============================
async def accept_one(spid, uid, place=None):
    row = await one(
        """SELECT s.*,b.user_id,b.username,b.is_anon FROM sugg_posts s
           JOIN batches b ON b.id=s.batch_id WHERE s.id=? AND s.status='pending'""",
        (spid,)
    )

    if not row:
        return None

    attr = attribution(row["username"], row["user_id"], row["is_anon"])
    base = esc(row["caption"] or "")
    cap_html = (base + "\n\n" + attr) if base else attr

    slot = (await allocate_slots(1, place))[0]
    now = int(time.time())

    await ex(
        """INSERT INTO posts(slot,caption,caption_html,source,author_id,chat_id,msg_ids,created_at,
                             media_type,uniq,status,sugg_id)
           VALUES(?,?,?,?,?,?,?,?,?,?,'queued',?)""",
        (slot, row["caption"], cap_html, "sugg", row["user_id"], row["chat_id"], row["msg_ids"],
         now, row["media_type"], row["uniq"], spid)
    )

    await ex("UPDATE sugg_posts SET status='accepted',reviewed_by=?,reviewed_at=? WHERE id=?", (uid, now, spid))
    return slot, row["user_id"]


@router.callback_query(F.data.startswith("r:"))
async def review_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    p = q.data.split(":")
    act = p[1]
    now = int(time.time())

    if act in ("acc", "accend"):
        res = await accept_one(int(p[2]), uid, "end" if act == "accend" else None)
        if not res:
            return await q.answer("Уже рассмотрено", show_alert=True)

        slot, author = res
        await safe_send(author, f"✅ <b>Принято!</b>\n🕒 Публикация: <b>{fmt_time(slot, author)}</b>")
        await q.answer("Принято!")
        await show(q, f"✅ Принято!\n🕒 {fmt_time(slot, uid)}")
        return await audit(uid, "Принята предложка", f"#{p[2]}\nСлот: {fmt_time(slot, uid)}")

    if act == "accall":
        bid = int(p[2])
        ids = [r[0] for r in await all_("SELECT id FROM sugg_posts WHERE batch_id=? AND status='pending' ORDER BY pos", (bid,))]

        if not ids:
            return await q.answer("Нечего принимать", show_alert=True)

        author, last = None, None
        for sid in ids:
            res = await accept_one(sid, uid)
            if res:
                last, author = res

        if last is not None:
            await safe_send(author, f"✅ <b>Принято!</b>\nПостов: <b>{len(ids)}</b>\n🕒 Последний: {fmt_time(last, author)}")

        await q.answer("Всё принято!")
        await show(q, f"✅ Принято постов: <b>{len(ids)}</b>\n🕒 Последний: {fmt_time(last, uid) if last else '—'}")
        return await audit(uid, "Принята пачка", f"Пачка #{bid}\nКоличество: {len(ids)}")

    if act == "rej":
        spid = int(p[2])
        rows = [[B(t, f"r:rejdo:{spid}:{c}")] for c, t in REASONS] + [[B("⬅️ Назад", f"r:back:{spid}")]]
        await q.answer()
        return await show(q, "❌ <b>Причина отклонения</b>", InlineKeyboardMarkup(inline_keyboard=rows))

    if act == "rejdo":
        spid, code = int(p[2]), p[3]
        reason = REASON_MAP.get(code, "Без причины")

        row = await one(
            """SELECT s.status,b.user_id FROM sugg_posts s JOIN batches b ON b.id=s.batch_id WHERE s.id=?""",
            (spid,)
        )

        if not row or row[0] != "pending":
            return await q.answer("Уже рассмотрено", show_alert=True)

        await ex(
            "UPDATE sugg_posts SET status='rejected',reject_reason=?,reviewed_by=?,reviewed_at=? WHERE id=?",
            (reason, uid, now, spid)
        )

        await safe_send(row[1], f"❌ <b>Отклонено</b>\nПричина: {esc(reason)}")
        await q.answer("Отклонено")
        await show(q, f"❌ Отклонено.\nПричина: {esc(reason)}")
        return await audit(uid, "Отклонена предложка", f"#{spid}\n{esc(reason)}")

    if act == "rejall":
        bid = int(p[2])
        rows = [[B(t, f"r:rejall_do:{bid}:{c}")] for c, t in REASONS] + [[B("⬅️ Назад", "pend:0")]]
        await q.answer()
        return await show(q, "❌ <b>Отклонить все</b>\nПричина:", InlineKeyboardMarkup(inline_keyboard=rows))

    if act == "rejall_do":
        bid, code = int(p[2]), p[3]
        reason = REASON_MAP.get(code, "Не прошло отбор")

        row = await one("SELECT user_id FROM batches WHERE id=?", (bid,))
        cnt = (await one("SELECT COUNT(*) FROM sugg_posts WHERE batch_id=? AND status='pending'", (bid,)))[0]

        if not cnt:
            return await q.answer("Нечего отклонять", show_alert=True)

        await ex(
            """UPDATE sugg_posts SET status='rejected',reject_reason=?,reviewed_by=?,reviewed_at=?
               WHERE batch_id=? AND status='pending'""",
            (reason, uid, now, bid)
        )

        if row:
            await safe_send(row[0], f"❌ <b>Отклонено</b> ({cnt})\nПричина: {esc(reason)}")

        await q.answer("Отклонено")
        await show(q, f"❌ Отклонено: <b>{cnt}</b>\nПричина: {esc(reason)}")
        return await audit(uid, "Отклонена пачка", f"Пачка #{bid}\n{esc(reason)}")

    if act == "back":
        spid = int(p[2])
        r = await one("SELECT batch_id FROM sugg_posts WHERE id=?", (spid,))

        if not r:
            return await q.answer("Нет заявки", show_alert=True)

        multi = (await one("SELECT COUNT(*) FROM sugg_posts WHERE batch_id=? AND status='pending'", (r[0],)))[0] > 1
        await q.answer()
        return await show(q, "📥 <b>Предложка</b>\nВыбирай:", review_kb(spid, r[0], multi))

    if act == "ban":
        bid = int(p[2])
        rows = [[B(t, f"r:bando:{bid}:{c}")] for c, t in BAN_REASONS] + [[B("⬅️ Назад", "pend:0")]]
        await q.answer()
        return await show(q, "🚫 <b>Причина бана</b>", InlineKeyboardMarkup(inline_keyboard=rows))

    if act == "bando":
        bid, code = int(p[2]), p[3]
        reason = BAN_REASON_MAP.get(code, "Нарушение правил")

        u = await one("SELECT user_id,username FROM batches WHERE id=?", (bid,))
        if not u:
            return await q.answer("Не найден", show_alert=True)

        await ex(
            """UPDATE sugg_posts SET status='rejected',reject_reason='Пользователь заблокирован',
                                     reviewed_by=?,reviewed_at=?
               WHERE batch_id IN (SELECT id FROM batches WHERE user_id=?)
               AND status IN ('pending','draft')""",
            (uid, now, u[0])
        )

        await ex("UPDATE batches SET status='banned' WHERE user_id=?", (u[0],))
        await block_user(u[0], u[1] or str(u[0]), reason, uid)
        await safe_send(u[0], f"🚫 Вы заблокированы.\nПричина: {esc(reason)}")

        await q.answer("Забанен")
        await show(q, f"🚫 Забанен <code>{u[0]}</code>\nПричина: {esc(reason)}")
        return await audit(uid, "Бан", f"ID: <code>{u[0]}</code>\n{esc(reason)}")

    await q.answer("Неизвестное действие", show_alert=True)


@router.callback_query(F.data.startswith("pend:"))
async def pending_list(q: CallbackQuery):
    if q.from_user.id not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    page = max(0, int(q.data.split(":")[1]))
    per = 6
    total = await pending_count()
    pages = max(1, (total + per - 1) // per)
    page = min(page, pages - 1)

    rows = await all_(
        """SELECT s.id,s.created_at,s.media_type,s.dup_note,b.username,b.user_id,b.is_anon
           FROM sugg_posts s JOIN batches b ON b.id=s.batch_id
           WHERE s.status='pending' ORDER BY s.id LIMIT ? OFFSET ?""",
        (per, page * per)
    )

    txt = f"📥 <b>Ожидают разбора: {total}</b>\n━━━━━━━━━━\n"
    kb = []

    if not rows:
        txt += "✨ Всё разобрано."

    for sid, ts, mt, dup, uname, uid2, anon in rows:
        who = "👻" if anon else (f"@{uname}" if uname else str(uid2))
        mark = " ⚠️" if dup else ""
        kb.append([B(f"#{sid}{mark} · {who[:18]} · {MEDIA_LABEL.get(mt,'📦')} · {fmt_time(ts, q.from_user.id)}", f"pr:{sid}:{page}")])

    nav = []
    if page > 0:
        nav += [B("◀️", f"pend:{page-1}")]
    if page < pages - 1:
        nav += [B("▶️", f"pend:{page+1}")]
    if nav:
        kb.append(nav)

    kb.append([B(f"📄 {page+1}/{pages}", "noop")])
    kb.append([B("⬅️ Назад", "m:main")])

    await q.answer()
    await show(q, txt, InlineKeyboardMarkup(inline_keyboard=kb))


@router.callback_query(F.data.startswith("pr:"))
async def pending_open(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, spid, page = q.data.split(":")
    spid = int(spid)

    r = await one(
        """SELECT s.*,b.username,b.user_id,b.is_anon FROM sugg_posts s
           JOIN batches b ON b.id=s.batch_id WHERE s.id=?""",
        (spid,)
    )

    if not r:
        return await q.answer("Заявка исчезла", show_alert=True)

    multi = (await one("SELECT COUNT(*) FROM sugg_posts WHERE batch_id=? AND status='pending'", (r["batch_id"],)))[0] > 1
    who = "👻 Анонимно" if r["is_anon"] else (f"@{esc(r['username'])}" if r["username"] else f"ID {r['user_id']}")

    txt = (
        f"📥 <b>Заявка #{spid}</b>\n━━━━━━━━━━\nАвтор: {who}\n"
        f"Тип: {MEDIA_LABEL.get(r['media_type'],'📦')}\n🕒 {fmt_time(r['created_at'], uid)}\n"
        f"Статус: {r['status']}"
    )

    if r["dup_note"]:
        txt += f"\n⚠️ {esc(r['dup_note'])}"

    if r["caption"]:
        txt += f"\n💬 {esc(r['caption'])[:500]}"

    await q.answer("Показываю")

    try:
        await copy_media(uid, r["chat_id"], json.loads(r["msg_ids"]), None)
    except Exception as e:
        await safe_send(uid, f"⚠️ Медиа недоступно: {esc(str(e))[:150]}")

    await bot.send_message(uid, txt, reply_markup=review_kb(spid, r["batch_id"], multi))


# ============================ ГЛАВНОЕ МЕНЮ ============================
@router.callback_query(F.data.startswith("m:"))
async def menu_cb(q: CallbackQuery, state: FSMContext):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    act = q.data.split(":")[1]
    await q.answer()

    if act == "pause":
        await set_setting("paused", not S("paused"))
        await audit(uid, "Пауза" if S("paused") else "Возобновлён", "")

    if act in ("main", "pause"):
        return await show(q, await main_text(uid), await main_kb())

    if act == "stats":
        return await show(q, await stats_text(), stats_kb())

    if act == "help":
        return await show(
            q,
            "ℹ️ <b>Помощь</b>\n━━━━━━━━━━\n"
            "• Кидай медиа — в очередь (пачкой можно).\n"
            "• 📥 Ожидают — необработанные предложки.\n"
            "• ✏️ Подпись — правка текста поста в очереди.\n"
            "• ↔️ Сдвиг — вся очередь на ±N часов.\n"
            "• Медиа не скачивается: копии идут по message_id из чата с ботом.\n"
            "• /report /stats /cleanup /backup /ban /unban /id",
            back_kb()
        )

    if act == "blacklist":
        return await show(q, *await blacklist_view())

    if act == "cleanup":
        kb = InlineKeyboardMarkup(inline_keyboard=[[B("✅ Очистить", "cl:yes")], [B("⬅️ Назад", "m:main")]])
        return await show(
            q,
            f"🧹 <b>Очистка</b>\n━━━━━━━━━━\n• Отклонённые старше {CLEANUP_REJECTED_DAYS} дн\n"
            f"• Логи старше {CLEANUP_LOGS_DAYS} дн\n• История старше {CLEANUP_HISTORY_DAYS} дн\n"
            "• Черновики старше суток\n\nОчередь и ЧС не трогаются.",
            kb
        )

    if act == "settings":
        return await show(q, await settings_text(), settings_kb())

    if act == "backup":
        return await send_backup(uid)

    if act == "shift":
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [B("+1ч", "sh:1"), B("+3ч", "sh:3"), B("+12ч", "sh:12"), B("+24ч", "sh:24")],
            [B("-1ч", "sh:-1"), B("-3ч", "sh:-3"), B("-12ч", "sh:-12")],
            [B("✍️ Своё число", "sh:custom")],
            [B("⬅️ Назад", "m:main")]
        ])
        return await show(q, "↔️ <b>Сдвиг всей очереди</b>\nЧасов (можно отрицательные):", kb)

    if act == "clearq":
        kb = InlineKeyboardMarkup(inline_keyboard=[[B("✅ Да, снести", "clq:yes")], [B("❌ Отмена", "m:main")]])
        return await show(q, f"🗑 <b>Удалить всю очередь ({await queue_count()})?</b>\nОтмены не будет.", kb)

    await show(q, await main_text(uid), await main_kb())


@router.callback_query(F.data.startswith("sh:"))
async def shift_cb(q: CallbackQuery, state: FSMContext):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    val = q.data.split(":")[1]

    if val == "custom":
        await state.set_state(AdminStates.waiting_shift)
        await q.answer()
        return await show(q, "✍️ Напиши число часов, например <code>-5</code> или <code>48</code>.\n«отмена» — выход.", back_kb())

    await q.answer()
    await apply_shift(uid, int(val))
    await show(q, await main_text(uid), await main_kb())


async def apply_shift(uid, hours):
    delta = hours * 3600
    await ex("UPDATE posts SET slot=slot+? WHERE status='queued' AND slot IS NOT NULL", (delta,))
    moved = await reschedule_quiet_posts()
    await audit(uid, "Сдвиг очереди", f"Часов: <b>{hours}</b>\nИз тишины перенесено: {len(moved)}")


@router.message(AdminStates.waiting_shift, F.text)
async def shift_text(message: Message, state: FSMContext):
    if message.from_user.id not in ALL_ADMINS:
        return

    t = message.text.strip().lower()
    if t in ("отмена", "cancel"):
        await state.clear()
        return await message.answer("❌ Отменено.")

    try:
        h = int(t)
        if abs(h) > 24 * 60:
            raise ValueError
    except ValueError:
        return await message.answer("⚠️ Нужно целое число часов (до ±1440).")

    await state.clear()
    await apply_shift(message.from_user.id, h)
    await message.answer(f"✅ Очередь сдвинута на <b>{h}</b> ч.")


@router.callback_query(F.data == "clq:yes")
async def clear_queue_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    n = (await db(lambda c: c.execute("DELETE FROM posts WHERE status IN ('queued','draft')").rowcount)) or 0
    await q.answer("Очищено")
    await show(q, f"🗑 Удалено постов: <b>{n}</b>", await main_kb())
    await audit(uid, "Очередь очищена", f"Удалено: {n}")


@router.callback_query(F.data == "cl:yes")
async def cleanup_cb(q: CallbackQuery):
    if q.from_user.id not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    await q.answer("Чищу...")
    res = await cleanup_old()
    await set_setting("last_cleanup", int(time.time()))

    await show(
        q,
        f"🧹 <b>Готово</b>\n━━━━━━━━━━\nПредложка: <b>{res['sugg']}</b>\n"
        f"Логи: <b>{res['logs']}</b>\nИстория: <b>{res['hist']}</b>\nЧерновики: <b>{res['drafts']}</b>",
        back_kb()
    )

    await audit(q.from_user.id, "Очистка базы", str(res), notify=False)


async def blacklist_view():
    rows = await all_("SELECT user_id,username,reason,banned_by,banned_at FROM blacklist ORDER BY banned_at DESC")
    txt = "🛡 <b>Чёрный список</b>\n━━━━━━━━━━\n"
    kb = []

    if not rows:
        txt += "✨ Пусто.\n\nЗабанить: /ban ID причина"
    else:
        txt += f"Всего: <b>{len(rows)}</b>\n\n"
        lines = []

        for uid, uname, reason, by, ts in rows[:10]:
            lines.append(
                f"👤 <b>{esc(uname or uid)}</b>\n   ID: <code>{uid}</code>\n"
                f"   {esc((reason or '—')[:60])}\n   {fmt_time(ts) if ts else '—'}"
            )
            kb.append([B(f"🔓 Разбанить {(uname or str(uid))[:20]}", f"unblock:{uid}")])

        if len(rows) > 10:
            lines.append(f"<i>И ещё {len(rows)-10}…</i>")

        txt += "\n\n".join(lines)

    kb.append([B("⬅️ Назад", "m:main")])
    return txt, InlineKeyboardMarkup(inline_keyboard=kb)


@router.callback_query(F.data.startswith("unblock:"))
async def unblock_cb(q: CallbackQuery):
    if q.from_user.id not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    uid = int(q.data.split(":")[1])
    await ex("DELETE FROM blacklist WHERE user_id=?", (uid,))
    await q.answer("Разбанен")
    await show(q, *await blacklist_view())
    await audit(q.from_user.id, "Разбан", f"ID: <code>{uid}</code>")


# ============================ НАСТРОЙКИ ============================
async def settings_text():
    return (
        "⚙️ <b>Настройки</b>\n━━━━━━━━━━\n"
        f"🌙 Тихие часы: <b>{S('quiet_from'):02d}:00–{S('quiet_to'):02d}:00</b> (Саратов)\n"
        f"⏱ Интервал: <b>{S('interval_min')}</b> мин\n"
        f"🕸 Режим: <b>{'сетка' if S('grid') else 'интервал'}</b> · часы: <b>{','.join(map(str, S('grid_hours')))}</b>\n"
        f"📍 Новые посты: <b>{'в конец очереди' if S('place')=='end' else 'ближайший слот'}</b>\n"
        f"🔔 Порог очереди: <b>{S('low_threshold')}</b> (каждые {S('low_every')//60} мин)\n"
        f"👻 Атрибуция автора: <b>{'вкл' if S('attribution') else 'выкл'}</b>\n"
        f"✍️ Подпись канала: <b>{esc(S('signature')) or '—'}</b>\n"
        f"👯 Дубликаты: <b>{S('dup_mode')}</b>\n"
        f"📨 Лимит заявок: <b>{S('max_per_hour')}</b>/час, кулдаун <b>{S('cooldown')}</b>с\n"
        f"📣 Лог каждой публикации: <b>{'вкл' if S('notify_publish') else 'выкл'}</b>\n"
        f"💌 Уведомлять автора о выходе: <b>{'вкл' if S('notify_user_publish') else 'выкл'}</b>\n"
        f"💾 Автобэкап раз в сутки: <b>{'вкл' if S('autobackup') else 'выкл'}</b>"
    )


def settings_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [B("🌙 Тихие часы", "set:e:quiet"), B("⏱ Интервал", "set:e:interval_min")],
        [B("🕸 Интервал/сетка", "set:t:grid"), B("🕒 Часы сетки", "set:e:grid_hours")],
        [B("📍 Ближе/в конец", "set:t:place"), B("🔔 Порог", "set:e:low_threshold")],
        [B("👻 Атрибуция", "set:t:attribution"), B("✍️ Подпись", "set:e:signature")],
        [B("👯 Дубликаты", "set:c:dup_mode"), B("📨 Лимит/час", "set:e:max_per_hour")],
        [B("⏳ Кулдаун", "set:e:cooldown"), B("📣 Лог публикаций", "set:t:notify_publish")],
        [B("💌 Автору о выходе", "set:t:notify_user_publish"), B("💾 Автобэкап", "set:t:autobackup")],
        [B("⬅️ Назад", "m:main")],
    ])


SET_HINTS = {
    "quiet": "Два числа через пробел: <code>0 7</code> (одинаковые — выключить тишину)",
    "interval_min": "Интервал в минутах, например <code>60</code>",
    "grid_hours": "Часы через запятую: <code>9,12,15,18,21</code>",
    "low_threshold": "Порог очереди, например <code>2</code>",
    "signature": "Текст подписи канала («-» — убрать)",
    "max_per_hour": "Лимит заявок в час, например <code>5</code>",
    "cooldown": "Кулдаун в секундах, например <code>20</code>",
}


@router.callback_query(F.data.startswith("set:"))
async def settings_cb(q: CallbackQuery, state: FSMContext):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, kind, key = q.data.split(":")

    if kind == "t":
        await set_setting(key, not bool(S(key)))
        await q.answer("Ок")
    elif kind == "c":
        if key == "dup_mode":
            order = ["off", "warn", "block"]
            await set_setting(key, order[(order.index(S(key)) + 1) % 3])
        elif key == "place":
            await set_setting(key, "end" if S(key) == "near" else "near")
        await q.answer("Ок")
    else:
        await state.set_state(AdminStates.waiting_setting)
        await state.update_data(set_key=key)
        await q.answer()
        return await show(q, f"✍️ {SET_HINTS.get(key,'Введи значение')}\n«отмена» — выход.", back_kb())

    await show(q, await settings_text(), settings_kb())


@router.message(AdminStates.waiting_setting, F.text)
async def setting_text(message: Message, state: FSMContext):
    uid = message.from_user.id
    if uid not in ALL_ADMINS:
        return

    t = message.text.strip()
    if t.lower() in ("отмена", "cancel"):
        await state.clear()
        return await message.answer("❌ Отменено.")

    key = (await state.get_data()).get("set_key")

    try:
        if key == "quiet":
            a, b = [int(x) for x in t.replace("-", " ").split()]
            if not (0 <= a <= 23 and 0 <= b <= 23):
                raise ValueError
            await set_setting("quiet_from", a)
            await set_setting("quiet_to", b)
        elif key == "grid_hours":
            hrs = sorted({int(x) % 24 for x in re.split(r"[,\s]+", t) if x})
            if not hrs:
                raise ValueError
            await set_setting("grid_hours", hrs)
        elif key == "signature":
            await set_setting("signature", "" if t == "-" else t[:200])
        elif key in ("interval_min", "low_threshold", "max_per_hour", "cooldown"):
            v = int(t)
            if v < 0 or v > 100000:
                raise ValueError
            if key == "interval_min":
                v = max(5, v)
            await set_setting(key, v)
        else:
            raise ValueError
    except Exception:
        return await message.answer("⚠️ Не понял значение. Попробуй ещё раз или «отмена».")

    await state.clear()
    moved = await reschedule_quiet_posts()
    await message.answer(
        f"✅ Сохранено.{' Перенесено из тишины: ' + str(len(moved)) if moved else ''}",
        reply_markup=settings_kb()
    )


# ============================ ОЧЕРЕДЬ ============================
@router.callback_query(F.data.startswith("planf:"))
async def plan_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    p = q.data.split(":")
    flt = p[1] if p[1] in ("today", "tomorrow", "week", "all") else "all"
    page = max(0, int(p[2]))
    per = 5
    rng = get_day_range(flt)

    if rng:
        total = (await one("SELECT COUNT(*) FROM posts WHERE status='queued' AND slot>=? AND slot<?", rng))[0]
        rows = await all_(
            "SELECT id,slot,caption FROM posts WHERE status='queued' AND slot>=? AND slot<? ORDER BY slot LIMIT ? OFFSET ?",
            (*rng, per, page * per)
        )
    else:
        total = await queue_count()
        rows = await all_(
            "SELECT id,slot,caption FROM posts WHERE status='queued' ORDER BY slot LIMIT ? OFFSET ?",
            (per, page * per)
        )

    pages = max(1, (total + per - 1) // per)
    page = min(page, pages - 1)

    modes = {"today": "📅 Сегодня", "tomorrow": "🌇 Завтра", "week": "🗓 Неделя", "all": "♾ Все"}
    txt = f"🗂 <b>Контент-план</b>\n━━━━━━━━━━\nРежим: {modes[flt]}\nВсего: <b>{total}</b>\n"
    kb = []

    if not rows:
        txt += "\n✨ Пусто."

    for pid, slot, cap in rows:
        moon = "🌙" if is_quiet_ts(slot) else "🕒"
        kb.append([B(f"{moon} {fmt_time(slot, uid)} • {esc(cap or 'без подписи')[:20]}", f"view:{pid}:{page}:{flt}")])

    def fb(code, label):
        return B(("✅ " if flt == code else "") + label, f"planf:{code}:0")

    kb.append([fb("today", "📅 Сегодня"), fb("tomorrow", "🌇 Завтра")])
    kb.append([fb("week", "🗓 Неделя"), fb("all", "♾ Все")])

    nav = []
    if page > 0:
        nav += [B("⏪", f"planf:{flt}:0"), B("◀️", f"planf:{flt}:{page-1}")]
    if page < pages - 1:
        nav += [B("▶️", f"planf:{flt}:{page+1}"), B("⏩", f"planf:{flt}:{pages-1}")]
    if nav:
        kb.append(nav)

    kb.append([B(f"📄 {page+1}/{pages}", "noop")])
    kb.append([B("⬅️ Назад", "m:main")])

    await q.answer()
    await show(q, txt, InlineKeyboardMarkup(inline_keyboard=kb))


@router.callback_query(F.data.startswith("view:"))
async def view_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, pid, page, flt = (q.data.split(":") + ["all"])[:4]
    pid = int(pid)

    r = await one("SELECT slot,caption,media_type,attempts,uniq FROM posts WHERE id=?", (pid,))
    if not r:
        await q.answer("Пост удалён", show_alert=True)
        q.data = f"planf:{flt}:{page}"
        return await plan_cb(q)

    dup = await dup_info(r["uniq"])

    txt = (
        f"📦 <b>Пост #{pid}</b>\n━━━━━━━━━━\n🕒 <b>{fmt_time(r['slot'], uid)}</b>\n"
        f"🎞 {MEDIA_LABEL.get(r['media_type'] or 'other','📦')}\n📝 {esc(r['caption'] or '—')[:300]}"
    )

    if is_quiet_ts(r["slot"]):
        txt += "\n🌙 <i>Тихие часы — уедет на утро</i>"

    if r["attempts"]:
        txt += f"\n🔁 Попыток публикации: {r['attempts']}"

    if dup:
        txt += f"\n⚠️ {esc(dup)}"

    await q.answer()
    await bot.send_message(uid, txt, reply_markup=post_kb(pid, page, flt))


@router.callback_query(F.data.startswith("prev:"))
async def prev_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, pid, page, flt = (q.data.split(":") + ["all"])[:4]

    r = await one("SELECT * FROM posts WHERE id=?", (int(pid),))
    if not r:
        return await q.answer("Пост удалён", show_alert=True)

    await q.answer("Показываю")

    try:
        await copy_media(uid, r["chat_id"], json.loads(r["msg_ids"]), render_caption(r))
    except Exception as e:
        await safe_send(uid, f"⚠️ Не показал: {esc(str(e))[:200]}")

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [B("📦 К посту", f"view:{pid}:{page}:{flt}")],
        [B("🗂 К очереди", f"planf:{flt}:{page}")]
    ])

    await bot.send_message(uid, "👆 Так уйдёт в канал.", reply_markup=kb)


@router.callback_query(F.data.startswith("cap:"))
async def cap_cb(q: CallbackQuery, state: FSMContext):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, pid, page, flt = (q.data.split(":") + ["all"])[:4]

    await state.set_state(AdminStates.waiting_caption)
    await state.update_data(cap_pid=int(pid), cap_page=page, cap_flt=flt)

    await q.answer()
    await show(q, "✏️ Пришли новый текст подписи.\n<code>-</code> — вообще без подписи.\n«отмена» — выход.", back_kb())


@router.message(AdminStates.waiting_caption, F.text)
async def cap_text(message: Message, state: FSMContext):
    uid = message.from_user.id
    if uid not in ALL_ADMINS:
        return

    t = message.text.strip()
    if t.lower() in ("отмена", "cancel"):
        await state.clear()
        return await message.answer("❌ Отменено.")

    d = await state.get_data()
    pid = d.get("cap_pid")
    await state.clear()

    if t == "-":
        await ex("UPDATE posts SET caption='',caption_html='' WHERE id=?", (pid,))
        txt = "✅ Подпись убрана."
    else:
        await ex("UPDATE posts SET caption=?,caption_html=? WHERE id=?", (t[:3000], esc(t[:3000]), pid))
        txt = "✅ Подпись обновлена."

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [B("👀 Предпросмотр", f"prev:{pid}:{d.get('cap_page',0)}:{d.get('cap_flt','all')}")],
        [B("🗂 К очереди", f"planf:{d.get('cap_flt','all')}:{d.get('cap_page',0)}")]
    ])

    await message.answer(txt, reply_markup=kb)


@router.callback_query(F.data.startswith("del:"))
async def del_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, pid, page, flt = (q.data.split(":") + ["all"])[:4]
    kb = InlineKeyboardMarkup(inline_keyboard=[[B("✅ Да", f"dely:{pid}:{page}:{flt}"), B("❌ Нет", f"planf:{flt}:{page}")]])

    await q.answer()
    await show(q, "🗑 Удалить пост из очереди?", kb)


@router.callback_query(F.data.startswith("dely:"))
async def dely_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, pid, page, flt = (q.data.split(":") + ["all"])[:4]

    await ex("DELETE FROM posts WHERE id=?", (int(pid),))
    await q.answer("Удалён")
    await audit(uid, "Удалён пост", f"ID: <code>{pid}</code>")

    q.data = f"planf:{flt}:{page}"
    await plan_cb(q)


@router.callback_query(F.data.startswith("mvnext:"))
@router.callback_query(F.data.startswith("mvend:"))
async def move_slot_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    act, pid, page, flt = (q.data.split(":") + ["all"])[:4]
    place = "end" if act == "mvend" else "near"
    slot = (await allocate_slots(1, place))[0]

    await ex("UPDATE posts SET slot=?,attempts=0 WHERE id=?", (slot, int(pid)))
    await q.answer(f"Перенесён на {fmt_time(slot, uid)}")
    await audit(uid, "Перенос поста", f"ID: <code>{pid}</code>\n{fmt_time(slot, uid)}")

    q.data = f"planf:{flt}:{page}"
    await plan_cb(q)


@router.callback_query(F.data.startswith("mvdate:"))
async def move_date_cb(q: CallbackQuery, state: FSMContext):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, pid, page, flt = (q.data.split(":") + ["all"])[:4]

    await state.set_state(AdminStates.waiting_move)
    await state.update_data(move_pid=int(pid), move_page=page, move_flt=flt)

    await q.answer()
    await show(
        q,
        "📅 Пришли дату и время (Саратов):\n<code>DD.MM.YYYY HH:MM</code>\n"
        "Пример: <code>25.11.2026 18:30</code>\nЗанятый слот сдвину автоматически.",
        back_kb()
    )


@router.message(AdminStates.waiting_move, F.text)
async def move_text(message: Message, state: FSMContext):
    uid = message.from_user.id
    if uid not in ALL_ADMINS:
        return

    if message.text.strip().lower() in ("отмена", "cancel"):
        await state.clear()
        return await message.answer("❌ Отменено.")

    try:
        dt = datetime.strptime(message.text.strip(), "%d.%m.%Y %H:%M").replace(tzinfo=TZ_CHANNEL)
        ts = int(dt.timestamp())
    except ValueError:
        return await message.answer("⚠️ Формат: <code>DD.MM.YYYY HH:MM</code>")

    if ts <= int(time.time()):
        return await message.answer("⚠️ Это время уже прошло.")

    d = await state.get_data()
    pid = d.get("move_pid")
    await state.clear()

    slot = await find_free(ts, pid)
    await ex("UPDATE posts SET slot=?,attempts=0 WHERE id=?", (slot, pid))

    extra = "\n🌙/🔁 Слот скорректирован (тишина или занятость)." if slot != ts else ""
    kb = InlineKeyboardMarkup(inline_keyboard=[[B("🗂 К очереди", f"planf:{d.get('move_flt','all')}:{d.get('move_page',0)}")]])

    await message.answer(f"✅ Перенесён на <b>{fmt_time(slot, uid)}</b>{extra}", reply_markup=kb)
    await audit(uid, "Перенос вручную", f"ID: <code>{pid}</code>\n{fmt_time(slot, uid)}")


# ============================ СБОЙНЫЕ ============================
@router.callback_query(F.data.startswith("fail:"))
async def failed_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    rows = await all_(
        "SELECT id,caption,media_type,attempts,status FROM posts "
        "WHERE status IN ('failed','uncertain') ORDER BY id DESC LIMIT 10"
    )

    txt = f"⚠️ <b>Сбойные посты: {await failed_count()}</b>\n━━━━━━━━━━\n"
    kb = []

    if not rows:
        txt += "✨ Пусто."

    for pid, cap, mt, att, st in rows:
        txt += f"\n#{pid} · {MEDIA_LABEL.get(mt or 'other','📦')} · попыток {att} · {esc(cap or '—')[:40]}"

        # ЕСЛИ uncertain, ПОВТОР ЗАПРЕЩЁН, ИНАЧЕ БУДЕТ ДУБЛЬ, БЛЯТЬ
        if st == "uncertain":
            kb.append([B(f"⚠️ #{pid}", "noop"), B("🗑", f"fd:{pid}")])
        else:
            kb.append([B(f"🔁 #{pid}", f"fx:{pid}"), B("🗑", f"fd:{pid}")])

    kb.append([B("⬅️ Назад", "m:main")])

    await q.answer()
    await show(q, txt, InlineKeyboardMarkup(inline_keyboard=kb))


@router.callback_query(F.data.startswith("fx:"))
async def retry_cb(q: CallbackQuery):
    if q.from_user.id not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    pid = int(q.data.split(":")[1])
    row = await one("SELECT status FROM posts WHERE id=?", (pid,))

    if not row or row["status"] != "failed":
        return await q.answer("Этот пост нельзя повторять, блядь.", show_alert=True)

    slot = (await allocate_slots(1))[0]
    await ex("UPDATE posts SET status='queued',attempts=0,slot=? WHERE id=?", (slot, pid))

    await q.answer("В очереди")
    await show(
        q,
        f"🔁 Пост #{pid} снова в очереди на {fmt_time(slot, q.from_user.id)}",
        back_kb("fail:0")
    )


@router.callback_query(F.data.startswith("fd:"))
async def faildel_cb(q: CallbackQuery):
    if q.from_user.id not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    await ex("DELETE FROM posts WHERE id=?", (int(q.data.split(":")[1]),))
    await q.answer("Удалён")

    q.data = "fail:0"
    await failed_cb(q)


# ============================ ИСТОРИЯ ============================
@router.callback_query(F.data.startswith("hist:"))
async def hist_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    page = max(0, int(q.data.split(":")[1]))
    per = 5

    total = (await one("SELECT COUNT(*) FROM sugg_posts WHERE status<>'draft'"))[0]
    pages = max(1, (total + per - 1) // per)
    page = min(page, pages - 1)

    rows = await all_(
        """SELECT s.id,s.status,s.caption,s.created_at,s.reject_reason,b.username,b.user_id,b.is_anon,b.status
           FROM sugg_posts s LEFT JOIN batches b ON b.id=s.batch_id WHERE s.status<>'draft'
           ORDER BY s.id DESC LIMIT ? OFFSET ?""",
        (per, page * per)
    )

    txt = "📜 <b>История предложки</b>\n━━━━━━━━━━\n"

    if not rows:
        txt += "✨ Пусто."

    lines = []
    for sid, st, cap, ts, reason, uname, uid2, anon, bst in rows:
        mark = {"accepted": "✅", "rejected": "❌", "pending": "⏳"}.get(st, "📝")
        if bst == "banned":
            mark = "🚫"

        who = "👻" if anon else (f"@{esc(uname)}" if uname else f"ID {uid2}")
        line = f"{mark} <b>#{sid}</b> · {fmt_time(ts, uid) if ts else '—'}\n{who}\n{esc(cap or 'без подписи')[:70]}"

        if st == "rejected" and reason:
            line += f"\nПричина: {esc(reason)}"

        lines.append(line)

    txt += "\n\n".join(lines)
    kb = []
    nav = []

    if page > 0:
        nav += [B("◀️", f"hist:{page-1}")]
    if page < pages - 1:
        nav += [B("▶️", f"hist:{page+1}")]
    if nav:
        kb.append(nav)

    kb.append([B(f"📄 {page+1}/{pages}", "noop")])
    kb.append([B("⬅️ Назад", "m:main")])

    await q.answer()
    await show(q, txt, InlineKeyboardMarkup(inline_keyboard=kb))


@router.callback_query(F.data.startswith("ph:"))
async def pubhist_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    page = max(0, int(q.data.split(":")[1]))
    per = 6

    total = (await one("SELECT COUNT(*) FROM published_history"))[0]
    pages = max(1, (total + per - 1) // per)
    page = min(page, pages - 1)

    rows = await all_(
        "SELECT id,published_at,caption_short,media_type,chat_id FROM published_history ORDER BY id DESC LIMIT ? OFFSET ?",
        (per, page * per)
    )

    txt = f"📣 <b>Публикации ({total})</b>\n━━━━━━━━━━\nМожно вернуть любой пост в очередь 🔁"
    kb = []

    for hid, ts, cap, mt, chat in rows:
        label = f"🔁 {fmt_time(ts, uid)} · {esc(cap or 'без подписи')[:18]}"
        kb.append([B(label, f"phre:{hid}:{page}") if chat else B("· " + label[2:], "noop")])

    nav = []
    if page > 0:
        nav += [B("◀️", f"ph:{page-1}")]
    if page < pages - 1:
        nav += [B("▶️", f"ph:{page+1}")]
    if nav:
        kb.append(nav)

    kb.append([B(f"📄 {page+1}/{pages}", "noop")])
    kb.append([B("⬅️ Назад", "m:main")])

    await q.answer()
    await show(q, txt, InlineKeyboardMarkup(inline_keyboard=kb))


@router.callback_query(F.data.startswith("phre:"))
async def republish_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    _, hid, page = q.data.split(":")
    r = await one("SELECT * FROM published_history WHERE id=?", (int(hid),))

    if not r or not r["chat_id"]:
        return await q.answer("Нет данных для повтора", show_alert=True)

    slot = (await allocate_slots(1, "end"))[0]

    # РУЧНОЙ ПОВТОР ПОМЕЧАЕМ КАК repeat, ЧТОБЫ ЗАЩИТА ОТ ДУБЛЕЙ НЕ ЗАБЛОКИРОВАЛА ЕГО
    await ex(
        """INSERT INTO posts(slot,caption,caption_html,source,author_id,chat_id,msg_ids,created_at,media_type,uniq,status)
           VALUES(?,?,?,?,?,?,?,?,?,?,'queued')""",
        (slot, r["caption"], r["caption_html"], "repeat", r["author_id"], r["chat_id"], r["msg_ids"],
         int(time.time()), r["media_type"], r["uniq"])
    )

    await q.answer("В очереди")
    await show(
        q,
        f"🔁 Пост снова в очереди\n🕒 {fmt_time(slot, uid)}",
        InlineKeyboardMarkup(inline_keyboard=[[B("🗂 Очередь", "planf:all:0")], [B("⬅️ Назад", f"ph:{page}")]])
    )

    await audit(uid, "Повтор публикации", f"История #{hid}\nСлот: {fmt_time(slot, uid)}")


@router.callback_query(F.data.startswith("log:"))
async def logs_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    page = max(0, int(q.data.split(":")[1]))
    per = 8

    total = (await one("SELECT COUNT(*) FROM audit_log"))[0]
    pages = max(1, (total + per - 1) // per)
    page = min(page, pages - 1)

    rows = await all_("SELECT ts,admin_id,action,details FROM audit_log ORDER BY id DESC LIMIT ? OFFSET ?", (per, page * per))

    txt = "🧾 <b>Журнал</b>\n━━━━━━━━━━\n"

    if not rows:
        txt += "✨ Пусто."

    lines = []
    for ts, aid, action, det in rows:
        who = "🤖" if not aid else ("👑" if aid == ADMIN_ID else "👤")
        lines.append(f"{who} <b>{esc(action)}</b>\n   {(det or '').replace(chr(10),' · ')}\n   🕒 {fmt_time(ts, uid)}")

    txt += "\n\n".join(lines)
    kb = []
    nav = []

    if page > 0:
        nav += [B("◀️", f"log:{page-1}")]
    if page < pages - 1:
        nav += [B("▶️", f"log:{page+1}")]
    if nav:
        kb.append(nav)

    kb.append([B(f"📄 {page+1}/{pages}", "noop")])
    kb.append([B("⬅️ Назад", "m:main")])

    await q.answer()
    await show(q, txt, InlineKeyboardMarkup(inline_keyboard=kb))


# ============================ СТАТИСТИКА / ОТЧЁТ ============================
async def collect_report(days=7):
    start = day_start(-(days - 1))
    sts = int(start.timestamp())

    rows = await all_("SELECT published_at,media_type,source FROM published_history WHERE published_at>=?", (sts,))

    per_day = {}
    for i in range(days):
        per_day[(start + timedelta(days=i)).date().isoformat()] = {
            "total": 0,
            "photo": 0,
            "video": 0,
            "animation": 0,
            "album": 0,
            "document": 0,
            "other": 0,
            "admin": 0,
            "sugg": 0,
        }

    per_hour = [0] * 24

    for ts, mt, src in rows:
        dt = datetime.fromtimestamp(ts, TZ_CHANNEL)
        key = dt.date().isoformat()
        per_hour[dt.hour] += 1

        if key in per_day:
            per_day[key]["total"] += 1
            per_day[key][mt if mt in ("photo", "video", "animation", "album", "document") else "other"] += 1

            if src in ("admin", "sugg"):
                per_day[key][src] += 1

    async def top(since, limit=5):
        return await all_(
            """SELECT b.user_id,b.username,COUNT(*) c FROM sugg_posts s JOIN batches b ON b.id=s.batch_id
               WHERE s.status='accepted' AND COALESCE(s.reviewed_at,0)>=? AND COALESCE(b.is_anon,0)=0
               GROUP BY b.user_id ORDER BY c DESC LIMIT ?""",
            (since, limit)
        )

    prev_start = int(day_start(-(2 * days - 1)).timestamp())

    return {
        "days": days,
        "start": start,
        "per_day": per_day,
        "per_hour": per_hour,
        "week_total": sum(d["total"] for d in per_day.values()),
        "prev_total": await published_between(prev_start, sts),
        "queue": await queue_count(),
        "total": await total_published(),
        "sugg": await sugg_stats(),
        "top": await top(sts),
        "top30": await top(int(day_start(-29).timestamp())),
        "blacklist": (await one("SELECT COUNT(*) FROM blacklist"))[0],
        "next_slot": (await one("SELECT MIN(slot) FROM posts WHERE status='queued'"))[0],
    }


REPORT_CSS = """*{margin:0;padding:0;box-sizing:border-box}
body{background:#05060f;color:#e8f6ff;font-family:'Segoe UI',Roboto,Arial,sans-serif;min-height:100vh;padding:36px 18px;
background-image:radial-gradient(circle at 12% 8%,rgba(0,240,255,.20),transparent 45%),radial-gradient(circle at 88% 12%,rgba(255,0,229,.18),transparent 45%),radial-gradient(circle at 50% 100%,rgba(120,0,255,.22),transparent 55%)}
body:before{content:"";position:fixed;inset:0;pointer-events:none;z-index:0;background-image:linear-gradient(rgba(0,240,255,.05) 1px,transparent 1px),linear-gradient(90deg,rgba(255,0,229,.05) 1px,transparent 1px);background-size:44px 44px}
.wrap{position:relative;z-index:1;max-width:1000px;margin:0 auto}.head{text-align:center;margin-bottom:34px}
.logo{font-size:44px;font-weight:900;letter-spacing:6px;color:#fff;text-shadow:0 0 8px #00f0ff,0 0 22px #00f0ff,0 0 46px #0090ff;animation:pulse 3.2s ease-in-out infinite}
.logo span{color:#ff3df2;text-shadow:0 0 8px #ff00e5,0 0 26px #ff00e5}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.82}}
.sub{margin-top:12px;color:#7fe9ff;letter-spacing:3px;font-size:13px;text-transform:uppercase}
.period{margin-top:10px;color:#9fb3c8;font-size:14px}
.line{height:2px;margin:26px 0;background:linear-gradient(90deg,transparent,#00f0ff,#ff00e5,transparent);box-shadow:0 0 14px #00f0ff}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:16px;margin-bottom:26px}
.card{background:rgba(10,16,32,.72);border:1px solid rgba(0,240,255,.35);border-radius:16px;padding:20px;box-shadow:0 0 18px rgba(0,240,255,.18)}
.card.pink{border-color:rgba(255,0,229,.38);box-shadow:0 0 18px rgba(255,0,229,.18)}
.card.lime{border-color:rgba(182,255,0,.35);box-shadow:0 0 18px rgba(182,255,0,.15)}
.card.violet{border-color:rgba(150,90,255,.4);box-shadow:0 0 18px rgba(150,90,255,.2)}
.klabel{font-size:12px;letter-spacing:2px;text-transform:uppercase;color:#8fb6cc}
.kval{font-size:40px;font-weight:800;margin-top:8px;color:#fff;text-shadow:0 0 12px #00f0ff,0 0 30px #0080ff}
.card.pink .kval{text-shadow:0 0 12px #ff00e5,0 0 30px #ff00e5}.card.lime .kval{text-shadow:0 0 12px #b6ff00}
.card.violet .kval{text-shadow:0 0 12px #965aff}.kfoot{margin-top:6px;font-size:12px;color:#7d94a8}
h2{font-size:18px;letter-spacing:4px;text-transform:uppercase;margin:30px 0 16px;color:#fff;text-shadow:0 0 10px #00f0ff}
h2.pink{text-shadow:0 0 10px #ff00e5}
.panel{background:rgba(8,12,26,.75);border:1px solid rgba(120,160,255,.18);border-radius:18px;padding:22px}
.chart{display:flex;align-items:flex-end;gap:10px;height:230px;padding:10px 4px 0}
.chart.hours{height:150px;gap:4px}
.col{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:flex-end;height:100%}
.bar{width:100%;max-width:64px;border-radius:10px 10px 4px 4px;position:relative;background:linear-gradient(180deg,#00f0ff,#0066ff 55%,#7a00ff);box-shadow:0 0 16px rgba(0,240,255,.65);min-height:6px}
.bar.hot{background:linear-gradient(180deg,#ff6bf3,#ff00e5 55%,#8a00ff);box-shadow:0 0 16px rgba(255,0,229,.7)}
.bar b{position:absolute;top:-22px;left:0;right:0;text-align:center;font-size:12px;color:#fff}
.day{margin-top:10px;font-size:11px;color:#8fb6cc}
table{width:100%;border-collapse:collapse;font-size:14px}
th,td{padding:11px 10px;text-align:center;border-bottom:1px solid rgba(120,160,255,.14)}
th{color:#7fe9ff;text-transform:uppercase;font-size:11px;letter-spacing:2px}
td:first-child,th:first-child{text-align:left}
.badge{display:inline-block;padding:4px 12px;border-radius:999px;font-size:12px;border:1px solid rgba(0,240,255,.45);color:#7fe9ff}
.badge.pink{border-color:rgba(255,0,229,.5);color:#ff9df5}.badge.lime{border-color:rgba(182,255,0,.5);color:#dcff8a}
.progress{height:14px;border-radius:999px;background:rgba(255,255,255,.07);overflow:hidden;margin-top:12px;border:1px solid rgba(0,240,255,.25)}
.progress i{display:block;height:100%;background:linear-gradient(90deg,#00f0ff,#b6ff00)}
.rows{display:flex;flex-direction:column;gap:10px}
.row{display:flex;justify-content:space-between;align-items:center;padding:12px 16px;border-radius:12px;background:rgba(255,255,255,.03);border:1px solid rgba(120,160,255,.12)}
.row span{color:#a9c3d6}.row b{color:#fff}
.two{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:18px}
.foot{margin-top:34px;text-align:center;color:#63798c;font-size:12px;letter-spacing:2px}.foot b{color:#00f0ff}"""


def build_html(d):
    pd = d["per_day"]
    mx = max([v["total"] for v in pd.values()] + [1])
    today = datetime.now(TZ_CHANNEL).date().isoformat()
    wd = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]

    bars, trows = [], []

    for key, v in pd.items():
        dt = datetime.fromisoformat(key)
        label = f"{wd[dt.weekday()]} {dt.strftime('%d.%m')}"
        pct = max(4, int(v["total"] / mx * 100))
        hot = " hot" if key == today else ""

        bars.append(
            f'<div class="col"><div class="bar{hot}" style="height:{pct}%"><b>{v["total"]}</b></div>'
            f'<div class="day">{label}</div></div>'
        )

        trows.append(
            f"<tr><td>{label}</td><td><b>{v['total']}</b></td><td>{v['photo']}</td><td>{v['video']}</td>"
            f"<td>{v['animation']}</td><td>{v['album']}</td><td>{v['admin']}</td><td>{v['sugg']}</td></tr>"
        )

    hmx = max(d["per_hour"] + [1])
    hbars = "".join(
        f'<div class="col"><div class="bar" style="height:{max(3,int(h/hmx*100))}%"><b>{h or ""}</b></div>'
        f'<div class="day">{i}</div></div>'
        for i, h in enumerate(d["per_hour"])
    )

    s = d["sugg"]
    diff = d["week_total"] - d["prev_total"]
    trend = f"+{diff}" if diff >= 0 else str(diff)

    def tops(rows):
        out = []
        for i, (uid, uname, cnt) in enumerate(rows, 1):
            medal = ["🥇", "🥈", "🥉", "▫️", "▫️"][min(i - 1, 4)]
            name = f"@{uname}" if uname else f"ID {uid}"
            out.append(f'<div class="row"><span>{medal} {esc(name)}</span><b>{cnt}</b></div>')
        return "".join(out) or '<div class="row"><span>Нет данных</span><b>0</b></div>'

    nxt = fmt_time(d["next_slot"]) if d["next_slot"] else "—"
    mode = "сетка " + ",".join(map(str, S("grid_hours"))) if S("grid") else f"каждые {S('interval_min')} мин"

    body = (
        '<div class="wrap"><div class="head"><div class="logo">TETO<span>POSTIT</span></div>'
        '<div class="sub">neon analytics report</div>'
        f'<div class="period">{d["start"].strftime("%d.%m.%Y")} — {datetime.now(TZ_CHANNEL).strftime("%d.%m.%Y")} · Саратов</div></div>'
        '<div class="line"></div><div class="grid">'
        f'<div class="card"><div class="klabel">Постов за {d["days"]} дней</div><div class="kval">{d["week_total"]}</div><div class="kfoot">к прошлой неделе: {trend}</div></div>'
        f'<div class="card pink"><div class="klabel">Всего опубликовано</div><div class="kval">{d["total"]}</div><div class="kfoot">за всё время</div></div>'
        f'<div class="card lime"><div class="klabel">В очереди</div><div class="kval">{d["queue"]}</div><div class="kfoot">следующий: {nxt}</div></div>'
        f'<div class="card violet"><div class="klabel">Предложка ждёт</div><div class="kval">{s["pending"]}</div><div class="kfoot">новых за неделю: {s["week_new"]}</div></div>'
        '</div><h2>Публикации по дням</h2><div class="panel"><div class="chart">' + "".join(bars) + '</div></div>'
        '<h2 class="pink">Активность по часам</h2><div class="panel"><div class="chart hours">' + hbars + '</div></div>'
        '<h2>Детализация</h2><div class="panel"><table><tr><th>День</th><th>Всего</th><th>Фото</th><th>Видео</th>'
        '<th>Гиф</th><th>Альбом</th><th>Админ</th><th>Предложка</th></tr>' + "".join(trows) + '</table></div>'
        '<h2 class="pink">Предложка</h2><div class="two"><div class="panel"><div class="rows">'
        f'<div class="row"><span>✅ Принято всего</span><b>{s["accepted"]}</b></div>'
        f'<div class="row"><span>❌ Отклонено всего</span><b>{s["rejected"]}</b></div>'
        f'<div class="row"><span>⏳ На рассмотрении</span><b>{s["pending"]}</b></div>'
        f'<div class="row"><span>🚫 В ЧС</span><b>{d["blacklist"]}</b></div></div></div>'
        f'<div class="panel"><div class="klabel">Процент одобрения</div><div class="kval" style="font-size:34px">{s["rate"]}%</div>'
        f'<div class="progress"><i style="width:{s["rate"]}%"></i></div>'
        f'<div style="margin-top:16px"><span class="badge">принято: {s["week_acc"]}</span> '
        f'<span class="badge pink">отклонено: {s["week_rej"]}</span> <span class="badge lime">заявок: {s["total"]}</span></div></div></div>'
        '<h2>Топ авторов недели</h2><div class="panel"><div class="rows">' + tops(d["top"]) + '</div></div>'
        '<h2 class="pink">Топ авторов за 30 дней</h2><div class="panel"><div class="rows">' + tops(d["top30"]) + '</div></div>'
        '<h2>Режим работы</h2><div class="panel"><div class="rows">'
        f'<div class="row"><span>🌙 Тихие часы</span><b>{S("quiet_from"):02d}:00 — {S("quiet_to"):02d}:00</b></div>'
        f'<div class="row"><span>⏱ Расписание</span><b>{mode}</b></div>'
        f'<div class="row"><span>📍 Новые посты</span><b>{"в конец" if S("place")=="end" else "ближайший слот"}</b></div>'
        f'<div class="row"><span>🔔 Напоминание об очереди</span><b>при ≤ {S("low_threshold")}</b></div>'
        '<div class="row"><span>🖼 Хранение медиа</span><b>только message_id, без скачивания</b></div>'
        '</div></div>'
        f'<div class="foot">Сгенерировано <b>{datetime.now(TZ_CHANNEL).strftime("%d.%m.%Y %H:%M")}</b> · TETO POSTIT</div></div>'
    )

    return (
        "<!DOCTYPE html><html lang='ru'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        "<title>TETO POSTIT · Neon Report</title><style>" + REPORT_CSS + "</style></head><body>" + body + "</body></html>"
    )


async def send_report(chat_id):
    d = await collect_report(7)
    data = build_html(d).encode("utf-8")
    name = f"teto_report_{datetime.now(TZ_CHANNEL).strftime('%Y-%m-%d_%H%M')}.html"

    try:
        await bot.send_document(
            chat_id,
            BufferedInputFile(data, filename=name),
            caption=f"📄 <b>Отчёт готов</b>\n🗓 За 7 дней: <b>{d['week_total']}</b>\n📦 В очереди: <b>{d['queue']}</b>"
        )
        return True
    except Exception:
        log.exception("Отчёт не отправлен")
        return False


async def send_backup(chat_id):
    def grab(c):
        c.commit()
        with open(DB_PATH, "rb") as f:
            return f.read()

    data = await db(grab)
    name = f"teto_backup_{datetime.now(TZ_CHANNEL).strftime('%Y-%m-%d_%H%M')}.db"

    try:
        await bot.send_document(
            chat_id,
            BufferedInputFile(data, filename=name),
            caption=f"💾 Бэкап базы · {len(data)//1024} КБ\nОчередь: {await queue_count()}"
        )
        return True
    except Exception:
        return False


@router.callback_query(F.data.startswith("st:"))
async def stats_cb(q: CallbackQuery):
    uid = q.from_user.id
    if uid not in ALL_ADMINS:
        return await q.answer("Нет доступа", show_alert=True)

    act = q.data.split(":")[1]

    if act == "report":
        await q.answer("Генерирую...")
        if not await send_report(uid):
            await safe_send(uid, "⚠️ Не удалось сформировать отчёт.")
        return

    await q.answer()

    if act == "days":
        d = await collect_report(7)
        wd = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]
        lines = [
            f"<b>{wd[datetime.fromisoformat(k).weekday()]} {datetime.fromisoformat(k).strftime('%d.%m')}</b> — {v['total']} "
            + "▰" * min(v["total"], 12)
            for k, v in d["per_day"].items()
        ]
        return await show(
            q,
            "📈 <b>По дням</b>\n━━━━━━━━━━\n" + "\n".join(lines) +
            f"\n\nИтого: <b>{d['week_total']}</b> (прошлая неделя: {d['prev_total']})",
            stats_kb()
        )

    if act == "hours":
        d = await collect_report(7)
        lines = [f"<code>{i:02d}</code> {'▰' * min(h, 15)} {h}" for i, h in enumerate(d["per_hour"]) if h]
        return await show(
            q,
            "🕐 <b>Активность по часам</b> (Саратов)\n━━━━━━━━━━\n" + ("\n".join(lines) or "Пусто"),
            stats_kb()
        )

    if act == "top":
        d = await collect_report(7)

        def fmt(rows):
            return "\n".join(
                f"{i}. {('@'+u) if u else 'ID '+str(uid2)} — <b>{c}</b>"
                for i, (uid2, u, c) in enumerate(rows, 1)
            ) or "Нет данных"

        return await show(
            q,
            "🏆 <b>Топ авторов</b>\n━━━━━━━━━━\n<b>За 7 дней:</b>\n" + fmt(d["top"]) +
            "\n\n<b>За 30 дней:</b>\n" + fmt(d["top30"]),
            stats_kb()
        )

    s = await sugg_stats()
    await show(
        q,
        f"📥 <b>Предложка</b>\n━━━━━━━━━━\nВсего: <b>{s['total']}</b>\n⏳ {s['pending']} · ✅ {s['accepted']} · ❌ {s['rejected']}\n"
        f"🚫 В ЧС: <b>{s['banned']}</b>\n\nЗа 7 дней: новых <b>{s['week_new']}</b>, принято <b>{s['week_acc']}</b>, "
        f"отклонено <b>{s['week_rej']}</b>\n📊 Одобрение: <b>{s['rate']}%</b>",
        stats_kb()
    )


# ============================ КОМАНДЫ ============================
@router.message(Command("help"))
async def cmd_help(message: Message):
    if message.from_user.id in ALL_ADMINS:
        await message.answer(
            "ℹ️ Медиа не скачивается — копии по message_id.\n"
            "/report /stats /cleanup /backup /ban /unban /id\nКидай медиа пачкой — станет в очередь.",
            reply_markup=back_kb()
        )


@router.message(Command("report"))
async def cmd_report(message: Message):
    if message.from_user.id in ALL_ADMINS:
        await message.answer("⏳ Собираю отчёт...")
        await send_report(message.from_user.id)


@router.message(Command("stats"))
async def cmd_stats(message: Message):
    if message.from_user.id in ALL_ADMINS:
        await message.answer(await stats_text(), reply_markup=stats_kb())


@router.message(Command("backup"))
async def cmd_backup(message: Message):
    if message.from_user.id in ALL_ADMINS:
        await send_backup(message.from_user.id)


@router.message(Command("cleanup"))
async def cmd_cleanup(message: Message):
    if message.from_user.id in ALL_ADMINS:
        res = await cleanup_old()
        await message.answer(f"🧹 {res}", reply_markup=back_kb())


@router.message(Command("id"))
async def cmd_id(message: Message):
    if message.from_user.id not in ALL_ADMINS:
        return

    r = message.reply_to_message
    fwd = getattr(r, "forward_from", None) if r else None

    if fwd:
        return await message.answer(f"ID: <code>{fwd.id}</code>")

    await message.answer(f"Твой ID: <code>{message.from_user.id}</code>\nЧат: <code>{message.chat.id}</code>")


@router.message(Command("ban"))
async def cmd_ban(message: Message, state: FSMContext):
    uid = message.from_user.id
    if uid not in ALL_ADMINS:
        return

    args = message.text.split(maxsplit=1)
    target, reason = None, "Причина не указана"

    if len(args) > 1:
        parts = args[1].split(maxsplit=1)
        if parts[0].isdigit():
            target = int(parts[0])
            reason = parts[1] if len(parts) > 1 else reason

    if target is None and message.reply_to_message:
        fwd = getattr(message.reply_to_message, "forward_from", None)
        if fwd:
            target = fwd.id

    if target is None:
        await state.set_state(AdminStates.waiting_ban)
        return await message.answer("🚫 Пришли: <code>/ban ID причина</code> или ответь на пересланное сообщение.")

    if target in ALL_ADMINS:
        return await message.answer("⚠️ Админа нельзя.")

    await block_user(target, str(target), reason, uid)
    await message.answer(f"🚫 Забанен <code>{target}</code>\n{esc(reason)}")
    await audit(uid, "Бан", f"ID: <code>{target}</code>\n{esc(reason)}")


@router.message(AdminStates.waiting_ban, F.text)
async def ban_text(message: Message, state: FSMContext):
    if message.from_user.id not in ALL_ADMINS:
        return

    await state.clear()
    parts = message.text.strip().split(maxsplit=1)

    if not parts[0].isdigit():
        return await message.answer("⚠️ Нужен ID числом.")

    target = int(parts[0])
    if target in ALL_ADMINS:
        return await message.answer("⚠️ Админа нельзя.")

    reason = parts[1] if len(parts) > 1 else "Причина не указана"
    await block_user(target, str(target), reason, message.from_user.id)
    await message.answer(f"🚫 Забанен <code>{target}</code>")


@router.message(Command("unban"))
async def cmd_unban(message: Message):
    if message.from_user.id not in ALL_ADMINS:
        return

    parts = message.text.split()
    if len(parts) < 2 or not parts[1].isdigit():
        return await message.answer("Формат: <code>/unban ID</code>")

    await ex("DELETE FROM blacklist WHERE user_id=?", (int(parts[1]),))
    await message.answer(f"🔓 Разбанен <code>{parts[1]}</code>")


# ============================ НИЖНЯЯ КЛАВИАТУРА ============================
@router.message(F.text.in_({"🏠 Гл. Меню", "🏠 Главное меню", "🏡 Гл. Меню"}))
async def rk_main(message: Message, state: FSMContext):
    if message.from_user.id in ALL_ADMINS:
        await cmd_start(message, state)


@router.message(F.text == "🗂 План")
async def rk_plan(message: Message):
    if message.from_user.id in ALL_ADMINS:
        await message.answer(
            "🗂 Контент-план",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [B("🗂 Открыть", "planf:all:0")],
                [B(f"📥 Ожидают ({await pending_count()})", "pend:0")]
            ])
        )


@router.message(F.text == "📊 Статистика")
async def rk_stats(message: Message):
    if message.from_user.id in ALL_ADMINS:
        await message.answer(await stats_text(), reply_markup=stats_kb())


@router.message(F.text == "ℹ️ Помощь")
async def rk_help(message: Message):
    await cmd_help(message)


@router.message(F.text == "🚫 Черный список 🚫")
async def rk_bl(message: Message):
    if message.from_user.id in ALL_ADMINS:
        await message.answer(*(await blacklist_view()))


@router.message(F.text.in_({"⏸ Пауза постинга", "▶️ Возобновить постинг", "Пауза постинга ⏸", "Возобновить постинг ▶️"}))
async def rk_pause(message: Message):
    if message.from_user.id not in ALL_ADMINS:
        return

    await set_setting("paused", not S("paused"))
    await message.answer(
        f"Постинг {'на паузе ⏸' if S('paused') else 'возобновлён ▶️'}",
        reply_markup=reply_kb(S("paused"))
    )
    await audit(message.from_user.id, "Пауза" if S("paused") else "Возобновлён", "")


@router.message(F.text.in_({"🔽 Скрыть клавиатуру", "🔽 Скрыть клавиатуру 🔽"}))
async def rk_hide(message: Message):
    if message.from_user.id in ALL_ADMINS:
        await message.answer("Клавиатура скрыта. Вернуть — /start", reply_markup=ReplyKeyboardRemove())


# ============================ ПУБЛИКАЦИЯ ============================
FATAL = (
    "message to copy not found",
    "message not found",
    "chat not found",
    "wrong file identifier",
    "not enough rights",
    "bot was kicked",
    "have no rights",
    "message_id_invalid",
    "blocked by the user",
)


async def finalize_published(p, ids, note="Пост опубликован", notify_admin=None):
    """
    ФИНАЛИЗИРУЕМ ПОСТ: УДАЛЯЕМ ИЗ ОЧЕРЕДИ И ПИШЕМ В ИСТОРИЮ.
    ЕСЛИ ИСТОРИЯ УЖЕ ЕСТЬ, НЕ СОЗДАЁМ ЕЁ ВТОРОЙ РАЗ, ИНАЧЕ БУДЕТ ХУЙНЯ.
    """
    now = int(time.time())

    def finish(c):
        if c.execute("SELECT id FROM published_history WHERE post_id=?", (p["id"],)).fetchone():
            c.execute("DELETE FROM posts WHERE id=?", (p["id"],))
            return 0

        c.execute("DELETE FROM posts WHERE id=?", (p["id"],))
        c.execute(
            """INSERT INTO published_history(post_id,published_at,source,author_id,media_type,media_count,
                                             caption_short,caption,caption_html,chat_id,msg_ids,uniq)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
            (p["id"], now, p["source"], p["author_id"], p["media_type"] or "other", len(ids),
             (p["caption"] or "")[:120], p["caption"], p["caption_html"], p["chat_id"], p["msg_ids"], p["uniq"])
        )
        return 1

    inserted = await db(finish)
    if not inserted:
        return False

    await set_setting("pub_total", int(S("pub_total") or 0) + 1)

    if notify_admin is None:
        notify_admin = bool(S("notify_publish"))

    await audit(
        0,
        note,
        f"ID: <code>{p['id']}</code> · {MEDIA_LABEL.get(p['media_type'] or 'other', '📦')}",
        notify=notify_admin
    )

    if p["source"] == "sugg" and p["author_id"] and S("notify_user_publish"):
        await safe_send(p["author_id"], "🎉 Твой арт вышел в канале!")

    return True


async def publish_post(p):
    """
    САМА ПУБЛИКАЦИЯ.
    СНАЧАЛА РЕШАЕМ, МОЖНО ЛИ ЭТОТ УЁБОК ВООБЩЕ СЮДА ПУСКАТЬ.
    ПОТОМ КОПИРУЕМ МЕДИА И ТОЛЬКО ПОТОМ ФИНАЛИЗИРУЕМ.
    """
    ids = json.loads(p["msg_ids"])

    # ЕСЛИ ЭТО НЕ РУЧНОЙ ПОВТОР И ТАКОЙ МЕДИА УЖЕ БЫЛ — ВЫКИДЫВАЕМ НАХУЙ
    if p["uniq"] and p["source"] != "repeat":
        dup = await one("SELECT id FROM published_history WHERE uniq=? LIMIT 1", (p["uniq"],))
        if dup:
            await ex("DELETE FROM posts WHERE id=?", (p["id"],))
            await audit(0, "Дубль выкинут", f"ID: <code>{p['id']}</code> уже публиковался", notify=False)
            return False

    sent = await copy_media(CHANNEL_ID, p["chat_id"], ids, render_caption(p))

    # ЕСЛИ API НЕ ВЕРНУЛ НОМЕРА, НО ОШИБКИ НЕТ, СЧИТАЕМ ЧТО ЧТО-ТО УШЛО
    if not sent:
        sent = [0]

    try:
        await finalize_published(p, ids)
    except Exception as e:
        # ЕСЛИ МЕДИА УЖЕ В КАНАЛЕ, А БАЗА СДОХЛА, НАДО ОБ ЭТОМ ЗНАТЬ
        raise PublishError(str(e), sent, e)

    return True


async def mark_failed(p, err, sent_ids=None):
    """
    ЕСЛИ ВСЁ ПОШЛО ПО ПИЗДЕ, ПИШЕМ СБОЙ.
    ЕСЛИ ЧТО-ТО УЖЕ УШЛО В КАНАЛ, ПОВТОР ЗАПРЕЩЁН, ЧТОБЫ НЕ БЫЛО ДУБЛЕЙ.
    """
    status = "uncertain" if sent_ids else "failed"
    await ex("UPDATE posts SET status=? WHERE id=?", (status, p["id"]))

    if sent_ids:
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [B("🗑 Удалить", f"fd:{p['id']}")]
        ])

        if sent_ids == [0]:
            sent_txt = "ID НЕ ПОЛУЧЕН, НО ЧТО-ТО МОГЛО УШЛО"
        else:
            sent_txt = ", ".join(map(str, sent_ids))

        txt = (
            f"⛔ <b>Пост #{p['id']} — НЕЯСНО, БЛЯТЬ</b>\n"
            f"{esc(str(err))[:250]}\n\n"
            f"⚠️ В канал уже могло уехать: <code>{sent_txt}</code>\n"
            f"НЕ ЖМИ ПОВТОР, ИНАЧЕ БУДУТ ДУБЛИ, СУКА."
        )
    else:
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [B("🔁 Повторить", f"fx:{p['id']}"), B("🗑 Удалить", f"fd:{p['id']}")]
        ])

        txt = f"⛔ <b>Пост #{p['id']} не вышел</b>\n{esc(str(err))[:250]}"

    await safe_send(ADMIN_ID, txt, kb)
    await audit(0, "Пост помечен сбойным", f"ID: {p['id']} · status={status}\n{esc(str(err))[:200]}")


async def publisher_loop():
    """
    ГЛАВНЫЙ ПЛАНИРОВЩИК.
    ОН СНАЧАЛА ЗАБИРАЕТ ПОСТ В 'publishing', И ТОЛЬКО ПОТОМ ДРОЧИТ КАНАЛ.
    ЕСЛИ ПОСЛЕ ОТПРАВКИ ВСЁ СДОХЛО, НЕ НАДО СЛЕПО ПОВТОРЯТЬ И ПЛОДИТЬ ДУБЛИ.
    """
    log.info("Планировщик запущен")

    while True:
        try:
            if S("paused") or is_quiet_ts(int(time.time())):
                await asyncio.sleep(LOOP_SLEEP if S("paused") else 60)
                continue

            now = int(time.time())
            p = await one(
                "SELECT * FROM posts WHERE status='queued' AND slot<=? ORDER BY slot LIMIT 1",
                (now,)
            )

            if not p:
                await asyncio.sleep(LOOP_SLEEP)
                continue

            # ЖЁСТКО ЗАБИРАЕМ ПОСТ В ПУБЛИКАЦИЮ. ЕСЛИ ЕГО КТО-ТО УЖЕ СТЫРИЛ — ИДЁМ НАХУЙ
            claimed = await db(lambda c: c.execute(
                "UPDATE posts SET status='publishing', attempts=COALESCE(attempts,0)+1 "
                "WHERE id=? AND status='queued'",
                (p["id"],)
            ).rowcount)

            if not claimed:
                continue

            try:
                await publish_post(p)
                await asyncio.sleep(PUBLISH_GAP)

            except PublishError as e:
                # ЕСЛИ ЧТО-ТО УЖЕ УШЛО В КАНАЛ, ЗАКРЫВАЕМ КАК ОПУБЛИКОВАННОЕ
                if e.sent_ids:
                    try:
                        await safe_send(
                            ADMIN_ID,
                            f"⚠️ <b>Пост #{p['id']}</b> частично ушёл в канал, блядь.\n"
                            f"{esc(str(e))[:200]}\n"
                            f"Я закрываю его как опубликованный, чтобы не было дублей."
                        )

                        await finalize_published(
                            p,
                            json.loads(p["msg_ids"]),
                            "⚠️ Опубликовано с ошибкой",
                            notify_admin=False
                        )

                        await asyncio.sleep(PUBLISH_GAP)

                    except Exception as e2:
                        await mark_failed(p, e2, e.sent_ids)

                # ЕСЛИ ЭТО ПРОСТО ФЛУДЛИМИТ И НИЧЕГО НЕ УШЛО, МОЖНО ОСТОРОЖНО ПЕРЕЗАПИСАТЬ
                elif isinstance(e.original, TelegramRetryAfter):
                    delay = int(getattr(e.original, "retry_after", 30)) + 2
                    new_slot = shift_out_of_quiet(int(time.time()) + delay)
                    await ex(
                        "UPDATE posts SET status='queued', slot=? WHERE id=?",
                        (new_slot, p["id"])
                    )
                    await asyncio.sleep(delay)

                # ЛЮБАЯ ДРУГАЯ ХУЙНЯ БЕЗ ПОДТВЕРЖДЕНИЯ ОТПРАВКИ — В СБОЙ
                else:
                    await mark_failed(p, e, e.sent_ids)
                    await asyncio.sleep(PUBLISH_GAP)

            except TelegramRetryAfter as e:
                delay = int(e.retry_after) + 2
                new_slot = shift_out_of_quiet(int(time.time()) + delay)
                await ex(
                    "UPDATE posts SET status='queued', slot=? WHERE id=?",
                    (new_slot, p["id"])
                )
                await asyncio.sleep(delay)

            except Exception as e:
                await mark_failed(p, e, None)
                await asyncio.sleep(PUBLISH_GAP)

        except asyncio.CancelledError:
            raise

        except Exception as e:
            log.error("Сбой планировщика: %s", e)
            await asyncio.sleep(LOOP_SLEEP)


async def cleanup_old():
    """
    ЧИСТИМ СТАРОЕ ДЕРЬМО, ЧТОБЫ БАЗА НЕ ЗАРОСЛА ПЫЛЬЮ.
    """
    now = int(time.time())

    def fn(c):
        s = c.execute(
            "DELETE FROM sugg_posts WHERE status='rejected' AND COALESCE(reviewed_at,created_at,0)>0 AND COALESCE(reviewed_at,created_at,0)<?",
            (now - CLEANUP_REJECTED_DAYS * 86400,)
        ).rowcount or 0

        c.execute("DELETE FROM batches WHERE id NOT IN (SELECT DISTINCT batch_id FROM sugg_posts WHERE batch_id IS NOT NULL)")

        d = c.execute("DELETE FROM posts WHERE status='draft' AND created_at<?", (now - 86400,)).rowcount or 0
        d += c.execute("DELETE FROM sugg_posts WHERE status='draft' AND created_at<?", (now - 86400,)).rowcount or 0

        l = c.execute("DELETE FROM audit_log WHERE ts<?", (now - CLEANUP_LOGS_DAYS * 86400,)).rowcount or 0
        h = c.execute("DELETE FROM published_history WHERE published_at<?", (now - CLEANUP_HISTORY_DAYS * 86400,)).rowcount or 0

        return {"sugg": s, "logs": l, "hist": h, "drafts": d}

    return await db(fn)


async def maintenance_loop():
    """
    ФОНОВЫЙ УБОРЩИК: ПЕРЕНОСИТ НОЧНЫЕ ПОСТЫ, НЫТЬ ПРО ОЧЕРЕДЬ, БЭКАПИТ.
    """
    log.info("Обслуживание запущено")

    while True:
        try:
            now = int(time.time())

            if now - int(S("last_sweep")) >= SWEEP_EVERY:
                moved = await reschedule_quiet_posts()
                await set_setting("last_sweep", now)

                if moved:
                    await audit(0, "🌙 Ночные посты перенесены", f"Количество: <b>{len(moved)}</b>")

            q = await queue_count()
            if q <= int(S("low_threshold")) and now - int(S("last_low_notify")) >= int(S("low_every")):
                await set_setting("last_low_notify", now)

                txt = (
                    "🚨 <b>ОЧЕРЕДЬ ПУСТАЯ</b>\nКанал стоит, закинь постов 🙏"
                    if q == 0 else
                    f"⚠️ <b>ОЧЕРЕДЬ ЗАКАНЧИВАЕТСЯ</b>\nОсталось: <b>{q}</b>"
                )

                await safe_send(ADMIN_ID, txt, InlineKeyboardMarkup(inline_keyboard=[[B("🗂 Очередь", "planf:all:0")]]))

            if now - int(S("last_cleanup")) >= CLEANUP_EVERY:
                res = await cleanup_old()
                await set_setting("last_cleanup", now)

                if any(res.values()):
                    await audit(0, "🧹 Автоочистка", str(res))

            if S("autobackup") and now - int(S("last_backup")) >= BACKUP_EVERY:
                if await send_backup(ADMIN_ID):
                    await set_setting("last_backup", now)

            pend = await pending_count()
            if pend and now - int(S("last_pend_notify") or 0) >= 21600:
                await set_setting("last_pend_notify", now)
                await safe_send(
                    ADMIN_ID,
                    f"📥 Необработанных предложок: <b>{pend}</b>",
                    InlineKeyboardMarkup(inline_keyboard=[[B("📥 Разобрать", "pend:0")]])
                )

        except asyncio.CancelledError:
            raise

        except Exception as e:
            log.error("Сбой обслуживания: %s", e)
            await asyncio.sleep(60)


@router.callback_query(F.data == "noop")
async def noop(q: CallbackQuery):
    await q.answer()


@router.callback_query()
async def stale(q: CallbackQuery):
    try:
        await q.answer("🔄 Кнопка устарела. Обнови: /start", show_alert=True)
    except Exception:
        pass


async def main():
    if not TOKEN or TOKEN == "ВСТАВЬ_СЮДА":
        raise RuntimeError("Нет токена")

    await init_db()

    moved = await reschedule_quiet_posts()
    if moved:
        log.info("Перенесено из тишины: %s", len(moved))

    tasks = [asyncio.create_task(publisher_loop()), asyncio.create_task(maintenance_loop())]

    try:
        await bot.delete_webhook(drop_pending_updates=True)
        await dp.start_polling(bot, allowed_updates=["message", "callback_query"])
    finally:
        for t in tasks:
            t.cancel()

        await asyncio.gather(*tasks, return_exceptions=True)
        await bot.session.close()

        if _con:
            _con.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass