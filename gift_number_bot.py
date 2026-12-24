import os
import re
import uuid
import html
import random
import shutil
import sqlite3
import asyncio
from datetime import datetime
from typing import Optional

from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    Message,
    CallbackQuery,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    FSInputFile,
)
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.errors import (
    FloodWaitError,
    SessionPasswordNeededError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
    PasswordHashInvalidError,
)

# ==============================================================================
# 1. إعدادات البوت والبيئة
# ==============================================================================
BOT_TOKEN = os.getenv("GIFT_BOT_TOKEN", "").strip()
API_ID = int(os.getenv("API_ID", "0") or "0")
API_HASH = os.getenv("API_HASH", "").strip()
BOT_USERNAME = os.getenv("GIFT_BOT_USERNAME", "arqamfree_bot").strip().lstrip("@")
BOT_CHANNEL = os.getenv("BOT_CHANNEL", "@YourChannel").strip()
DB_PATH = os.getenv("GIFT_DB_PATH", "gift_numbers.db").strip()
PORT = int(os.getenv("PORT", "10000") or "10000")

_raw_admins = os.getenv("ADMIN_IDS", "")
ADMIN_IDS: set[int] = {
    int(x.strip()) for x in _raw_admins.split(",") if x.strip().isdigit()
}


def is_admin(uid: Optional[int]) -> bool:
    return bool(uid and uid in ADMIN_IDS)


DEVICE_PROFILES = [
    {
        "device_model": "iPhone 15 Pro",
        "system_version": "iOS 17.6.1",
        "app_version": "10.14.5",
        "lang_code": "ar",
        "system_lang_code": "ar-SA",
    },
    {
        "device_model": "iPhone 14",
        "system_version": "iOS 17.5.1",
        "app_version": "10.13.2",
        "lang_code": "en",
        "system_lang_code": "en-US",
    },
    {
        "device_model": "Samsung Galaxy S24 Ultra",
        "system_version": "Android 14 (SDK 34)",
        "app_version": "10.14.3",
        "lang_code": "ar",
        "system_lang_code": "ar-AE",
    },
    {
        "device_model": "Pixel 8 Pro",
        "system_version": "Android 14 (SDK 34)",
        "app_version": "10.12.8",
        "lang_code": "en",
        "system_lang_code": "en-GB",
    },
    {
        "device_model": "iPad Pro 12.9",
        "system_version": "iPadOS 17.6",
        "app_version": "10.14.1",
        "lang_code": "ar",
        "system_lang_code": "ar-SA",
    },
    {
        "device_model": "MacBook Pro 16",
        "system_version": "macOS 14.6.1",
        "app_version": "10.14.4",
        "lang_code": "en",
        "system_lang_code": "en-US",
    },
]


def _build_device_kwargs() -> dict:
    """توليد بصمة جهاز عشوائية لكل محاولة تسجيل دخول."""
    base = random.choice(DEVICE_PROFILES)
    minor = random.randint(0, 9)
    app_ver = f"{base['app_version']}.{minor}" if base["app_version"].count(".") == 1 else base["app_version"]
    return {
        "device_model": f"{base['device_model']} ({uuid.uuid4().hex[:4].upper()})",
        "system_version": base["system_version"],
        "app_version": app_ver,
        "lang_code": base["lang_code"],
        "system_lang_code": base["system_lang_code"],
    }


def _create_telethon_client(session_string: str = "", device_kwargs: Optional[dict] = None) -> TelegramClient:
    kwargs = device_kwargs or _build_device_kwargs()
    return TelegramClient(
        StringSession(session_string),
        API_ID,
        API_HASH,
        device_model=kwargs["device_model"],
        system_version=kwargs["system_version"],
        app_version=kwargs["app_version"],
        lang_code=kwargs["lang_code"],
        system_lang_code=kwargs["system_lang_code"],
    )


# ==============================================================================
# 2. حالة الذاكرة المؤقتة والمراقبين
# ==============================================================================
pending_admin_logins: dict[int, dict] = {}
awaiting_db_restore: set[int] = set()
active_watchers: dict[str, TelegramClient] = {}
watcher_tasks: dict[str, asyncio.Task] = {}
broadcast_locks: dict[str, asyncio.Lock] = {}
restore_lock = asyncio.Lock()


def _get_lock(token: str) -> asyncio.Lock:
    lock = broadcast_locks.get(token)
    if not lock:
        lock = asyncio.Lock()
        broadcast_locks[token] = lock
    return lock


# ==============================================================================
# 3. قاعدة البيانات (SQLite) + التوافق مع النسخ السابقة
# ==============================================================================
def _ensure_db_dir():
    parent = os.path.dirname(os.path.abspath(DB_PATH))
    if parent:
        os.makedirs(parent, exist_ok=True)


def init_db():
    _ensure_db_dir()
    conn = sqlite3.connect(DB_PATH)
    try:
        c = conn.cursor()
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS gift_numbers (
                token TEXT PRIMARY KEY,
                phone TEXT NOT NULL,
                session_string TEXT NOT NULL,
                status TEXT DEFAULT 'available',
                captured_code TEXT DEFAULT NULL,
                baseline_msg_id INTEGER DEFAULT 0,
                created_at TEXT
            )
            """
        )
        cols = [r[1] for r in c.execute("PRAGMA table_info(gift_numbers)").fetchall()]
        if "baseline_msg_id" not in cols:
            c.execute("ALTER TABLE gift_numbers ADD COLUMN baseline_msg_id INTEGER DEFAULT 0")

        c.execute(
            """
            CREATE TABLE IF NOT EXISTS gift_waitlist (
                token TEXT,
                user_id INTEGER,
                joined_at TEXT,
                PRIMARY KEY (token, user_id)
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def save_gift_number(token: str, phone: str, session_string: str, baseline_msg_id: int = 0):
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute(
            "INSERT OR REPLACE INTO gift_numbers "
            "(token, phone, session_string, status, captured_code, baseline_msg_id, created_at) "
            "VALUES (?, ?, ?, 'available', NULL, ?, ?)",
            (token, phone, session_string, int(baseline_msg_id or 0), datetime.utcnow().isoformat()),
        )
        conn.commit()
    finally:
        conn.close()


def set_baseline_msg_id(token: str, msg_id: int):
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute(
            "UPDATE gift_numbers SET baseline_msg_id = ? WHERE token = ? AND (baseline_msg_id IS NULL OR baseline_msg_id = 0)",
            (int(msg_id), token),
        )
        conn.commit()
    finally:
        conn.close()


def get_gift_number(token: str) -> Optional[dict]:
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        row = conn.execute(
            "SELECT token, phone, session_string, status, captured_code, baseline_msg_id "
            "FROM gift_numbers WHERE token = ?",
            (token,),
        ).fetchone()
    finally:
        conn.close()
    if not row:
        return None
    return {
        "token": row[0],
        "phone": row[1],
        "session_string": row[2],
        "status": row[3],
        "captured_code": row[4],
        "baseline_msg_id": int(row[5] or 0),
    }


def list_available_gifts() -> list[dict]:
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        rows = conn.execute(
            "SELECT token, phone, session_string, baseline_msg_id "
            "FROM gift_numbers WHERE status = 'available'"
        ).fetchall()
    finally:
        conn.close()
    return [
        {
            "token": r[0],
            "phone": r[1],
            "session_string": r[2],
            "baseline_msg_id": int(r[3] or 0),
        }
        for r in rows
    ]


def add_to_waitlist(token: str, user_id: int):
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute(
            "INSERT OR IGNORE INTO gift_waitlist (token, user_id, joined_at) VALUES (?, ?, ?)",
            (token, int(user_id), datetime.utcnow().isoformat()),
        )
        conn.commit()
    finally:
        conn.close()


def get_waitlist(token: str) -> list[int]:
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        rows = conn.execute("SELECT user_id FROM gift_waitlist WHERE token = ?", (token,)).fetchall()
    finally:
        conn.close()
    return [int(r[0]) for r in rows]


def mark_claimed(token: str, code: str) -> bool:
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        cur = conn.execute(
            "UPDATE gift_numbers SET status = 'claimed', captured_code = ? "
            "WHERE token = ? AND status = 'available'",
            (code, token),
        )
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def export_db_snapshot(export_path: str):
    init_db()
    src = sqlite3.connect(DB_PATH)
    dst = sqlite3.connect(export_path)
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()


def validate_sqlite_file(file_path: str) -> bool:
    conn = None
    try:
        conn = sqlite3.connect(file_path)
        chk = conn.execute("PRAGMA integrity_check").fetchone()
        if not chk or str(chk[0]).lower() != "ok":
            return False
        tbl = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='gift_numbers'"
        ).fetchone()
        return tbl is not None
    except Exception:
        return False
    finally:
        if conn:
            conn.close()


# ==============================================================================
# 4. استخراج الكود ومراقبة 777000 (أول كود جديد فقط بعد الرابط)
# ==============================================================================
def extract_code(text: str) -> Optional[str]:
    if not text:
        return None
    m = re.search(r"\b(\d{4,6})\b", text)
    return m.group(1) if m else None


def _is_telegram_official_msg(event) -> bool:
    sender_id = getattr(event, "sender_id", None)
    chat_id = getattr(event, "chat_id", None)
    return sender_id == 777000 or chat_id == 777000


async def broadcast_code(bot: Bot, token: str, code: str):
    lock = _get_lock(token)
    async with lock:
        gift = get_gift_number(token)
        if not gift or gift["status"] != "available":
            return

        if not mark_claimed(token, code):
            return

        phone = gift["phone"]
        waiters = get_waitlist(token)

        user_msg = (
            "🎉 <b>وصل كود التحقق للرقم المخصص!</b>\n\n"
            f"📱 الرقم: <code>{html.escape(phone)}</code>\n"
            f"🔐 الكود: <code>{html.escape(code)}</code>\n\n"
            "سجّل دخولك بسرعة، تم إغلاق الرابط بعد أول كود."
        )
        sent_count = 0
        for uid in waiters:
            try:
                await bot.send_message(uid, user_msg, parse_mode="HTML")
                sent_count += 1
            except Exception as e:
                print(f"[broadcast] failed to send to {uid}: {e}")

        admin_msg = (
            "✅ <b>تم تسليم أول كود وإغلاق الرابط تلقائياً</b>\n\n"
            f"📱 الرقم: <code>{html.escape(phone)}</code>\n"
            f"🔑 التوكن: <code>{html.escape(token)}</code>\n"
            f"🔐 الكود: <code>{html.escape(code)}</code>\n"
            f"👥 المستلمون: <b>{sent_count}</b>"
        )
        for admin_id in ADMIN_IDS:
            try:
                await bot.send_message(admin_id, admin_msg, parse_mode="HTML")
            except Exception as e:
                print(f"[broadcast] failed to notify admin {admin_id}: {e}")

        await stop_watcher(token)


async def stop_watcher(token: str):
    task = watcher_tasks.pop(token, None)
    if task and not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:
            pass

    client = active_watchers.pop(token, None)
    if client:
        try:
            await client.disconnect()
        except Exception:
            pass


async def stop_all_watchers():
    for token in list(active_watchers.keys()):
        await stop_watcher(token)


async def start_watcher(bot: Bot, token: str, session_string: str):
    if token in active_watchers:
        return

    client = _create_telethon_client(session_string)
    active_watchers[token] = client

    gift_init = get_gift_number(token)
    baseline_id = gift_init["baseline_msg_id"] if gift_init else 0

    @client.on(events.NewMessage(incoming=True))
    async def on_new_msg(event):
        if not _is_telegram_official_msg(event):
            return
        msg_id = int(getattr(event.message, "id", 0) or 0)
        cur = get_gift_number(token)
        if not cur or cur["status"] != "available":
            return
        if msg_id and msg_id <= cur["baseline_msg_id"]:
            return
        raw = event.raw_text or getattr(event.message, "message", "") or ""
        code = extract_code(raw)
        if code:
            asyncio.create_task(broadcast_code(bot, token, code))

    @client.on(events.MessageEdited(incoming=True))
    async def on_edit_msg(event):
        if not _is_telegram_official_msg(event):
            return
        msg_id = int(getattr(event.message, "id", 0) or 0)
        cur = get_gift_number(token)
        if not cur or cur["status"] != "available":
            return
        if msg_id and msg_id <= cur["baseline_msg_id"]:
            return
        raw = event.raw_text or getattr(event.message, "message", "") or ""
        code = extract_code(raw)
        if code:
            asyncio.create_task(broadcast_code(bot, token, code))

    try:
        await client.connect()
        if not await client.is_user_authorized():
            print(f"[watcher {token}] unauthorized session")
            await stop_watcher(token)
            return

        try:
            await client.get_dialogs(limit=20)
            entity = await client.get_input_entity(777000)
            msgs = await client.get_messages(entity, limit=1)
            latest_id = int(msgs[0].id) if msgs else 0
            if baseline_id == 0 and latest_id > 0:
                set_baseline_msg_id(token, latest_id)
                baseline_id = latest_id
        except Exception:
            pass

        async def _runner():
            try:
                disconnect_task = asyncio.create_task(client.run_until_disconnected())

                async def _poll_loop():
                    nonlocal baseline_id
                    while token in active_watchers and not disconnect_task.done():
                        await asyncio.sleep(3)
                        cur = get_gift_number(token)
                        if not cur or cur["status"] != "available":
                            break
                        baseline_id = max(baseline_id, int(cur["baseline_msg_id"] or 0))
                        try:
                            entity = await client.get_input_entity(777000)
                        except Exception:
                            entity = 777000
                        try:
                            msgs = await client.get_messages(entity, limit=4)
                            new_msgs = [
                                m for m in reversed(msgs)
                                if int(getattr(m, "id", 0) or 0) > baseline_id
                            ]
                            for msg in new_msgs:
                                txt = getattr(msg, "message", None) or getattr(msg, "text", None) or ""
                                code = extract_code(txt)
                                if code:
                                    asyncio.create_task(broadcast_code(bot, token, code))
                                    return
                        except Exception as e:
                            print(f"[watcher {token}] poll err: {e}")

                poll_task = asyncio.create_task(_poll_loop())
                done, pending = await asyncio.wait(
                    {disconnect_task, poll_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
            except asyncio.CancelledError:
                pass
            finally:
                active_watchers.pop(token, None)
                watcher_tasks.pop(token, None)

        watcher_tasks[token] = asyncio.create_task(_runner())
    except Exception as e:
        print(f"[start_watcher {token}] err: {e}")
        await stop_watcher(token)


async def resume_all_watchers(bot: Bot):
    gifts = list_available_gifts()
    for g in gifts:
        await start_watcher(bot, g["token"], g["session_string"])
    print(f"[resume] started {len(gifts)} watcher(s)")


# ==============================================================================
# 5. واجهات البوت (aiogram)
# ==============================================================================
def admin_panel_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🎁 إضافة رقم مخصص", callback_data="adm_add_gift")],
            [
                InlineKeyboardButton(text="💾 تصدير قاعدة البيانات", callback_data="adm_db_export"),
                InlineKeyboardButton(text="📥 استعادة قاعدة البيانات", callback_data="adm_db_restore"),
            ],
            [InlineKeyboardButton(text="❌ إلغاء العملية الحالية", callback_data="adm_cancel")],
        ]
    )


async def _clear_pending_login(uid: int):
    state = pending_admin_logins.pop(uid, None)
    if state and state.get("client"):
        try:
            await state["client"].disconnect()
        except Exception:
            pass


async def _finalize_login(message: Message, bot: Bot, uid: int, client: TelegramClient, phone: str):
    baseline_id = 0
    try:
        entity = await client.get_input_entity(777000)
        msgs = await client.get_messages(entity, limit=1)
        if msgs:
            baseline_id = int(msgs[0].id)
    except Exception:
        pass

    session_string = client.session.save()
    await client.disconnect()
    pending_admin_logins.pop(uid, None)

    token = f"gift_{uuid.uuid4().hex[:8]}"
    save_gift_number(token, phone, session_string, baseline_msg_id=baseline_id)
    await start_watcher(bot, token, session_string)

    link = f"https://t.me/{BOT_USERNAME}?start={token}"
    await message.answer(
        "🎉 <b>تم تسجيل الدخول وإضافة الرقم بنجاح!</b>\n\n"
        f"📱 الرقم: <code>{html.escape(phone)}</code>\n"
        f"🔗 الرابط: <code>{html.escape(link)}</code>\n\n"
        "المراقب ينتظر الآن <b>أول كود جديد فقط</b> يصل بعد الرابط، ثم يرسله ويقفل الطلب.",
        parse_mode="HTML",
    )


dp = Dispatcher()


@dp.message(Command("cancel"))
async def cmd_cancel(message: Message):
    uid = message.from_user.id
    awaiting_db_restore.discard(uid)
    await _clear_pending_login(uid)
    await message.answer("✅ تم إلغاء العملية الحالية.")


@dp.message(CommandStart())
async def cmd_start(message: Message):
    uid = message.from_user.id
    parts = (message.text or "").split(maxsplit=1)

    if len(parts) > 1 and parts[1].startswith("gift_"):
        token = parts[1].strip()
        gift = get_gift_number(token)
        if not gift:
            await message.answer("❌ هذا الرابط غير صالح أو منتهي.")
            return
        if gift["status"] == "claimed":
            await message.answer(
                "⚠️ <b>تم أخذ الرقم من قبل مستخدم آخر.</b>\n\n"
                f"ترقب القناة: {html.escape(BOT_CHANNEL)}",
                parse_mode="HTML",
            )
            return

        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🎁 الحصول عليه", callback_data=f"gift_claim:{token}")]
            ]
        )
        await message.answer(
            "🎁 <b>رقم هدية مجاني متاح الآن!</b>\n\n"
            "اضغط على <b>الحصول عليه</b> لحجز دورك، وسيصلك أول كود جديد يصل تلقائياً.",
            reply_markup=kb,
            parse_mode="HTML",
        )
        return

    if is_admin(uid):
        active_cnt = len(active_watchers)
        avail_cnt = len(list_available_gifts())
        await message.answer(
            "👑 <b>لوحة تحكم بوت الأرقام المخصصة</b>\n\n"
            f"📡 المراقبات النشطة حالياً: <b>{active_cnt}</b>\n"
            f"📦 الأرقام المتاحة في القاعدة: <b>{avail_cnt}</b>",
            reply_markup=admin_panel_keyboard(),
            parse_mode="HTML",
        )
    else:
        await message.answer(
            "👋 أهلاً بك في بوت الأرقام المخصصة.\n"
            "استخدم رابط الهدية المرسل إليك للحصول على الرقم."
        )


@dp.callback_query(F.data == "adm_cancel")
async def cb_adm_cancel(callback: CallbackQuery):
    uid = callback.from_user.id
    if not is_admin(uid):
        return await callback.answer("🚫 غير مصرح لك", show_alert=True)
    awaiting_db_restore.discard(uid)
    await _clear_pending_login(uid)
    await callback.answer("تم الإلغاء", show_alert=True)


@dp.callback_query(F.data == "adm_add_gift")
async def cb_adm_add_gift(callback: CallbackQuery):
    uid = callback.from_user.id
    if not is_admin(uid):
        return await callback.answer("🚫 غير مصرح لك", show_alert=True)
    awaiting_db_restore.discard(uid)
    await _clear_pending_login(uid)
    pending_admin_logins[uid] = {"step": "await_phone"}
    await callback.message.answer(
        "📱 <b>أرسل الآن الرقم مع رمز الدولة</b>\nمثال: <code>+9665XXXXXXXX</code>\nأو أرسل /cancel للإلغاء.",
        parse_mode="HTML",
    )
    await callback.answer()


@dp.callback_query(F.data == "adm_db_export")
async def cb_adm_db_export(callback: CallbackQuery):
    uid = callback.from_user.id
    if not is_admin(uid):
        return await callback.answer("🚫 غير مصرح لك", show_alert=True)

    tmp_export = f"/tmp/gift_export_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.db"
    try:
        export_db_snapshot(tmp_export)
        doc = FSInputFile(tmp_export, filename="gift_numbers.db")
        await callback.message.answer_document(
            doc,
            caption="💾 نسخة احتياطية كاملة من قاعدة البيانات (تتضمن الجلسات والروابط والمنتظرين).",
        )
        await callback.answer("تم التصدير")
    except Exception as e:
        await callback.message.answer(f"❌ فشل تصدير قاعدة البيانات: <code>{html.escape(str(e))}</code>", parse_mode="HTML")
        await callback.answer("فشل التصدير", show_alert=True)
    finally:
        if os.path.exists(tmp_export):
            try:
                os.remove(tmp_export)
            except Exception:
                pass


@dp.callback_query(F.data == "adm_db_restore")
async def cb_adm_db_restore(callback: CallbackQuery):
    uid = callback.from_user.id
    if not is_admin(uid):
        return await callback.answer("🚫 غير مصرح لك", show_alert=True)
    await _clear_pending_login(uid)
    awaiting_db_restore.add(uid)
    await callback.message.answer(
        "📥 <b>استعادة قاعدة البيانات</b>\n\n"
        "أرسل الآن ملف <code>gift_numbers.db</code> (كمستند Document).\n"
        "سيتم استبدال القاعدة وإعادة تشغيل جميع المراقبين للروابط المتاحة تلقائياً.\n"
        "أو أرسل /cancel للإلغاء.",
        parse_mode="HTML",
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("gift_claim:"))
async def cb_gift_claim(callback: CallbackQuery):
    token = callback.data.split(":", 1)[1]
    gift = get_gift_number(token)
    if not gift:
        return await callback.answer("❌ الطلب غير موجود", show_alert=True)
    if gift["status"] == "claimed":
        await callback.message.edit_text(
            "⚠️ <b>تم أخذ الرقم من قبل مستخدم آخر.</b>\n\n"
            f"ترقب القناة: {html.escape(BOT_CHANNEL)}",
            parse_mode="HTML",
        )
        return await callback.answer()

    add_to_waitlist(token, callback.from_user.id)
    await callback.message.edit_text(
        "✅ <b>تم حجز دورك في استلام الكود!</b>\n\n"
        f"📱 الرقم: <code>{html.escape(gift['phone'])}</code>\n\n"
        "اطلب كود التحقق الآن، وسيصلك <b>أول كود جديد فقط</b> تلقائياً هنا.",
        parse_mode="HTML",
    )
    await callback.answer()


@dp.message(F.document)
async def handle_document(message: Message, bot: Bot):
    uid = message.from_user.id
    if not is_admin(uid) or uid not in awaiting_db_restore:
        return

    doc = message.document
    tmp_in = f"/tmp/restore_{uid}_{uuid.uuid4().hex[:8]}.db"
    try:
        await bot.download(doc, destination=tmp_in)
        if not validate_sqlite_file(tmp_in):
            await message.answer("❌ الملف المرفوع ليس قاعدة بيانات SQLite صالحة لجدول gift_numbers.")
            return

        async with restore_lock:
            await stop_all_watchers()
            _ensure_db_dir()
            shutil.copyfile(tmp_in, DB_PATH)
            init_db()
            await resume_all_watchers(bot)

        awaiting_db_restore.discard(uid)
        avail = list_available_gifts()
        links_preview = "\n".join(
            f"• <code>{html.escape(g['phone'])}</code> → <code>https://t.me/{BOT_USERNAME}?start={g['token']}</code>"
            for g in avail[:10]
        )
        await message.answer(
            "✅ <b>تمت استعادة قاعدة البيانات وإعادة تشغيل المراقبين!</b>\n\n"
            f"📦 الأرقام المتاحة النشطة: <b>{len(avail)}</b>\n"
            + (f"\n{links_preview}" if links_preview else ""),
            parse_mode="HTML",
        )
    except Exception as e:
        await message.answer(f"❌ فشل الاستعادة: <code>{html.escape(str(e))}</code>", parse_mode="HTML")
    finally:
        if os.path.exists(tmp_in):
            try:
                os.remove(tmp_in)
            except Exception:
                pass


@dp.message(F.text)
async def handle_text(message: Message, bot: Bot):
    uid = message.from_user.id
    if not is_admin(uid) or uid not in pending_admin_logins:
        return

    state = pending_admin_logins[uid]
    step = state.get("step")
    text = (message.text or "").strip()

    if step == "await_phone":
        phone = text.replace(" ", "")
        device_kwargs = _build_device_kwargs()
        client = _create_telethon_client(device_kwargs=device_kwargs)
        await client.connect()
        try:
            sent = await client.send_code_request(phone)
            pending_admin_logins[uid] = {
                "step": "await_code",
                "client": client,
                "phone": phone,
                "phone_code_hash": sent.phone_code_hash,
                "device_kwargs": device_kwargs,
            }
            await message.answer(
                f"✅ تم إرسال الكود إلى <code>{html.escape(phone)}</code>.\n"
                f"📱 الجهاز: <code>{html.escape(device_kwargs['device_model'])}</code>\n"
                "أرسل الآن كود التحقق (أو /cancel للإلغاء).",
                parse_mode="HTML",
            )
        except FloodWaitError as e:
            await client.disconnect()
            pending_admin_logins.pop(uid, None)
            hours = round(e.seconds / 3600, 1)
            await message.answer(
                "⏳ <b>حظر مؤقت من تيليجرام (FloodWait)</b>\n"
                f"يجب الانتظار <b>{e.seconds}</b> ثانية (~<b>{hours}</b> ساعة).\n"
                "هذا القيد يرتبط غالباً بالرقم أو IP السيرفر (Render) وليس باسم الجهاز فقط.",
                parse_mode="HTML",
            )
        except Exception as e:
            await client.disconnect()
            pending_admin_logins.pop(uid, None)
            await message.answer(f"❌ فشل إرسال الكود: <code>{html.escape(str(e))}</code>", parse_mode="HTML")

    elif step == "await_code":
        client: TelegramClient = state["client"]
        phone: str = state["phone"]
        phone_code_hash: str = state["phone_code_hash"]
        clean_code = text.replace(" ", "").replace("-", "")
        try:
            await client.sign_in(phone=phone, code=clean_code, phone_code_hash=phone_code_hash)
            await _finalize_login(message, bot, uid, client, phone)
        except SessionPasswordNeededError:
            state["step"] = "await_2fa"
            await message.answer("🔐 الحساب محمي بـ 2FA. أرسل كلمة المرور الآن:")
        except (PhoneCodeInvalidError, PhoneCodeExpiredError):
            await message.answer("❌ الكود غير صحيح أو منتهي. أعد إرساله أو /cancel.")
        except Exception as e:
            await client.disconnect()
            pending_admin_logins.pop(uid, None)
            await message.answer(f"❌ خطأ في تسجيل الدخول: <code>{html.escape(str(e))}</code>", parse_mode="HTML")

    elif step == "await_2fa":
        client: TelegramClient = state["client"]
        phone: str = state["phone"]
        try:
            await client.sign_in(password=text)
            await _finalize_login(message, bot, uid, client, phone)
        except PasswordHashInvalidError:
            await message.answer("❌ كلمة المرور غير صحيحة، حاول مرة أخرى:")
        except Exception as e:
            await client.disconnect()
            pending_admin_logins.pop(uid, None)
            await message.answer(f"❌ فشل 2FA: <code>{html.escape(str(e))}</code>", parse_mode="HTML")


# ==============================================================================
# 6. خادم HTTP خفيف لـ Render Web Service + التشغيل الرئيسي
# ==============================================================================
async def start_http_server() -> web.AppRunner:
    async def health(_request):
        return web.Response(text="OK")

    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    print(f"[http] listening on 0.0.0.0:{PORT}")
    return runner


async def main():
    if not BOT_TOKEN or not API_ID or not API_HASH:
        raise RuntimeError("Missing GIFT_BOT_TOKEN, API_ID, or API_HASH environment variables.")

    init_db()
    runner = await start_http_server()
    bot = Bot(token=BOT_TOKEN)

    try:
        await resume_all_watchers(bot)
        await dp.start_polling(bot)
    finally:
        await stop_all_watchers()
        await bot.session.close()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
