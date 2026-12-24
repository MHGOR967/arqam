import asyncio
import html
import os
import re
import sqlite3
import uuid
from datetime import datetime
from typing import Optional

from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.exceptions import TelegramBadRequest
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from telethon import TelegramClient, events
from telethon.errors import (
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
)
from telethon.sessions import StringSession


# ==============================================================================
# 1. إعدادات البيئة والملف
# ==============================================================================
BOT_TOKEN = os.getenv("GIFT_BOT_TOKEN", "").strip()
API_ID = int(os.getenv("API_ID", "0") or "0")
API_HASH = os.getenv("API_HASH", "").strip()
BOT_USERNAME = os.getenv("GIFT_BOT_USERNAME", "arqamfree_bot").strip().lstrip("@")
BOT_CHANNEL = os.getenv("BOT_CHANNEL", "@YourChannel").strip()
DB_PATH = os.getenv("GIFT_DB_PATH", "gift_numbers.db").strip()
PORT = int(os.getenv("PORT", "10000") or "10000")


def _parse_admin_ids(raw: str) -> set[int]:
    ids: set[int] = set()
    for part in (raw or "").replace(";", ",").split(","):
        part = part.strip()
        if part.isdigit():
            ids.add(int(part))
    return ids


ADMIN_IDS: set[int] = _parse_admin_ids(os.getenv("ADMIN_IDS", ""))


def is_admin(uid: Optional[int]) -> bool:
    return bool(uid and int(uid) in ADMIN_IDS)


# ==============================================================================
# 2. حالات التشغيل في الذاكرة
# ==============================================================================
pending_admin_logins: dict[int, dict] = {}
active_watchers: dict[str, TelegramClient] = {}
watcher_tasks: dict[str, asyncio.Task] = {}
broadcast_locks: dict[str, asyncio.Lock] = {}
awaiting_db_restore: set[int] = set()


def _get_lock(token: str) -> asyncio.Lock:
    lock = broadcast_locks.get(token)
    if lock is None:
        lock = asyncio.Lock()
        broadcast_locks[token] = lock
    return lock


# ==============================================================================
# 3. قاعدة البيانات (SQLite) + التصدير والاستعادة الآمنة
# ==============================================================================
def _ensure_db_dir():
    parent = os.path.dirname(os.path.abspath(DB_PATH))
    if parent:
        os.makedirs(parent, exist_ok=True)


def init_db():
    """إنشاء الجداول المطلوبة لحفظ الأرقام، الجلسات، وقائمة المنتظرين."""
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
                created_at TEXT
            )
            """
        )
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


def save_gift_number(token: str, phone: str, session_string: str):
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute(
            "INSERT INTO gift_numbers (token, phone, session_string, status, created_at) "
            "VALUES (?, ?, ?, 'available', ?)",
            (token, phone, session_string, datetime.utcnow().isoformat()),
        )
        conn.commit()
    finally:
        conn.close()


def get_gift_number(token: str) -> Optional[dict]:
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        row = conn.execute(
            "SELECT token, phone, session_string, status, captured_code FROM gift_numbers WHERE token = ?",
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
    }


def list_available_gifts() -> list[dict]:
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        rows = conn.execute(
            "SELECT token, phone, session_string FROM gift_numbers WHERE status = 'available'"
        ).fetchall()
    finally:
        conn.close()
    return [{"token": r[0], "phone": r[1], "session_string": r[2]} for r in rows]


def add_user_to_waitlist(token: str, user_id: int):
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


def get_waitlist_users(token: str) -> list[int]:
    init_db()
    conn = sqlite3.connect(DB_PATH)
    try:
        rows = conn.execute("SELECT user_id FROM gift_waitlist WHERE token = ?", (token,)).fetchall()
    finally:
        conn.close()
    return [int(r[0]) for r in rows]


def mark_gift_claimed(token: str, code: str) -> bool:
    """تحديث حالة الرقم إلى claimed مرة واحدة فقط لمنع تكرار الإرسال."""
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


def export_sqlite_bytes() -> bytes:
    """أخذ نسخة متسقة من قاعدة البيانات الحالية عبر SQLite backup API."""
    init_db()
    snap_path = f"{DB_PATH}.backup_tmp"
    try:
        src = sqlite3.connect(DB_PATH)
        dst = sqlite3.connect(snap_path)
        try:
            src.backup(dst)
        finally:
            dst.close()
            src.close()
        with open(snap_path, "rb") as f:
            return f.read()
    finally:
        if os.path.exists(snap_path):
            try:
                os.remove(snap_path)
            except Exception:
                pass


def verify_sqlite_bytes(data: bytes) -> bool:
    """التحقق من سلامة ملف SQLite وتوفر جدول gift_numbers."""
    if not data or len(data) < 100 or not data.startswith(b"SQLite format 3\x00"):
        return False
    tmp_path = f"{DB_PATH}.restore_check"
    try:
        with open(tmp_path, "wb") as f:
            f.write(data)
        conn = sqlite3.connect(tmp_path)
        try:
            res = conn.execute("PRAGMA integrity_check;").fetchone()
            tbl = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='gift_numbers';"
            ).fetchone()
            return bool(res and res[0] == "ok" and tbl)
        finally:
            conn.close()
    except Exception:
        return False
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except Exception:
                pass


def restore_sqlite_bytes(data: bytes):
    """استبدال قاعدة البيانات الحالية بنسخة احتياطية صالحة."""
    _ensure_db_dir()
    tmp_path = f"{DB_PATH}.restore_tmp"
    with open(tmp_path, "wb") as f:
        f.write(data)
    os.replace(tmp_path, DB_PATH)
    init_db()


# ==============================================================================
# 4. استخراج الكود ومراقبة 777000 لحظياً
# ==============================================================================
def extract_code(text: str) -> Optional[str]:
    """استخراج كود تسجيل الدخول (4 إلى 8 أرقام، مع أولوية لـ 5 أرقام)."""
    if not text:
        return None
    m5 = re.search(r"\b(\d{5})\b", text)
    if m5:
        return m5.group(1)
    m_any = re.search(r"(?:code|login|رمز|كود)[^\d]{0,20}(\d{4,8})", text, re.IGNORECASE)
    if m_any:
        return m_any.group(1)
    return None


def _is_telegram_official_msg(event) -> bool:
    """التحقق من أن الرسالة واردة من حساب تيليجرام الرسمي 777000."""
    sender_id = getattr(event, "sender_id", None)
    chat_id = getattr(event, "chat_id", None)
    if sender_id == 777000 or chat_id == 777000:
        return True
    msg = getattr(event, "message", None)
    if msg:
        peer_id = getattr(msg, "peer_id", None)
        from_id = getattr(msg, "from_id", None)
        if getattr(peer_id, "user_id", None) == 777000 or getattr(from_id, "user_id", None) == 777000:
            return True
    return False


async def stop_watcher(token: str):
    """إيقاف مراقب رقم معين وفصل عميل Telethon."""
    task = watcher_tasks.pop(token, None)
    if task and not task.done():
        task.cancel()
        try:
            await task
        except Exception:
            pass

    client = active_watchers.pop(token, None)
    if client:
        try:
            await client.disconnect()
        except Exception:
            pass


async def broadcast_code(bot: Bot, token: str, code: str):
    """إرسال أول كود يصل إلى جميع المنتظرين، إغلاق الرابط، وإشعار الأدمن."""
    lock = _get_lock(token)
    async with lock:
        if not mark_gift_claimed(token, code):
            return

        gift = get_gift_number(token)
        phone = gift["phone"] if gift else "غير معروف"
        waiters = get_waitlist_users(token)

        user_msg = (
            "🎉 <b>وصل كود التحقق الخاص بالرقم!</b>\n\n"
            f"📱 الرقم: <code>{html.escape(phone)}</code>\n"
            f"🔐 الكود: <code>{html.escape(code)}</code>\n\n"
            "سجّل دخولك بسرعة، بالتوفيق!"
        )
        for uid in waiters:
            try:
                await bot.send_message(uid, user_msg, parse_mode="HTML")
            except Exception as e:
                print(f"[broadcast] failed to send to {uid}: {e}")

        admin_msg = (
            "✅ <b>تم تسليم كود الرقم المخصص وإغلاق الرابط تلقائياً</b>\n\n"
            f"📱 الرقم: <code>{html.escape(phone)}</code>\n"
            f"🔐 الكود: <code>{html.escape(code)}</code>\n"
            f"👥 عدد المستلمين: <code>{len(waiters)}</code>"
        )
        for admin_id in ADMIN_IDS:
            try:
                await bot.send_message(admin_id, admin_msg, parse_mode="HTML")
            except Exception as e:
                print(f"[broadcast] failed to notify admin {admin_id}: {e}")

        await stop_watcher(token)


async def start_watcher(bot: Bot, token: str, session_string: str):
    """تشغيل مراقب دائم في الخلفية لالتقاط أي رسالة جديدة من 777000 فوراً."""
    if token in active_watchers:
        return

    client = TelegramClient(StringSession(session_string), API_ID, API_HASH)
    active_watchers[token] = client

    @client.on(events.NewMessage(incoming=True))
    async def on_new_msg(event):
        if not _is_telegram_official_msg(event):
            return
        raw = event.raw_text or getattr(event.message, "message", "") or ""
        code = extract_code(raw)
        print(f"[watcher {token}] NewMessage code={code}")
        if code:
            asyncio.create_task(broadcast_code(bot, token, code))

    @client.on(events.MessageEdited(incoming=True))
    async def on_edit_msg(event):
        if not _is_telegram_official_msg(event):
            return
        raw = event.raw_text or getattr(event.message, "message", "") or ""
        code = extract_code(raw)
        if code:
            asyncio.create_task(broadcast_code(bot, token, code))

    try:
        await client.connect()
        if not await client.is_user_authorized():
            print(f"[watcher {token}] Session unauthorized")
            await stop_watcher(token)
            return

        # تسخين الكاش وفحص الرسائل الموجودة فوراً عند بدء المراقبة
        try:
            await client.get_dialogs(limit=20)
            entity = await client.get_input_entity(777000)
            msgs = await client.get_messages(entity, limit=5)
            for msg in msgs:
                txt = getattr(msg, "message", None) or getattr(msg, "text", None) or ""
                code = extract_code(txt)
                if code:
                    asyncio.create_task(broadcast_code(bot, token, code))
                    return
        except Exception:
            pass

        async def _runner():
            try:
                disconnect_task = asyncio.create_task(client.run_until_disconnected())

                async def _poll_loop():
                    while token in active_watchers and not disconnect_task.done():
                        await asyncio.sleep(3)
                        gift = get_gift_number(token)
                        if not gift or gift["status"] != "available":
                            break
                        try:
                            entity = await client.get_input_entity(777000)
                        except Exception:
                            entity = 777000
                        try:
                            msgs = await client.get_messages(entity, limit=4)
                            for msg in msgs:
                                txt = getattr(msg, "message", None) or getattr(msg, "text", None) or ""
                                code = extract_code(txt)
                                if code:
                                    asyncio.create_task(broadcast_code(bot, token, code))
                                    return
                        except Exception as poll_err:
                            print(f"[watcher {token}] poll error: {poll_err}")

                poll_task = asyncio.create_task(_poll_loop())
                done, pending = await asyncio.wait(
                    {disconnect_task, poll_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
                for d in done:
                    if not d.cancelled() and d.exception():
                        print(f"[watcher {token}] runner exc: {d.exception()}")
            except asyncio.CancelledError:
                pass
            finally:
                active_watchers.pop(token, None)
                watcher_tasks.pop(token, None)

        watcher_tasks[token] = asyncio.create_task(_runner())
    except Exception as e:
        print(f"[start_watcher {token}] error: {e}")
        await stop_watcher(token)


async def resume_watchers(bot: Bot):
    """إعادة تشغيل مراقبة جميع الأرقام المتاحة المحفوظة في قاعدة البيانات."""
    gifts = list_available_gifts()
    for g in gifts:
        await start_watcher(bot, g["token"], g["session_string"])
    print(f"[resume_watchers] Active watchers: {len(active_watchers)}")


async def cancel_pending_login(admin_id: int):
    state = pending_admin_logins.pop(admin_id, None)
    client = state.get("client") if state else None
    if client:
        try:
            await client.disconnect()
        except Exception:
            pass


async def shutdown_all():
    for uid in list(pending_admin_logins.keys()):
        await cancel_pending_login(uid)
    for token in list(active_watchers.keys()):
        await stop_watcher(token)


# ==============================================================================
# 5. لوحات الأزرار
# ==============================================================================
def admin_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="➕ إضافة رقم مخصص", callback_data="adm_add_gift")],
            [
                InlineKeyboardButton(text="💾 تصدير قاعدة البيانات", callback_data="adm_db_export"),
                InlineKeyboardButton(text="📥 استعادة قاعدة البيانات", callback_data="adm_db_restore"),
            ],
            [InlineKeyboardButton(text="❌ إلغاء العملية الحالية", callback_data="adm_cancel")],
        ]
    )


# ==============================================================================
# 6. هاندلرات البوت (aiogram)
# ==============================================================================
dp = Dispatcher()


@dp.message(Command("cancel"))
async def cmd_cancel(message: Message):
    uid = message.from_user.id if message.from_user else 0
    if not is_admin(uid):
        return
    awaiting_db_restore.discard(uid)
    await cancel_pending_login(uid)
    await message.answer("✅ تم إلغاء العملية الحالية.")


@dp.message(Command("start"))
async def cmd_start(message: Message):
    uid = message.from_user.id if message.from_user else 0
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
                f"ترقب القناة للأرقام الجديدة: {html.escape(BOT_CHANNEL)}",
                parse_mode="HTML",
            )
            return
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🎁 الحصول عليه", callback_data=f"gift_claim:{token}")]
            ]
        )
        await message.answer(
            "🎁 <b>رقم هدية متاح الآن!</b>\n\n"
            "اضغط على <b>الحصول عليه</b> لإظهار الرقم، وبعدها اطلب الكود وسيرسله لك البوت تلقائياً.",
            reply_markup=kb,
            parse_mode="HTML",
        )
        return

    if is_admin(uid):
        available_cnt = len(list_available_gifts())
        await message.answer(
            "👑 <b>لوحة تحكم بوت الأرقام المخصصة</b>\n\n"
            f"📡 المراقبات النشطة حالياً: <code>{len(active_watchers)}</code>\n"
            f"📦 الأرقام المتاحة في القاعدة: <code>{available_cnt}</code>",
            reply_markup=admin_kb(),
            parse_mode="HTML",
        )
    else:
        await message.answer(
            "👋 أهلاً بك! استخدم رابط الرقم المخصص للدخول وطلب كود التحقق تلقائياً."
        )


@dp.callback_query(F.data == "adm_cancel")
async def cb_adm_cancel(callback: CallbackQuery):
    uid = callback.from_user.id
    if not is_admin(uid):
        return await callback.answer("🚫 غير مصرح لك", show_alert=True)
    awaiting_db_restore.discard(uid)
    await cancel_pending_login(uid)
    await callback.message.answer("✅ تم إلغاء العملية الحالية.")
    await callback.answer()


@dp.callback_query(F.data == "adm_add_gift")
async def cb_adm_add_gift(callback: CallbackQuery):
    uid = callback.from_user.id
    if not is_admin(uid):
        return await callback.answer("🚫 غير مصرح لك", show_alert=True)
    awaiting_db_restore.discard(uid)
    await cancel_pending_login(uid)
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
    try:
        data = export_sqlite_bytes()
        fname = f"gift_numbers_backup_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.db"
        await callback.message.answer_document(
            BufferedInputFile(data, filename=fname),
            caption="💾 <b>نسخة احتياطية كاملة لقاعدة البيانات (الجلسات + الأرقام + المنتظرون)</b>",
            parse_mode="HTML",
        )
        await callback.answer("تم التصدير")
    except Exception as e:
        await callback.answer(f"❌ فشل التصدير: {e}", show_alert=True)


@dp.callback_query(F.data == "adm_db_restore")
async def cb_adm_db_restore(callback: CallbackQuery):
    uid = callback.from_user.id
    if not is_admin(uid):
        return await callback.answer("🚫 غير مصرح لك", show_alert=True)
    await cancel_pending_login(uid)
    awaiting_db_restore.add(uid)
    await callback.message.answer(
        "📥 <b>استعادة قاعدة البيانات</b>\n\n"
        "أرسل الآن ملف النسخة الاحتياطية (<code>.db</code>) كمستند.\n"
        "سيتم استبدال القاعدة الحالية وإعادة تشغيل مراقبة الأرقام المتاحة تلقائياً.\n"
        "أو أرسل /cancel للإلغاء.",
        parse_mode="HTML",
    )
    await callback.answer()


@dp.message(F.document)
async def handle_db_restore_doc(message: Message, bot: Bot):
    uid = message.from_user.id if message.from_user else 0
    if not is_admin(uid) or uid not in awaiting_db_restore:
        return
    doc = message.document
    if not doc or not (doc.file_name or "").lower().endswith(".db"):
        await message.answer("⚠️ أرسل ملفاً ينتهي بـ <code>.db</code> أو /cancel.", parse_mode="HTML")
        return

    await message.answer("⏳ جاري فحص واستعادة قاعدة البيانات...")
    file_io = await bot.download(doc)
    data = file_io.read() if file_io else b""
    if not verify_sqlite_bytes(data):
        await message.answer("❌ ملف قاعدة البيانات غير صالح أو تالف.")
        return

    await shutdown_all()
    restore_sqlite_bytes(data)
    awaiting_db_restore.discard(uid)
    await resume_watchers(bot)
    await message.answer(
        "✅ <b>تمت استعادة قاعدة البيانات بنجاح!</b>\n"
        f"📡 المراقبات التلقائية النشطة: <code>{len(active_watchers)}</code>",
        parse_mode="HTML",
    )


@dp.callback_query(F.data.startswith("gift_claim:"))
async def cb_gift_claim(callback: CallbackQuery):
    uid = callback.from_user.id
    token = callback.data.split(":", 1)[1]
    gift = get_gift_number(token)
    if not gift:
        return await callback.answer("❌ الطلب غير موجود.", show_alert=True)
    if gift["status"] == "claimed":
        try:
            await callback.message.edit_text(
                "⚠️ <b>تم أخذ الرقم من قبل مستخدم آخر.</b>\n\n"
                f"ترقب القناة: {html.escape(BOT_CHANNEL)}",
                parse_mode="HTML",
            )
        except TelegramBadRequest:
            pass
        return await callback.answer()

    add_user_to_waitlist(token, uid)
    text = (
        "✅ <b>تم حجز دورك في استلام الكود!</b>\n\n"
        f"📱 الرقم: <code>{html.escape(gift['phone'])}</code>\n\n"
        "اطلب كود التحقق الآن من تيليجرام؛ سيصلك هنا <b>تلقائياً</b> فور وصوله."
    )
    try:
        await callback.message.edit_text(text, parse_mode="HTML")
    except TelegramBadRequest:
        await callback.message.answer(text, parse_mode="HTML")
    await callback.answer("تم حجز دورك")


@dp.message(F.text)
async def handle_admin_login_steps(message: Message, bot: Bot):
    uid = message.from_user.id if message.from_user else 0
    if not is_admin(uid) or uid not in pending_admin_logins:
        return

    state = pending_admin_logins[uid]
    step = state.get("step")
    text = (message.text or "").strip()

    if step == "await_phone":
        phone = text.replace(" ", "")
        client = TelegramClient(StringSession(), API_ID, API_HASH)
        await client.connect()
        try:
            sent = await client.send_code_request(phone)
            pending_admin_logins[uid] = {
                "step": "await_code",
                "client": client,
                "phone": phone,
                "phone_code_hash": sent.phone_code_hash,
            }
            await message.answer(
                f"✅ تم إرسال الكود إلى <code>{html.escape(phone)}</code>.\n"
                "أرسل الآن كود التحقق (أو /cancel للإلغاء).",
                parse_mode="HTML",
            )
        except Exception as e:
            await client.disconnect()
            pending_admin_logins.pop(uid, None)
            await message.answer(f"❌ فشل إرسال الكود:\n<code>{html.escape(str(e))}</code>", parse_mode="HTML")
        return

    if step == "await_code":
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
            await message.answer("❌ الكود غير صحيح أو منتهي. أرسل الكود مرة أخرى أو /cancel.")
        except Exception as e:
            await cancel_pending_login(uid)
            await message.answer(f"❌ فشل تسجيل الدخول:\n<code>{html.escape(str(e))}</code>", parse_mode="HTML")
        return

    if step == "await_2fa":
        client: TelegramClient = state["client"]
        phone: str = state["phone"]
        try:
            await client.sign_in(password=text)
            await _finalize_login(message, bot, uid, client, phone)
        except PasswordHashInvalidError:
            await message.answer("❌ كلمة المرور غير صحيحة، حاول مرة أخرى أو /cancel.")
        except Exception as e:
            await cancel_pending_login(uid)
            await message.answer(f"❌ فشل تسجيل الدخول:\n<code>{html.escape(str(e))}</code>", parse_mode="HTML")


async def _finalize_login(message: Message, bot: Bot, uid: int, client: TelegramClient, phone: str):
    session_string = client.session.save()
    await client.disconnect()
    pending_admin_logins.pop(uid, None)

    token = f"gift_{uuid.uuid4().hex[:8]}"
    save_gift_number(token, phone, session_string)
    await start_watcher(bot, token, session_string)

    link = f"https://t.me/{BOT_USERNAME}?start={token}"
    await message.answer(
        "🎉 <b>تم تسجيل الدخول وإضافة الرقم بنجاح!</b>\n\n"
        f"📱 الرقم: <code>{html.escape(phone)}</code>\n"
        f"🔗 الرابط: <code>{html.escape(link)}</code>\n\n"
        "المراقب يعمل الآن في الخلفية لالتقاط أول كود يصل من 777000 تلقائياً.",
        parse_mode="HTML",
    )


# ==============================================================================
# 7. خادم HTTP خفيف لـ Render Web Service + التشغيل الرئيسي
# ==============================================================================
async def start_http_server() -> web.AppRunner:
    async def health(_request: web.Request) -> web.Response:
        return web.Response(text="OK")

    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    print(f"[http] Listening on 0.0.0.0:{PORT}")
    return runner


async def main():
    if not BOT_TOKEN:
        raise RuntimeError("GIFT_BOT_TOKEN is required")
    if not API_ID or not API_HASH:
        raise RuntimeError("API_ID and API_HASH are required")

    init_db()
    bot = Bot(token=BOT_TOKEN)
    runner = await start_http_server()

    try:
        await resume_watchers(bot)
        await dp.start_polling(bot)
    finally:
        await shutdown_all()
        await bot.session.close()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
