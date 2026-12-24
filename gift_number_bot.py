import os
import re
import uuid
import html
import sqlite3
import asyncio
from datetime import datetime
from typing import Optional

from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart, Command
from aiogram.types import (
    Message,
    CallbackQuery,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
)
from aiogram.exceptions import TelegramBadRequest

from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.errors import (
    SessionPasswordNeededError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
    PasswordHashInvalidError,
)

# ==============================================================================
# 1. الإعدادات
# ==============================================================================
BOT_TOKEN = os.getenv("GIFT_BOT_TOKEN", "").strip()
API_ID = int(os.getenv("API_ID", "0") or "0")
API_HASH = os.getenv("API_HASH", "").strip()
BOT_USERNAME = os.getenv("GIFT_BOT_USERNAME", "YourGiftBot").lstrip("@")
BOT_CHANNEL = os.getenv("BOT_CHANNEL", "@YourChannel")
ADMIN_IDS = {
    int(x.strip())
    for x in os.getenv("ADMIN_IDS", "").split(",")
    if x.strip().isdigit()
}
DB_PATH = os.getenv("GIFT_DB_PATH", "gift_numbers.db")
PORT = int(os.getenv("PORT", "10000") or "10000")

pending_admin_logins: dict[int, dict] = {}
active_watchers: dict[str, TelegramClient] = {}
watcher_tasks: dict[str, asyncio.Task] = {}
broadcast_locks: dict[str, asyncio.Lock] = {}


def is_admin(uid: int) -> bool:
    return uid in ADMIN_IDS


# ==============================================================================
# 2. قاعدة البيانات
# ==============================================================================
def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS gift_numbers (
            token TEXT PRIMARY KEY,
            phone TEXT NOT NULL,
            session_string TEXT NOT NULL,
            status TEXT DEFAULT 'available',
            captured_code TEXT DEFAULT NULL,
            created_at TEXT
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS gift_waitlist (
            token TEXT,
            user_id INTEGER,
            joined_at TEXT,
            PRIMARY KEY (token, user_id)
        )
    """)
    conn.commit()
    conn.close()


def save_gift_number(token: str, phone: str, session_string: str):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "INSERT INTO gift_numbers (token, phone, session_string, status, created_at) VALUES (?, ?, ?, 'available', ?)",
        (token, phone, session_string, datetime.utcnow().isoformat()),
    )
    conn.commit()
    conn.close()


def get_gift_number(token: str) -> Optional[dict]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "SELECT token, phone, session_string, status, captured_code FROM gift_numbers WHERE token = ?",
        (token,),
    )
    row = c.fetchone()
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
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "SELECT token, phone, session_string FROM gift_numbers WHERE status = 'available'"
    )
    rows = c.fetchall()
    conn.close()
    return [{"token": r[0], "phone": r[1], "session_string": r[2]} for r in rows]


def add_to_waitlist(token: str, user_id: int):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "INSERT OR IGNORE INTO gift_waitlist (token, user_id, joined_at) VALUES (?, ?, ?)",
        (token, user_id, datetime.utcnow().isoformat()),
    )
    conn.commit()
    conn.close()


def get_waitlist(token: str) -> list[int]:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT user_id FROM gift_waitlist WHERE token = ?", (token,))
    users = [int(r[0]) for r in c.fetchall()]
    conn.close()
    return users


def mark_claimed(token: str, code: str) -> bool:
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute(
        "UPDATE gift_numbers SET status = 'claimed', captured_code = ? WHERE token = ? AND status = 'available'",
        (code, token),
    )
    updated = c.rowcount > 0
    conn.commit()
    conn.close()
    return updated


# ==============================================================================
# 3. منطق Telethon والمراقبة
# ==============================================================================
def extract_code(text: Optional[str]) -> Optional[str]:
    if not text:
        return None
    m = re.search(r"\b(\d{5})\b", text)
    return m.group(1) if m else None


def _is_telegram_official_msg(event) -> bool:
    sender_id = getattr(event, "sender_id", None)
    chat_id = getattr(event, "chat_id", None)
    return sender_id == 777000 or chat_id == 777000


async def fetch_latest_code(session_string: str) -> Optional[str]:
    client = TelegramClient(StringSession(session_string), API_ID, API_HASH)
    try:
        await client.connect()
        if not await client.is_user_authorized():
            print("[fetch_latest_code] Session is NOT authorized")
            return None
        try:
            entity = await client.get_input_entity(777000)
        except Exception:
            entity = 777000
        msgs = await client.get_messages(entity, limit=5)
        for msg in msgs:
            txt = getattr(msg, "message", None) or getattr(msg, "text", None) or ""
            code = extract_code(txt)
            if code:
                return code
    except Exception as e:
        print(f"[fetch_latest_code error]: {e}")
    finally:
        await client.disconnect()
    return None


async def stop_watcher(token: str):
    task = watcher_tasks.pop(token, None)
    client = active_watchers.pop(token, None)
    if client:
        try:
            await client.disconnect()
        except Exception:
            pass
    if task and not task.done():
        task.cancel()


async def broadcast_code(bot: Bot, token: str, code: str):
    lock = broadcast_locks.setdefault(token, asyncio.Lock())
    async with lock:
        if not mark_claimed(token, code):
            return
        gift = get_gift_number(token)
        phone = html.escape(gift["phone"] if gift else "غير معروف")
        safe_code = html.escape(code)
        waiters = get_waitlist(token)

        user_msg = (
            f"🎉 <b>وصل كود التحقق الخاص بالرقم!</b>\n\n"
            f"📱 الرقم: <code>{phone}</code>\n"
            f"🔐 الكود: <code>{safe_code}</code>\n\n"
            f"سجّل دخولك بسرعة، بالتوفيق!"
        )
        for uid in waiters:
            try:
                await bot.send_message(uid, user_msg, parse_mode="HTML")
            except Exception as e:
                print(f"[notify user {uid} error]: {e}")

        admin_msg = (
            f"✅ <b>تم تسليم كود الرقم المخصص وإغلاق الرابط</b>\n\n"
            f"📱 الرقم: <code>{phone}</code>\n"
            f"🔐 الكود: <code>{safe_code}</code>\n"
            f"👥 عدد المستلمين: <code>{len(waiters)}</code>"
        )
        for admin_id in ADMIN_IDS:
            try:
                await bot.send_message(admin_id, admin_msg, parse_mode="HTML")
            except Exception as e:
                print(f"[notify admin {admin_id} error]: {e}")

        await stop_watcher(token)


async def start_watcher(bot: Bot, token: str, session_string: str):
    if token in active_watchers:
        return

    client = TelegramClient(StringSession(session_string), API_ID, API_HASH)
    active_watchers[token] = client

    @client.on(events.NewMessage(incoming=True))
    async def handler(event):
        if not _is_telegram_official_msg(event):
            return
        raw = event.raw_text or getattr(event.message, "message", "") or ""
        code = extract_code(raw)
        print(f"[watcher {token}] Got 777000 msg, code={code}")
        if code:
            await broadcast_code(bot, token, code)

    try:
        await client.connect()
        if not await client.is_user_authorized():
            print(f"[watcher {token}] Not authorized")
            await stop_watcher(token)
            return

        # تسخين الكاش لضمان استقبال التحديثات من 777000
        try:
            await client.get_dialogs(limit=10)
        except Exception:
            pass

        async def _runner():
            try:
                print(f"[watcher {token}] Running...")
                await client.run_until_disconnected()
            except asyncio.CancelledError:
                pass
            except Exception as e:
                print(f"[watcher {token} error]: {e}")
            finally:
                active_watchers.pop(token, None)
                watcher_tasks.pop(token, None)

        watcher_tasks[token] = asyncio.create_task(_runner())
    except Exception as e:
        print(f"[start_watcher {token} error]: {e}")
        await stop_watcher(token)


async def resume_watchers(bot: Bot):
    for item in list_available_gifts():
        await start_watcher(bot, item["token"], item["session_string"])


async def cancel_pending_login(admin_id: int):
    state = pending_admin_logins.pop(admin_id, None)
    client = state.get("client") if state else None
    if client:
        try:
            await client.disconnect()
        except Exception:
            pass


async def shutdown_all():
    for admin_id in list(pending_admin_logins.keys()):
        await cancel_pending_login(admin_id)
    for token in list(active_watchers.keys()):
        await stop_watcher(token)


# ==============================================================================
# 4. صفحة ويب وهمية (Health Check) لـ Render Web Service
# ==============================================================================
async def handle_health(request: web.Request) -> web.Response:
    return web.Response(
        text="OK - Gift Number Bot is running",
        status=200,
        content_type="text/plain",
    )


async def start_web_server() -> web.AppRunner:
    app = web.Application()
    app.router.add_get("/", handle_health)
    app.router.add_get("/health", handle_health)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=PORT)
    await site.start()
    print(f"[Web server] Listening on 0.0.0.0:{PORT}")
    return runner


# ==============================================================================
# 5. بوت Aiogram
# ==============================================================================
dp = Dispatcher()


def admin_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="➕ إضافة رقم مخصص", callback_data="adm_add_gift")],
            [InlineKeyboardButton(text="❌ إلغاء العملية الحالية", callback_data="adm_cancel_login")],
        ]
    )


@dp.message(CommandStart())
async def cmd_start(message: Message):
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) > 1 and parts[1].startswith("gift_"):
        token = parts[1].strip()
        gift = get_gift_number(token)
        if not gift:
            await message.answer("❌ هذا الرابط غير صالح أو منتهي.")
            return
        if gift["status"] == "claimed":
            await message.answer(
                f"⚠️ <b>تم أخذ الرقم من قبل مستخدم آخر.</b>\n\nترقب القناة: {html.escape(BOT_CHANNEL)}",
                parse_mode="HTML",
            )
            return
        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="🎁 الحصول عليه", callback_data=f"gift_claim:{token}")]
            ]
        )
        await message.answer(
            "🎁 <b>رقم هدية مجاني متاح الآن!</b>\n\nاضغط على <b>الحصول عليه</b> لحجز دورك واستلام الكود تلقائياً.",
            reply_markup=kb,
            parse_mode="HTML",
        )
        return

    if message.from_user and is_admin(message.from_user.id):
        await message.answer("👑 <b>لوحة إدارة الأرقام المخصصة</b>", reply_markup=admin_kb(), parse_mode="HTML")
    else:
        await message.answer(f"مرحباً بك! استخدم رابط الهدية للدخول، أو تابع القناة: {BOT_CHANNEL}")


@dp.message(Command("cancel"))
async def cmd_cancel(message: Message):
    if not message.from_user or not is_admin(message.from_user.id):
        return
    await cancel_pending_login(message.from_user.id)
    await message.answer("✅ تم إلغاء عملية تسجيل الدخول المعلقة.")


@dp.callback_query(F.data == "adm_cancel_login")
async def cb_adm_cancel(callback: CallbackQuery):
    if not is_admin(callback.from_user.id):
        return await callback.answer("🚫 غير مصرح لك", show_alert=True)
    await cancel_pending_login(callback.from_user.id)
    await callback.answer("تم الإلغاء", show_alert=True)


@dp.callback_query(F.data == "adm_add_gift")
async def cb_adm_add_gift(callback: CallbackQuery):
    uid = callback.from_user.id
    if not is_admin(uid):
        return await callback.answer("🚫 غير مصرح لك", show_alert=True)
    await cancel_pending_login(uid)
    pending_admin_logins[uid] = {"step": "await_phone"}
    await callback.message.answer(
        "📱 <b>أرسل الآن الرقم مع رمز الدولة</b>\nمثال: <code>+9665XXXXXXXX</code>\n\nأو أرسل /cancel للإلغاء.",
        parse_mode="HTML",
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("gift_claim:"))
async def cb_gift_claim(callback: CallbackQuery):
    token = callback.data.split(":", 1)[1]
    uid = callback.from_user.id
    gift = get_gift_number(token)
    if not gift:
        return await callback.answer("❌ الطلب غير موجود.", show_alert=True)
    if gift["status"] == "claimed":
        try:
            await callback.message.edit_text(
                f"⚠️ <b>تم أخذ الرقم من قبل مستخدم آخر.</b>\n\nترقب القناة: {html.escape(BOT_CHANNEL)}",
                parse_mode="HTML",
            )
        except TelegramBadRequest:
            pass
        return await callback.answer()

    add_to_waitlist(token, uid)
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🔄 تحديث الطلب", callback_data=f"gift_refresh:{token}")]
        ]
    )
    try:
        await callback.message.edit_text(
            f"✅ <b>تم حجز دورك في استلام الكود!</b>\n\n"
            f"📱 الرقم: <code>{html.escape(gift['phone'])}</code>\n\n"
            f"اطلب كود التحقق في تيليجرام؛ سيصلك هنا تلقائياً أو اضغط تحديث الطلب.",
            reply_markup=kb,
            parse_mode="HTML",
        )
    except TelegramBadRequest:
        pass
    await callback.answer()


@dp.callback_query(F.data.startswith("gift_refresh:"))
async def cb_gift_refresh(callback: CallbackQuery, bot: Bot):
    token = callback.data.split(":", 1)[1]
    gift = get_gift_number(token)
    if not gift:
        return await callback.answer("❌ الطلب غير موجود.", show_alert=True)
    if gift["status"] == "claimed":
        return await callback.answer("⚠️ تم أخذ الرقم وإغلاق الطلب مسبقاً.", show_alert=True)

    code = await fetch_latest_code(gift["session_string"])
    if code:
        await broadcast_code(bot, token, code)
        await callback.answer(f"🎉 تم العثور على الكود: {code}", show_alert=True)
    else:
        await callback.answer("⏳ لم يصل كود التحقق بعد.", show_alert=True)


@dp.message(lambda msg: msg.from_user and msg.from_user.id in pending_admin_logins)
async def handle_admin_login_steps(message: Message, bot: Bot):
    uid = message.from_user.id
    if not is_admin(uid):
        return
    state = pending_admin_logins.get(uid)
    if not state:
        return

    step = state["step"]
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
                f"✅ تم إرسال الكود إلى <code>{html.escape(phone)}</code>. أرسل الكود الآن:",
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
            await _finish_login(message, bot, uid, client, phone)
        except SessionPasswordNeededError:
            state["step"] = "await_2fa"
            await message.answer("🔐 الحساب محمي بـ 2FA. أرسل كلمة المرور الآن:")
        except (PhoneCodeInvalidError, PhoneCodeExpiredError):
            await message.answer("❌ الكود غير صحيح أو منتهي. أعد إرساله أو أرسل /cancel.")
        except Exception as e:
            await cancel_pending_login(uid)
            await message.answer(f"❌ خطأ أثناء الدخول: <code>{html.escape(str(e))}</code>", parse_mode="HTML")

    elif step == "await_2fa":
        client: TelegramClient = state["client"]
        phone: str = state["phone"]
        try:
            await client.sign_in(password=text)
            await _finish_login(message, bot, uid, client, phone)
        except PasswordHashInvalidError:
            await message.answer("❌ كلمة المرور غير صحيحة. حاول مرة أخرى أو أرسل /cancel.")
        except Exception as e:
            await cancel_pending_login(uid)
            await message.answer(f"❌ فشل الدخول: <code>{html.escape(str(e))}</code>", parse_mode="HTML")


async def _finish_login(message: Message, bot: Bot, uid: int, client: TelegramClient, phone: str):
    session_string = client.session.save()
    await client.disconnect()
    pending_admin_logins.pop(uid, None)

    token = f"gift_{uuid.uuid4().hex[:8]}"
    save_gift_number(token, phone, session_string)
    await start_watcher(bot, token, session_string)

    link = f"https://t.me/{BOT_USERNAME}?start={token}"
    await message.answer(
        f"🎉 <b>تم إضافة الرقم بنجاح!</b>\n\n"
        f"📱 الرقم: <code>{html.escape(phone)}</code>\n"
        f"🔗 الرابط: <code>{html.escape(link)}</code>",
        parse_mode="HTML",
    )


async def main():
    if not BOT_TOKEN or not API_ID or not API_HASH or not ADMIN_IDS:
        raise RuntimeError("يرجى ضبط GIFT_BOT_TOKEN و API_ID و API_HASH و ADMIN_IDS في متغيرات البيئة.")

    init_db()
    web_runner = await start_web_server()
    bot = Bot(token=BOT_TOKEN)
    await resume_watchers(bot)
    try:
        await dp.start_polling(bot)
    finally:
        await shutdown_all()
        await bot.session.close()
        await web_runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
