"""Private administration bot for Khaled Digital.

This bot never handles public users. It refuses to start unless its token
resolves to the explicitly configured private owner bot account.
"""

import asyncio
import json
import logging
import os
import sqlite3
from datetime import datetime
from pathlib import Path

from aiogram import Bot, Dispatcher, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import Command, CommandStart
from aiogram.types import Message
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("khaled-owner-bot")

BASE_DIR = Path(__file__).parent
DB_FILE = BASE_DIR / "data" / "bot.db"
SUBBOTS_FILE = BASE_DIR / "data" / "subbots.json"
OWNER_BOT_TOKEN = os.getenv("OWNER_BOT_TOKEN", "").strip()
PUBLIC_BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_ID = int(os.getenv("ADMIN_ID", "8987852755"))
EXPECTED_OWNER_USERNAME = "daralarqmbot"

router = Router()


def _is_admin(message: Message) -> bool:
    return bool(
        message.from_user
        and message.from_user.id == ADMIN_ID
        and message.chat.type == "private"
    )


def _db():
    if not DB_FILE.exists():
        return None
    conn = sqlite3.connect(str(DB_FILE), timeout=5)
    conn.row_factory = sqlite3.Row
    return conn


@router.message(CommandStart())
async def start(message: Message):
    if not _is_admin(message):
        return await message.answer("هذا بوت الإدارة الخاص، ولا يقبل إلا حساب المهندس خالد.")
    await message.answer(
        "بوت الإدارة الخاص بالمهندس خالد.\n"
        "الأوامر: /status /bots /inbox /reply /broadcast"
    )


@router.message(Command("status"))
async def status(message: Message):
    if not _is_admin(message):
        return await message.answer("غير مصرح.")
    conn = _db()
    if conn is None:
        return await message.answer("قاعدة بيانات النظام غير موجودة.")
    try:
        users = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        messages = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        open_requests = conn.execute(
            "SELECT COUNT(*) FROM support_requests WHERE replied_at IS NULL"
        ).fetchone()[0]
        bot_count = 0
        if SUBBOTS_FILE.exists():
            data = json.loads(SUBBOTS_FILE.read_text(encoding="utf-8"))
            bot_count = len(data.get("bots", []))
        await message.answer(
            "حالة خالد الرقمي\n"
            f"البوت العام: {'مهيأ' if PUBLIC_BOT_TOKEN else 'رمزه غير مضبوط'}\n"
            f"بوت الإدارة الخاص: {'مهيأ' if OWNER_BOT_TOKEN else 'رمزه غير مضبوط'}\n"
            f"المستخدمون المسجلون: {users}\n"
            f"الرسائل المسجلة: {messages}\n"
            f"بوتات المستخدمين المسجلة: {bot_count}\n"
            f"طلبات التواصل المفتوحة: {open_requests}",
            parse_mode=None,
        )
    except sqlite3.Error:
        await message.answer("تعذر قراءة حالة قاعدة البيانات.")
    finally:
        conn.close()


@router.message(Command("bots"))
async def bots(message: Message):
    if not _is_admin(message):
        return await message.answer("غير مصرح.")
    try:
        data = json.loads(SUBBOTS_FILE.read_text(encoding="utf-8"))
        items = data.get("bots", [])
        if not items:
            return await message.answer("لا توجد بوتات مسجلة.")
        lines = [
            f"• {str(item.get('name', 'بوت'))[:60]} — @{item.get('username', 'unknown')}"
            for item in items[:50]
        ]
        await message.answer("البوتات المسجلة:\n\n" + "\n".join(lines), parse_mode=None)
    except (OSError, json.JSONDecodeError):
        await message.answer("تعذر قراءة سجل البوتات.")


@router.message(Command("inbox"))
async def inbox(message: Message):
    if not _is_admin(message):
        return await message.answer("غير مصرح.")
    conn = _db()
    if conn is None:
        return await message.answer("قاعدة بيانات النظام غير موجودة.")
    try:
        rows = conn.execute(
            """SELECT id, uid, first_name, username, message, created_at
               FROM support_requests WHERE replied_at IS NULL
               ORDER BY id DESC LIMIT 10"""
        ).fetchall()
        if not rows:
            return await message.answer("لا توجد رسائل تواصل مفتوحة.")
        lines = []
        for row in rows:
            lines.append(
                f"رقم {row['id']} | {row['first_name'] or 'مستخدم'} "
                f"(@{row['username'] or 'بدون اسم مستخدم'}) | UID {row['uid']}\n"
                f"{str(row['message'])[:700]}"
            )
        await message.answer("\n\n──────────\n\n".join(lines), parse_mode=None)
    except sqlite3.Error:
        await message.answer("تعذر قراءة صندوق الرسائل.")
    finally:
        conn.close()


@router.message(Command("reply"))
async def reply_to_request(message: Message):
    if not _is_admin(message):
        return await message.answer("غير مصرح.")
    if not PUBLIC_BOT_TOKEN:
        return await message.answer("لا يمكن الرد: رمز البوت العام غير مضبوط.")
    args = (message.text or "").partition(" ")[2].strip()
    request_id_text, separator, reply_text = args.partition(" ")
    if not separator or not request_id_text.isdigit() or not reply_text.strip():
        return await message.answer("استخدم: /reply رقم_الطلب نص_الرد")

    conn = _db()
    if conn is None:
        return await message.answer("قاعدة بيانات النظام غير موجودة.")
    try:
        row = conn.execute(
            "SELECT uid FROM support_requests WHERE id=? AND replied_at IS NULL",
            (int(request_id_text),),
        ).fetchone()
        if not row:
            return await message.answer("طلب التواصل غير موجود أو سبق الرد عليه.")
        target_uid = int(row["uid"])
    finally:
        conn.close()

    public_bot = Bot(
        token=PUBLIC_BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=None),
    )
    try:
        await public_bot.send_message(target_uid, reply_text[:3500])
    except Exception:
        return await message.answer("تعذر إرسال الرد؛ ربما حظر المستخدم البوت.")
    finally:
        await public_bot.session.close()

    conn = _db()
    if conn is None:
        return await message.answer("أُرسل الرد، لكن تعذر تحديث حالة الطلب.")
    try:
        conn.execute(
            "UPDATE support_requests SET replied_at=? WHERE id=?",
            (datetime.now().isoformat(), int(request_id_text)),
        )
        conn.commit()
    finally:
        conn.close()
    await message.answer(f"✅ أُرسل الرد على الطلب رقم {request_id_text}.")


@router.message(Command("broadcast"))
async def broadcast_opted_in(message: Message):
    if not _is_admin(message):
        return await message.answer("غير مصرح.")
    if not PUBLIC_BOT_TOKEN:
        return await message.answer("لا يمكن الإرسال: رمز البوت العام غير مضبوط.")
    text = (message.text or "").partition(" ")[2].strip()
    if not text:
        return await message.answer("استخدم: /broadcast نص_التحديث")
    conn = _db()
    if conn is None:
        return await message.answer("قاعدة بيانات النظام غير موجودة.")
    try:
        rows = conn.execute(
            "SELECT uid FROM message_consents WHERE revoked_at IS NULL"
        ).fetchall()
        recipients = [int(row["uid"]) for row in rows]
    except sqlite3.Error:
        return await message.answer("جدول الموافقات غير متاح؛ لم يُرسل أي شيء.")
    finally:
        conn.close()

    sent = failed = 0
    public_bot = Bot(
        token=PUBLIC_BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=None),
    )
    try:
        for uid in recipients:
            try:
                await public_bot.send_message(uid, text[:3500])
                sent += 1
            except Exception:
                failed += 1
            await asyncio.sleep(0.05)
    finally:
        await public_bot.session.close()
    await message.answer(
        f"انتهى الإرسال للمشتركين بموافقتهم فقط.\nوصل: {sent}\nتعذر: {failed}",
        parse_mode=None,
    )


async def main():
    if not OWNER_BOT_TOKEN:
        logger.error("OWNER_BOT_TOKEN is not configured; private admin bot is disabled.")
        return
    bot = Bot(
        token=OWNER_BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=None),
    )
    try:
        me = await bot.get_me()
        if (me.username or "").casefold() != EXPECTED_OWNER_USERNAME:
            logger.error(
                "Owner token rejected: it does not match the configured private owner bot."
            )
            return
        dp = Dispatcher()
        dp.include_router(router)
        logger.info("Private owner bot verified and ready.")
        await dp.start_polling(bot, allowed_updates=["message"])
    finally:
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
