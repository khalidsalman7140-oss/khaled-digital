#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""قالب آمن لبوت فرعي: لا يضمّن مفاتيح أو توكنات في الملف الناتج."""

import asyncio
import base64
import json
import logging
import os

import aiohttp
from aiogram import Bot, Dispatcher, Router, types
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import Command, CommandStart
from aiogram.types import BufferedInputFile, Message
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "").strip()
BOT_NAME = {{SAFE_NAME_JSON}}
BOT_PURPOSE = {{SAFE_PURPOSE_JSON}}
BOT_FEATURES = {{FEAT_STR_JSON}}
GEMINI_MODEL = "gemini-flash-latest"
GEMINI_IMAGE_MODEL = os.getenv("GEMINI_IMAGE_MODEL", "gemini-3.1-flash-image").strip()

if not BOT_TOKEN:
    raise RuntimeError("Set BOT_TOKEN in the environment before starting this bot.")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("khaled-subbot")
bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=None))
dp = Dispatcher()
router = Router()

SYSTEM_PROMPT = (
    f"You are {BOT_NAME}, a helpful assistant for this purpose: {BOT_PURPOSE}. "
    "Reply in the user's language, directly and concisely. "
    "Do not claim to perform actions or offer features that are not implemented."
)


async def _gemini(parts: list) -> str:
    if not GEMINI_API_KEY:
        return ""
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                url,
                headers={"x-goog-api-key": GEMINI_API_KEY},
                json={
                    "contents": [{"parts": parts}],
                    "systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
                    "generationConfig": {"temperature": 0.4, "maxOutputTokens": 900},
                },
                timeout=aiohttp.ClientTimeout(total=30),
            ) as response:
                if response.status != 200:
                    return ""
                data = await response.json()
        candidates = data.get("candidates") or []
        content = candidates[0].get("content", {}) if candidates else {}
        return "".join(
            str(part.get("text", ""))
            for part in content.get("parts", [])
            if isinstance(part, dict)
        ).strip()
    except Exception:
        logger.warning("Gemini request failed.")
        return ""


async def _answer(prompt: str) -> str:
    answer = await _gemini([{"text": prompt}])
    if answer:
        return answer
    if not OPENROUTER_API_KEY:
        return "خدمة الذكاء الاصطناعي غير متاحة حالياً."
    try:
        from openai import AsyncOpenAI

        client = AsyncOpenAI(
            api_key=OPENROUTER_API_KEY,
            base_url="https://openrouter.ai/api/v1",
        )
        response = await client.chat.completions.create(
            model="mistralai/mistral-nemo",
            messages=[
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": prompt},
            ],
            max_tokens=900,
            temperature=0.4,
        )
        return str(response.choices[0].message.content or "").strip()
    except Exception:
        logger.warning("OpenRouter request failed.")
        return "تعذر الاتصال بخدمة الذكاء الاصطناعي."


@router.message(CommandStart())
async def start(message: Message):
    abilities = ["المحادثة الذكية"] if GEMINI_API_KEY or OPENROUTER_API_KEY else []
    if GEMINI_API_KEY:
        abilities.append("تحليل الصور")
    abilities_text = " و".join(abilities) if abilities else "لا توجد خدمة ذكاء اصطناعي مهيأة حالياً"
    await message.answer(
        f"مرحباً {message.from_user.first_name or 'بك'}، أنا {BOT_NAME}.\n"
        f"{BOT_PURPOSE}\nالخدمات المتاحة: {abilities_text}."
    )


@router.message(Command("help"))
async def help_command(message: Message):
    await message.answer("أرسل رسالة نصية للمحادثة، أو صورة لتحليلها إذا كانت خدمة Gemini مهيأة.")


@router.message(lambda message: bool(message.text) and not message.text.startswith("/"))
async def text_message(message: Message):
    reply = await _answer(message.text or "")
    await message.answer(reply[:3900])


@router.message(lambda message: bool(message.photo))
async def photo_message(message: Message):
    if not GEMINI_API_KEY:
        await message.answer("تحليل الصور غير مهيأ حالياً.")
        return
    try:
        photo = message.photo[-1]
        image = await message.bot.download(file=photo.file_id)
        encoded = base64.b64encode(image.read()).decode("ascii")
        reply = await _gemini([
            {"inline_data": {"mime_type": "image/jpeg", "data": encoded}},
            {"text": (
                "حلل الصورة الفعلية بالعربية، باختصار ووضوح، وبالعناوين: "
                "ماذا تظهر الصورة، أهم العناصر، النصوص الظاهرة، ملاحظات مهمة، الاستنتاج. "
                "لا تخمّن معلومات غير ظاهرة ولا تعرض JSON."
            )},
        ])
        await message.answer(reply[:3900] if reply else "تعذر تحليل الصورة حالياً.")
    except Exception:
        logger.warning("Image analysis failed.")
        await message.answer("تعذر تحليل الصورة حالياً.")


@router.message(Command("image"))
async def generate_image_command(message: Message):
    if "image" not in BOT_FEATURES.split("، "):
        await message.answer("ميزة إنشاء الصور غير مفعّلة لهذا البوت.")
        return
    prompt = (message.text or "").partition(" ")[2].strip()
    if not prompt:
        await message.answer("استخدم الأمر هكذا: /image وصف الصورة بالعربية")
        return
    if len(prompt) > 1000:
        await message.answer("اختصر وصف الصورة إلى 1000 حرف كحد أقصى.")
        return
    if not GEMINI_API_KEY:
        await message.answer("توليد الصور غير مهيأ لهذا البوت.")
        return

    wait = await message.answer("🎨 جارٍ إنشاء صورة فعلية عبر Gemini...")
    try:
        payload = {
            "model": GEMINI_IMAGE_MODEL,
            "input": [{
                "type": "text",
                "text": (
                    "أنشئ صورة نهائية وفق هذا الوصف العربي. حافظ على أي نص يطلبه "
                    "المستخدم حرفياً وباتجاه من اليمين إلى اليسار، ولا تضف نصاً غير مطلوب.\n\n"
                    + prompt
                ),
            }],
        }
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=120)
        ) as session:
            async with session.post(
                "https://generativelanguage.googleapis.com/v1beta/interactions",
                headers={"x-goog-api-key": GEMINI_API_KEY},
                json=payload,
            ) as response:
                if response.status != 200:
                    await wait.edit_text(
                        "تعذر إنشاء الصورة. تحقق من صلاحية Gemini وحصته."
                    )
                    return
                data = await response.json(content_type=None)
        image_block = next(
            (
                item
                for step in data.get("steps", [])
                if isinstance(step, dict)
                for item in step.get("content", [])
                if isinstance(item, dict)
                and item.get("type") == "image"
                and item.get("data")
            ),
            None,
        )
        if not image_block:
            await wait.edit_text("لم تُرجع خدمة Gemini صورة فعلية لهذا الطلب.")
            return
        image_bytes = base64.b64decode(image_block["data"], validate=True)
        if not image_bytes or len(image_bytes) > 10 * 1024 * 1024:
            await wait.edit_text("حجم الصورة الناتجة غير صالح للإرسال.")
            return
        extension = "jpg" if image_block.get("mime_type") == "image/jpeg" else "png"
        await message.answer_photo(
            BufferedInputFile(image_bytes, filename=f"generated.{extension}"),
            caption=f"✅ صورة مولّدة عبر Gemini\n{prompt[:700]}",
        )
        await wait.delete()
    except Exception:
        logger.warning("Image generation failed.")
        await wait.edit_text("تعذر إنشاء الصورة الآن. لم أرسل بديلاً وهمياً.")


async def main():
    dp.include_router(router)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())