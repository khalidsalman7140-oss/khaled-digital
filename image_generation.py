"""Gemini native image generation helpers used by Khaled Digital bots."""

from __future__ import annotations

import base64
import binascii
from typing import Any

import aiohttp


INTERACTIONS_URL = "https://generativelanguage.googleapis.com/v1beta/interactions"
DEFAULT_IMAGE_MODEL = "gemini-3.1-flash-image"
MAX_IMAGE_BYTES = 15 * 1024 * 1024


class ImageGenerationError(RuntimeError):
    """A safe, user-displayable image-generation failure."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def build_image_prompt(user_prompt: str) -> str:
    """Preserve Arabic wording and any explicitly requested text."""
    return (
        "أنشئ صورة نهائية عالية الجودة وفق وصف المستخدم التالي باللغة العربية. "
        "افهم الطلب العربي كما هو ولا تغيّر الأسماء أو النصوص المحددة. "
        "إذا طلب المستخدم كتابة نص داخل الصورة، فاكتبه حرفياً وباتجاه عربي من اليمين إلى اليسار، "
        "ولا تضف نصوصاً أو شعارات غير مطلوبة. إذا لم يطلب نصاً، فلا تضف كتابة. "
        "نفّذ الأسلوب والألوان والتكوين المذكور بدقة، وقدّم الصورة فقط.\n\n"
        f"وصف المستخدم:\n{user_prompt.strip()}"
    )


def _content_blocks(response: dict[str, Any]):
    direct = response.get("output_image") or response.get("outputImage")
    if isinstance(direct, dict):
        yield direct

    steps = response.get("steps")
    if isinstance(steps, list):
        for step in steps:
            if not isinstance(step, dict):
                continue
            content = step.get("content")
            if isinstance(content, list):
                for block in content:
                    if isinstance(block, dict):
                        yield block


def extract_generated_image(response: dict[str, Any]) -> tuple[bytes, str]:
    """Extract the first valid image block from an Interactions API response."""
    for block in _content_blocks(response):
        if block.get("type") not in {"image", "output_image"}:
            continue
        encoded = block.get("data")
        if not isinstance(encoded, str) or not encoded:
            continue
        if encoded.startswith("data:") and "," in encoded:
            encoded = encoded.split(",", 1)[1]
        try:
            image = base64.b64decode(encoded, validate=True)
        except (binascii.Error, ValueError):
            continue
        mime_type = str(block.get("mime_type") or block.get("mimeType") or "image/png")
        if mime_type not in {"image/png", "image/jpeg", "image/webp"}:
            continue
        if not image or len(image) > MAX_IMAGE_BYTES:
            continue
        return image, mime_type
    raise ImageGenerationError("no_image")


async def generate_image(
    user_prompt: str,
    api_key: str,
    model: str = DEFAULT_IMAGE_MODEL,
) -> tuple[bytes, str]:
    """Generate an image with Gemini and return the actual image bytes."""
    if not api_key:
        raise ImageGenerationError("missing_api_key")
    prompt = build_image_prompt(user_prompt)
    timeout = aiohttp.ClientTimeout(total=120, connect=15)
    headers = {"x-goog-api-key": api_key, "Content-Type": "application/json"}
    payload = {
        "model": model,
        "input": [{"type": "text", "text": prompt}],
    }

    try:
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(
                INTERACTIONS_URL, headers=headers, json=payload
            ) as response:
                if response.status == 401:
                    raise ImageGenerationError("invalid_api_key")
                if response.status == 403:
                    raise ImageGenerationError("model_access")
                if response.status == 429:
                    raise ImageGenerationError("quota")
                if response.status >= 500:
                    raise ImageGenerationError("provider_unavailable")
                if response.status != 200:
                    raise ImageGenerationError("request_rejected")
                body = await response.json(content_type=None)
    except ImageGenerationError:
        raise
    except (aiohttp.ClientError, TimeoutError):
        raise ImageGenerationError("network") from None
    except (ValueError, TypeError):
        raise ImageGenerationError("invalid_response") from None

    if not isinstance(body, dict) or body.get("status") in {
        "failed",
        "cancelled",
        "incomplete",
    }:
        raise ImageGenerationError("generation_failed")
    return extract_generated_image(body)


def user_error_message(error: ImageGenerationError) -> str:
    messages = {
        "missing_api_key": "توليد الصور غير مهيأ: مفتاح Gemini غير مضبوط.",
        "invalid_api_key": "تعذر التحقق من إعداد Gemini. راجع المفتاح في أسرار المشروع.",
        "model_access": "حساب Gemini الحالي لا يملك صلاحية نموذج الصور.",
        "quota": "تعذر إنشاء الصورة الآن بسبب حدّ الطلبات أو الحصة المتاحة.",
        "provider_unavailable": "خدمة توليد الصور غير متاحة مؤقتاً.",
        "request_rejected": "رفضت خدمة Gemini الطلب. راجع وصف الصورة وحاول مجدداً.",
        "network": "تعذر الاتصال بخدمة توليد الصور.",
        "invalid_response": "أعادت خدمة الصور استجابة غير صالحة.",
        "generation_failed": "لم تكتمل عملية توليد الصورة.",
        "no_image": "لم تُرجع خدمة Gemini صورة فعلية لهذا الطلب.",
    }
    return messages.get(error.code, "تعذر إنشاء الصورة.")
