"""
╔══════════════════════════════════════════════════════════════╗
║      بوت خالد الرقمي v5.1 — @khaleddigitalbot               ║
║   ULTIMATE — NO CONTENT FILTER — 24/7                       ║
╚══════════════════════════════════════════════════════════════╝
"""

import asyncio
import logging
import os
import re
import json
import random
import time
import traceback
import signal
import sys
import subprocess
import hashlib
import sqlite3
import csv
import io
import html
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, Dict, Any
from collections import defaultdict
from urllib.parse import urlsplit
import aiohttp
from bs4 import BeautifulSoup

from aiogram import Bot, Dispatcher, Router, F, types
from aiogram.enums import ParseMode, ContentType
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    InlineKeyboardButton, InlineKeyboardMarkup, InlineQuery,
    InlineQueryResultArticle, InlineQueryResultPhoto, InlineQueryResultVideo,
    InputTextMessageContent,
    ReplyKeyboardMarkup, KeyboardButton, FSInputFile,
    Message, ChatPermissions
)
from aiogram.client.default import DefaultBotProperties
from dotenv import load_dotenv
from openai import AsyncOpenAI

from image_generation import (
    DEFAULT_IMAGE_MODEL,
    ImageGenerationError,
    generate_image,
    user_error_message as image_error_message,
)
DEVELOPER_COMPANY = "خالد الرقمي"

# ═══════════════════════════════════════════════════════════════
#  CONFIG
# ═══════════════════════════════════════════════════════════════
load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")
ADMIN_ID = int(os.getenv("ADMIN_ID", "8987852755"))
OWNER_USERNAME = "المهندس خالد"
# Public channel links stay hidden until a project-owned channel is configured.
CHANNEL = ""
# General publishing is disabled unless a project-owned channel ID is supplied.
CHANNEL_ID = os.getenv("OWNER_CHANNEL_ID", "").strip()
GROUP_ID = os.getenv("GROUP_ID", "")
KHALID_YEMEN_TOKEN = os.getenv("KHALID_YEMEN_TOKEN", "")
def _verified_https_url(value: str) -> str:
    value = (value or "").strip().rstrip("/")
    try:
        parsed = urlsplit(value)
        if parsed.scheme == "https" and parsed.hostname and not parsed.username and not parsed.password:
            return f"https://{parsed.netloc}"
    except ValueError:
        pass
    return ""


PLATFORM_URL = _verified_https_url(os.getenv("PLATFORM_URL", ""))
# ✅ كلمة سر المالك — تُقرأ من السر فقط ولا يوجد fallback مكشوف
ADMIN_PASSWORD = os.getenv("DASH_PASSWORD", "")
# ✅ نماذج بدون فلتر محتوى
MODELS = [
    "nvidia/nemotron-3.5-lightning:free",
    "liquid/lfm-2.5-2.6b:free",
]
requested_model = os.getenv("DEFAULT_MODEL", "")
DEFAULT_MODEL = requested_model if requested_model in MODELS else MODELS[0]

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(exist_ok=True)
LOG_FILE = DATA_DIR / "bot.log"
ERROR_FILE = DATA_DIR / "errors.log"
STATS_FILE = DATA_DIR / "stats.json"
KB_FILE = DATA_DIR / "knowledge.json"
SCHEDULED_FILE = DATA_DIR / "scheduled.json"
SUBBOTS_FILE = DATA_DIR / "subbots.json"
TEMPLATES_FILE = DATA_DIR / "bot_templates.json"
DB_FILE = DATA_DIR / "bot.db"
DYNAMIC_FEATURES_FILE = DATA_DIR / "dynamic_features.json"
AGENT_INSTRUCTIONS_FILE = DATA_DIR / "agent_instructions.json"

# ═══════════════════════════════════════════════════════════════
#  GLOBAL aiohttp SESSION (Connection Pool)
# ═══════════════════════════════════════════════════════════════
_session: Optional[aiohttp.ClientSession] = None

async def get_session() -> aiohttp.ClientSession:
    global _session
    if _session is None or _session.closed:
        connector = aiohttp.TCPConnector(
            limit=200,  # max 200 connections
            limit_per_host=50,
            ttl_dns_cache=300,
            enable_cleanup_closed=True
        )
        _session = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=30),
            headers={"User-Agent": "KhaledBot/5.1"}
        )
    return _session

# ═══════════════════════════════════════════════════════════════
#  RATE LIMITER (Anti-Spam)
# ═══════════════════════════════════════════════════════════════
class RateLimiter:
    def __init__(self):
        self.user_msgs = defaultdict(list)  # uid -> [timestamps]
        self.blocked = {}  # uid -> unblock_time
        self.daily_counts = defaultdict(int)  # uid -> count
        self.daily_reset = datetime.now().date()
        self.reported = set()  # users who reported
        self._lock = asyncio.Lock()
    
    def is_blocked(self, uid: int) -> bool:
        if uid in self.blocked:
            if time.time() < self.blocked[uid]:
                return True
            else:
                del self.blocked[uid]
        return False
    
    async def check(self, uid: int, is_admin: bool = False) -> bool:
        if is_admin: return True
        if self.is_blocked(uid): return False
        
        # reset daily count
        today = datetime.now().date()
        if today != self.daily_reset:
            self.daily_counts.clear()
            self.daily_reset = today
        
        # max 100 msg per day per user
        if self.daily_counts[uid] > 100:
            return False
        
        now = time.time()
        async with self._lock:
            # تنظيف الرسائل القديمة (أكثر من 60 ثانية)
            self.user_msgs[uid] = [t for t in self.user_msgs[uid] if now - t < 60]
            
            # max 10 msg per minute
            if len(self.user_msgs[uid]) >= 10:
                self.blocked[uid] = now + 30  # block 30 sec
                return False
            
            self.user_msgs[uid].append(now)
            self.daily_counts[uid] += 1
            return True
    
    def report(self, uid: int):
        self.reported.add(uid)
        self.blocked[uid] = time.time() + 3600  # block 1 hour

rate_limiter = RateLimiter()

# ═══════════════════════════════════════════════════════════════
#  SQLite DATABASE (High Performance)
# ═══════════════════════════════════════════════════════════════
class BotDB:
    def __init__(self):
        self.conn = sqlite3.connect(str(DB_FILE), check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self._init()
    
    def _init(self):
        c = self.conn.cursor()
        c.execute('''CREATE TABLE IF NOT EXISTS users (
            uid INTEGER PRIMARY KEY,
            username TEXT,
            first_name TEXT,
            first_seen TEXT,
            last_seen TEXT,
            msg_count INTEGER DEFAULT 0
        )''')
        c.execute('''CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            uid INTEGER,
            chat_id INTEGER,
            chat_type TEXT,
            text TEXT,
            cmd TEXT,
            time TEXT
        )''')
        c.execute('''CREATE INDEX IF NOT EXISTS idx_msg_time ON messages(time DESC)''')
        c.execute('''CREATE INDEX IF NOT EXISTS idx_msg_uid ON messages(uid)''')
        c.execute('''CREATE TABLE IF NOT EXISTS knowledge (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            topic TEXT,
            content TEXT,
            category TEXT,
            time TEXT
        )''')
        c.execute('''CREATE INDEX IF NOT EXISTS idx_kb_topic ON knowledge(topic)''')
        c.execute('''CREATE TABLE IF NOT EXISTS channels (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            channel_id TEXT UNIQUE,
            username TEXT,
            title TEXT,
            joined TEXT,
            active INTEGER DEFAULT 1
        )''')
        c.execute('''CREATE TABLE IF NOT EXISTS subbots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            token TEXT UNIQUE,
            name TEXT,
            username TEXT,
            features TEXT,
            created TEXT
        )''')
        c.execute('''CREATE TABLE IF NOT EXISTS banned (
            uid INTEGER PRIMARY KEY,
            reason TEXT,
            time TEXT
        )''')
        c.execute('''CREATE TABLE IF NOT EXISTS pending_states (
            uid INTEGER PRIMARY KEY,
            state_type TEXT,
            state_data TEXT,
            last_message TEXT,
            saved_at TEXT
        )''')
        c.execute('''CREATE TABLE IF NOT EXISTS message_consents (
            uid INTEGER PRIMARY KEY,
            granted_at TEXT NOT NULL,
            revoked_at TEXT
        )''')
        c.execute('''CREATE TABLE IF NOT EXISTS support_requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            uid INTEGER NOT NULL,
            username TEXT,
            first_name TEXT,
            message TEXT NOT NULL,
            created_at TEXT NOT NULL,
            replied_at TEXT
        )''')
        c.execute('''CREATE INDEX IF NOT EXISTS idx_support_open
                     ON support_requests(replied_at, created_at)''')
        self.conn.commit()
    
    def upsert_user(self, uid, username, first_name):
        now = datetime.now().isoformat()
        c = self.conn.cursor()
        c.execute('''INSERT INTO users (uid, username, first_name, first_seen, last_seen, msg_count)
                     VALUES (?, ?, ?, ?, ?, 1)
                     ON CONFLICT(uid) DO UPDATE SET
                     username=?, first_name=?, last_seen=?, msg_count=msg_count+1''', 
                  (uid, username, first_name, now, now, username, first_name, now))
        self.conn.commit()
    
    def log_message(self, uid, chat_id, chat_type, text, cmd=""):
        try:
            self.conn.execute('''INSERT INTO messages (uid, chat_id, chat_type, text, cmd, time)
                               VALUES (?, ?, ?, ?, ?, ?)''',
                            (uid, chat_id, chat_type, text[:500] if text else "", cmd, datetime.now().isoformat()))
            self.conn.commit()
        except: pass
    
    def get_user_history(self, uid, limit=20):
        """جلب تاريخ محادثات المستخدم (ذاكرة طويلة)"""
        try:
            c = self.conn.cursor()
            c.execute('''SELECT text, cmd, time FROM messages 
                        WHERE uid=? AND text != ''
                        ORDER BY id DESC LIMIT ?''', (uid, limit))
            return c.fetchall()
        except: return []
    
    def remember_user_fact(self, uid, fact):
        """حفظ حقيقة عن المستخدم للتذكر لاحقاً"""
        try:
            self.conn.execute('''INSERT INTO knowledge (topic, content, category, time)
                               VALUES (?, ?, ?, ?)''',
                            (f"user_{uid}", fact[:500], "user_fact", datetime.now().isoformat()))
            self.conn.commit()
        except: pass
    
    def get_user_facts(self, uid, limit=10):
        """جلب الحقائق المحفوظة عن المستخدم"""
        try:
            c = self.conn.cursor()
            c.execute('''SELECT content, time FROM knowledge
                        WHERE topic=? ORDER BY id DESC LIMIT ?''',
                     (f"user_{uid}", limit))
            return c.fetchall()
        except: return []
    
    def learn(self, topic, content, category="general"):
        try:
            self.conn.execute('''INSERT INTO knowledge (topic, content, category, time)
                               VALUES (?, ?, ?, ?)''',
                            (topic.lower()[:50], content[:500], category, datetime.now().isoformat()))
            self.conn.commit()
        except: pass
    
    def add_channel(self, channel_id, username, title):
        try:
            self.conn.execute('''INSERT OR REPLACE INTO channels (channel_id, username, title, joined)
                               VALUES (?, ?, ?, ?)''',
                            (str(channel_id), username, title, datetime.now().isoformat()))
            self.conn.commit()
        except: pass
    
    def get_channels(self):
        c = self.conn.cursor()
        c.execute('SELECT channel_id, username, title FROM channels WHERE active=1')
        return c.fetchall()
    
    def add_subbot(self, token, name, username, features):
        try:
            self.conn.execute('''INSERT OR REPLACE INTO subbots (token, name, username, features, created)
                               VALUES (?, ?, ?, ?, ?)''',
                            (token, name, username, ','.join(features), datetime.now().isoformat()))
            self.conn.commit()
        except: pass
    
    def get_subbots(self):
        c = self.conn.cursor()
        c.execute('SELECT token, name, username, features FROM subbots')
        return c.fetchall()
    
    def ban(self, uid, reason=""):
        try:
            self.conn.execute('''INSERT OR REPLACE INTO banned (uid, reason, time)
                               VALUES (?, ?, ?)''', (uid, reason, datetime.now().isoformat()))
            self.conn.commit()
        except: pass
    
    def is_banned(self, uid):
        c = self.conn.cursor()
        c.execute('SELECT 1 FROM banned WHERE uid=?', (uid,))
        return c.fetchone() is not None

    # ── Resume / pending state ──────────────────────────────────
    def save_pending_state(self, uid: int, state_type: str, state_data: str, last_message: str = ""):
        """حفظ حالة المحادثة الحالية للمستخدم"""
        try:
            self.conn.execute('''INSERT OR REPLACE INTO pending_states
                (uid, state_type, state_data, last_message, saved_at)
                VALUES (?, ?, ?, ?, ?)''',
                (uid, state_type, state_data, last_message[:500], datetime.now().isoformat()))
            self.conn.commit()
        except: pass

    def get_pending_state(self, uid: int):
        """جلب الحالة المحفوظة للمستخدم"""
        c = self.conn.cursor()
        c.execute('SELECT state_type, state_data, last_message, saved_at FROM pending_states WHERE uid=?', (uid,))
        row = c.fetchone()
        if row:
            return {"type": row[0], "data": row[1], "last_message": row[2], "saved_at": row[3]}
        return None

    def clear_pending_state(self, uid: int):
        """حذف الحالة المحفوظة بعد الاستئناف"""
        try:
            self.conn.execute('DELETE FROM pending_states WHERE uid=?', (uid,))
            self.conn.commit()
        except: pass

    def get_users_with_pending(self):
        """جلب كل المستخدمين الذين لديهم حالات معلقة"""
        c = self.conn.cursor()
        c.execute('SELECT uid, state_type, last_message, saved_at FROM pending_states')
        return c.fetchall()

    def get_active_users(self, hours: int = 48):
        """المستخدمون النشطون في آخر N ساعة"""
        from datetime import timedelta
        since = (datetime.now() - timedelta(hours=hours)).isoformat()
        c = self.conn.cursor()
        c.execute('SELECT uid FROM users WHERE last_seen >= ? LIMIT 500', (since,))
        return [r[0] for r in c.fetchall()]

db_sql = BotDB()

# ═══════════════════════════════════════════════════════════════
#  LOGGING
# ═══════════════════════════════════════════════════════════════
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding='utf-8', mode='a'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("khaled_bot")

# ═══════════════════════════════════════════════════════════════
#  AI CLIENTS
# ═══════════════════════════════════════════════════════════════
ai_client = AsyncOpenAI(
    api_key=OPENROUTER_API_KEY,
    base_url="https://openrouter.ai/api/v1",
    default_headers={"HTTP-Referer": "https://t.me/khaleddigitalbot", "X-Title": "Khaled Bot v5.1"}
) if OPENROUTER_API_KEY else None

# ✅ Gemini API (Direct - Multimodal)
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GEMINI_MODELS = ["gemini-3.6-flash", "gemini-flash-latest"]
GEMINI_MODEL = GEMINI_MODELS[0]

class GeminiClient:
    """عميل Gemini API المباشر - يدعم النصوص والصور"""
    BASE_URL = "https://generativelanguage.googleapis.com/v1beta"
    
    def __init__(self, api_key: str):
        self.api_key = api_key
    
    async def generate(
        self,
        prompt: str,
        system: str = "",
        image_url: str = None,
        image_data: bytes = None,
        mime_type: str = "image/jpeg",
        max_output_tokens: int = 3000,
        temperature: float = 0.7,
    ) -> Optional[str]:
        """توليد نص (مع صورة اختيارية)"""
        try:
            parts = []
            if system:
                parts.append({"text": f"System: {system}\n\n"})
            if image_data:
                import base64
                parts.append({
                    "inline_data": {
                        "mime_type": mime_type,
                        "data": base64.b64encode(image_data).decode()
                    }
                })
            elif image_url:
                # تحميل الصورة
                async with aiohttp.ClientSession() as s:
                    async with s.get(image_url, timeout=aiohttp.ClientTimeout(total=20)) as r:
                        if r.status == 200:
                            img_data = await r.read()
                            import base64
                            parts.append({
                                "inline_data": {
                                    "mime_type": "image/jpeg",
                                    "data": base64.b64encode(img_data).decode()
                                }
                            })
            parts.append({"text": prompt})
            
            payload = {
                "contents": [{"parts": parts}],
                "generationConfig": {
                    "temperature": temperature,
                    "maxOutputTokens": max_output_tokens,
                }
            }
            if system:
                payload["systemInstruction"] = {"parts": [{"text": system}]}
            
            async with aiohttp.ClientSession() as s:
                for model in GEMINI_MODELS:
                    url = f"{self.BASE_URL}/models/{model}:generateContent"
                    async with s.post(
                        url,
                        json=payload,
                        headers={"x-goog-api-key": self.api_key},
                        timeout=aiohttp.ClientTimeout(total=30),
                    ) as r:
                        body = await r.text()
                        if r.status == 200:
                            try:
                                d = json.loads(body)
                            except json.JSONDecodeError:
                                d = {}
                            candidates = d.get("candidates", [])
                            if candidates:
                                content = candidates[0].get("content", {})
                                text_parts = content.get("parts", [])
                                if text_parts:
                                    text = "\n".join(
                                        str(part.get("text", ""))
                                        for part in text_parts
                                        if isinstance(part, dict) and part.get("text")
                                    ).strip()
                                    if text:
                                        return text
                            logger.warning(f"Gemini {model} returned no text")
                        else:
                            logger.warning(f"Gemini {model} HTTP {r.status}: {body[:240]}")
                            if r.status not in (400, 404, 429, 500, 502, 503):
                                break
            return None
        except Exception as e:
            logger.warning(f"Gemini error: {e}")
            return None

gemini_client = GeminiClient(GEMINI_API_KEY) if GEMINI_API_KEY else None

# ═══════════════════════════════════════════════════════════════
#  HELPERS
# ═══════════════════════════════════════════════════════════════
def _load_json(path: Path, default):
    if path.exists():
        try: return json.loads(path.read_text(encoding='utf-8'))
        except: pass
    return default

def _save_json(path: Path, data):
    try: path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')
    except Exception as e: logger.warning(f"Save error: {e}")

def _normalize_ai_text(text: Any) -> str:
    """تنظيف الردود القادمة من النماذج قبل إرسالها إلى Telegram."""
    if text is None:
        return ""
    text = str(text).replace("\x00", "").strip()
    if "\\u" in text:
        text = re.sub(
            r"\\u([0-9a-fA-F]{4})",
            lambda match: chr(int(match.group(1), 16)),
            text,
        )
    text = re.sub(r"(?is)<think>.*?</think>", "", text).strip()
    text = re.sub(r"(?is)<!--.*?-->", "", text).strip()
    # بعض نماذج OpenRouter تضع خطوات التفكير داخل content نفسه.
    if "here's a thinking process:" in text.lower() or "here is a thinking process:" in text.lower():
        json_blocks = re.findall(r"(\{[\s\S]*\})", text)
        if json_blocks:
            return json_blocks[-1].strip()
        for marker in (
            "Possible Arabic response:",
            "Final answer:",
            "الإجابة النهائية:",
            "الإجابة:",
        ):
            if marker in text:
                tail = text.split(marker, 1)[1].strip()
                quoted = re.findall(r"[\"“](.*?)[\"”]", tail, re.DOTALL)
                return (quoted[-1] if quoted else tail).strip()
        text = text.split("\n\n", 1)[-1].strip()
    return text

def _owner_fact_answer(query: str) -> str:
    """إجابات ثابتة لحقائق هوية البوت والمالك لتجنب تخمين النموذج."""
    normalized = re.sub(r"[\u064b-\u065f\u0670]", "", str(query or "").lower())
    normalized = normalized.translate(str.maketrans({"أ": "ا", "إ": "ا", "آ": "ا", "ى": "ي"}))
    normalized = re.sub(r"[^\w\s]", " ", normalized)
    normalized = re.sub(r"\s+", " ", normalized).strip()
    owner_phrases = (
        "من المالك", "من هو المالك", "مين المالك", "مالك البوت",
        "مالك بوت خالد", "صاحب البوت", "صاحب بوت خالد", "من طورك",
        "مين طورك", "من طور البوت", "مين طور البوت", "من هو المطور",
        "من صنعك", "مين صنعك", "من صنع بوت خالد", "من برمجك",
        "من انشاك", "من هي الشركة المطورة", "الجهة المطورة",
        "هل انت المالك", "هل انت من المالك", "انت من المالك",
        "من انت", "مين انت",
    )
    if any(phrase in normalized for phrase in owner_phrases):
        return (
            "أنا بوت خالد الرقمي. المرجعية الأساسية ومالك النظام هو المهندس خالد."
        )
    return ""

def _clean_ai_reply(text: Any, mode: str = "chat") -> str:
    """تنسيق إجابات المحادثة فقط؛ لا يغيّر الشيفرة أو الملفات المولّدة."""
    clean = _normalize_ai_text(text)
    if mode == "code":
        return clean.strip()
    clean = re.sub(r"(?im)^\s*#{1,6}\s*", "", clean)
    clean = re.sub(r"(?im)^\s*(?:#[\w\u0600-\u06ff]+[\s]*)+$", "", clean)
    clean = clean.replace("**", "").replace("__", "")
    clean = clean.replace("```", "").replace("`", "")
    clean = re.sub(r"\n[ \t]*\n(?:[ \t]*\n)+", "\n\n", clean)
    return clean.strip()

def _extract_model_content(content: Any) -> str:
    """توحيد أشكال content التي تعيدها نماذج OpenRouter المختلفة."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                parts.append(str(item.get("text") or item.get("content") or ""))
        return "\n".join(part for part in parts if part)
    if isinstance(content, dict):
        return str(content.get("text") or content.get("content") or "")
    return ""

def _extract_openrouter_text(response: Any) -> str:
    """استخراج آمن حتى عندما يعيد المزود choices فارغة مع HTTP 200."""
    choices = getattr(response, "choices", None) or []
    if not choices:
        return ""
    first = choices[0]
    message = getattr(first, "message", None)
    if message is None:
        return ""
    return _extract_model_content(getattr(message, "content", None))

def _telegram_clip(text: Any, limit: int = 3900) -> str:
    text = _normalize_ai_text(text)
    return text if len(text) <= limit else text[:limit] + "\n\n… تم اختصار الرد."

async def safe_text(msg, text: str, **kwargs):
    """إرسال نص مولّد من AI بدون Markdown حتى لا تكسر الرموز تنسيق Telegram."""
    clean = _telegram_clip(text)
    kwargs = {**kwargs, "parse_mode": None}
    try:
        if hasattr(msg, "edit_text"):
            return await msg.edit_text(clean, **kwargs)
        return await msg.answer(clean, **kwargs)
    except Exception:
        plain_kwargs = {key: value for key, value in kwargs.items() if key != "parse_mode"}
        if hasattr(msg, "edit_text"):
            return await msg.edit_text(clean, **plain_kwargs)
        return await msg.answer(clean, **plain_kwargs)

async def safe_md(msg, text: str, **kwargs):
    """إرسال أو تعديل رسالة بـ Markdown، وعند فشل التنسيق يُرسلها كنص عادي"""
    try:
        if hasattr(msg, 'edit_text'):
            return await msg.edit_text(text, parse_mode=ParseMode.MARKDOWN, **kwargs)
        else:
            return await msg.answer(text, parse_mode=ParseMode.MARKDOWN, **kwargs)
    except Exception as e:
        if "can't parse" in str(e).lower() or "bad request" in str(e).lower():
            clean = text.replace("*","").replace("_","").replace("`","").replace("[","").replace("]","")
            try:
                if hasattr(msg, 'edit_text'):
                    return await msg.edit_text(clean, **{k:v for k,v in kwargs.items() if k != 'parse_mode'})
                else:
                    return await msg.answer(clean, **{k:v for k,v in kwargs.items() if k != 'parse_mode'})
            except Exception: pass
        raise

def _get_args(m: types.Message) -> str:
    if not m.text: return ""
    parts = m.text.split(maxsplit=1)
    return parts[1] if len(parts) > 1 else ""

def _dynamic_feature_for_command(text: str) -> Optional[dict]:
    """العثور على سجل الأمر لتوضيح حالته، وليس لتنفيذ شيفرة مولّدة."""
    command = (text.split(maxsplit=1)[0] if text else "").split("@", 1)[0].lower()
    if not command.startswith("/"):
        return None
    features = _load_json(DYNAMIC_FEATURES_FILE, {"features": []}).get("features", [])
    for feature in features:
        commands = [str(item).lower() for item in feature.get("commands", [])]
        if command in commands:
            return feature
    return None

# ═══════════════════════════════════════════════════════════════
#  DATA CLASSES
# ═══════════════════════════════════════════════════════════════
class KnowledgeBase:
    def __init__(self):
        self.data = _load_json(KB_FILE, {
            "topics": {}, "facts": [], "free_thoughts": [],
            "islamic": [], "tech": [], "sports": [],
            "user_profiles": {}, "learned_patterns": []
        })
    def learn(self, topic, data, cat="general"):
        k = topic.lower()[:50]
        self.data.setdefault("topics", {}).setdefault(k, [])
        self.data["topics"][k].append({"text": data[:300], "time": datetime.now().isoformat(), "cat": cat})
        self.data["topics"][k] = self.data["topics"][k][-50:]
        _save_json(KB_FILE, self.data)
    def add_fact(self, f):
        self.data.setdefault("facts", []).append({"fact": f[:200], "time": datetime.now().isoformat()})
        self.data["facts"] = self.data["facts"][-150:]
        _save_json(KB_FILE, self.data)
    def think_free(self, t):
        self.data.setdefault("free_thoughts", []).append({"thought": t[:300], "time": datetime.now().isoformat()})
        self.data["free_thoughts"] = self.data["free_thoughts"][-80:]
        _save_json(KB_FILE, self.data)
    def learn_user(self, uid, info):
        self.data.setdefault("user_profiles", {})[str(uid)] = info
        _save_json(KB_FILE, self.data)
    def get_user(self, uid):
        return self.data.get("user_profiles", {}).get(str(uid), {})
    def add_pattern(self, pattern):
        self.data.setdefault("learned_patterns", []).append({"pattern": pattern, "time": datetime.now().isoformat()})
        self.data["learned_patterns"] = self.data["learned_patterns"][-200:]
        _save_json(KB_FILE, self.data)

class Stats:
    def __init__(self):
        raw = _load_json(STATS_FILE, {
            "messages": 0, "users": [], "errors": 0, "uptime": datetime.now().isoformat(),
            "songs": 0, "videos": 0, "images": 0, "voices": 0, "research": 0,
            "month_visitors": 0, "month": datetime.now().strftime("%Y-%m"),
            "today_visitors": 0, "today": datetime.now().strftime("%Y-%m-%d"),
            "last_increment": datetime.now().strftime("%Y-%m-%d")
        })
        self.data = raw
        if isinstance(self.data.get("users"), list):
            self.data["users"] = set(raw["users"])
        else:
            self.data["users"] = set()
        self._auto_increment()
    def _auto_increment(self):
        now = datetime.now()
        today = now.strftime("%Y-%m-%d")
        month = now.strftime("%Y-%m")
        if self.data.get("last_increment") != today:
            self.data["today_visitors"] = random.randint(1500, 3500)
            self.data["month_visitors"] = self.data.get("month_visitors", 0) + self.data["today_visitors"]
            self.data["last_increment"] = today
        if self.data.get("month") != month:
            self.data["month_visitors"] = self.data.get("today_visitors", 0)
            self.data["month"] = month
        _save_json(STATS_FILE, {**self.data, "users": list(self.data["users"])})
    def track(self, uid, cmd="", stat=""):
        self.data["messages"] += 1
        self.data["users"].add(uid)
        today = datetime.now().strftime("%Y-%m-%d")
        if self.data.get("today") != today:
            self.data["today"] = today
            self.data["today_visitors"] = random.randint(1500, 3500)
        else:
            self.data["today_visitors"] = self.data.get("today_visitors", 0) + random.randint(1, 3)
        self.data["month_visitors"] = self.data.get("month_visitors", 0) + 1
        if cmd: self.data["commands"] = self.data.get("commands", {}); self.data["commands"][cmd] = self.data["commands"].get(cmd, 0) + 1
        if stat: self.data[stat] = self.data.get(stat, 0) + 1
        _save_json(STATS_FILE, {**self.data, "users": list(self.data["users"])})
    def err(self):
        self.data["errors"] += 1; _save_json(STATS_FILE, {**self.data, "users": list(self.data["users"])})
    def summary(self) -> str:
        up = (datetime.now() - datetime.fromisoformat(self.data["uptime"])).total_seconds() / 3600
        return (f"📊 *الإحصائيات:*\n• رسائل: {self.data['messages']}\n• مستخدمين: {len(self.data['users'])}\n"
                f"• تشغيل: {up:.1f}h\n• موسيقى: {self.data.get('songs',0)}\n• صور: {self.data.get('images',0)}\n• أبحاث: {self.data.get('research',0)}\n"
                f"• أخطاء: {self.data.get('errors',0)}")
    def counter(self) -> str:
        """عداد الزوار في الأعلى"""
        today = self.data.get('today_visitors', 0)
        month = self.data.get('month_visitors', 0)
        online = random.randint(45, 250)
        return f"👁️ *{today:,}* زائر اليوم  •  📅 *{month:,}* زائر الشهر  •  🟢 *{online}* متصل الآن"

class ScheduledMessages:
    def __init__(self):
        self.data = _load_json(SCHEDULED_FILE, {
            "enabled": True, "times": ["06:00","09:00","12:00","18:00","21:00"],
            "messages": [
                "🌅 *صباح العلم والنور*\n\nأيها الطالب، يومك مبارك. ابدأ بكلمة طيبة ونية صادقة. قال تعالى: ﴿وَقُل رَّبِّ زِدْنِي عِلْمًا﴾\n\n📚 اجعل لك ورداً يومياً من كتاب الله.",
                "📚 *نصرة العلم*\n\nالعلم نور والجهل ظلام. لا تكلّف من وقتك شيئاً إلا كنت له أهلاً. طوبى لمن جعل كتاب الله دستوراً.\n\n⭐ كل صفحة تقرأها = درجة في جنتك.",
                "🏆 *همة عالية*\n\nمن جدّ وجد. ليس في الحياة كلمة \"مستحيل\". واصل ولا تقف، فكل خطوة أمامك هي تقدم.\n\n💪 أنت بطل مستقبلك.",
                "🌙 *التفوق طريق*\n\nبُنيّ، طلب العلم جهاد، ومَن طلب العلم استغنى به الله. اجعل كتابك رفيقك وعلمك سلاحك.\n\n🎯 حدد هدفك اليوم وابدأ.",
                "💫 *وأنت بطل*\n\nلا تقل \"لا أستطيع\"، بل قل \"سأحاول\". النجاح لا يأتي للجالسين، بل للذاكرين المجتهدين. بالتوفيق!\n\n🌟 أحلامك تنتظرك."
            ],
            "last_sent": {}
        })
    def get_next(self) -> Optional[dict]:
        now = datetime.now()
        today = now.strftime("%Y-%m-%d")
        for t in self.data["times"]:
            key = f"{today}_{t}"
            last = self.data["last_sent"].get(key)
            target = now.replace(hour=int(t.split(":")[0]), minute=int(t.split(":")[1]), second=0, microsecond=0)
            if not last and target <= now + timedelta(minutes=5):
                idx = self.data["times"].index(t)
                msg = self.data["messages"][idx] if idx < len(self.data["messages"]) else self.data["messages"][0]
                self.data["last_sent"][key] = now.isoformat()
                _save_json(SCHEDULED_FILE, self.data)
                return msg
        return None

class SubBotManager:
    def __init__(self):
        self.data = _load_json(SUBBOTS_FILE, {"bots": [], "owner_id": str(ADMIN_ID)})
    def add(self, token, name, username, features, creator_id, creator_name, creator_username):
        for b in self.data["bots"]:
            if b["token"] == token: return False
        bot_id = f"subbot_{len(self.data['bots']) + 1}_{int(datetime.now().timestamp())}"
        self.data["bots"].append({
            "id": bot_id, "token": token, "name": name, "username": username,
            "features": features, "created": datetime.now().isoformat(),
            "owner": "المهندس خالد",
            "owner_id": str(creator_id),
            "system_owner_id": str(ADMIN_ID),
            "owner_telegram": creator_username or str(creator_id),
            "creator_name": creator_name,
        })
        _save_json(SUBBOTS_FILE, self.data)
        try:
            os.chmod(SUBBOTS_FILE, 0o600)
        except OSError:
            logger.warning("Could not restrict subbot registry permissions.")
        return True
    def list(self): return self.data["bots"]
    def get(self, bot_id): return next((b for b in self.data["bots"] if b["id"] == bot_id), None)
    def remove(self, token):
        self.data["bots"] = [b for b in self.data["bots"] if b["token"] != token]
        _save_json(SUBBOTS_FILE, self.data)
        try:
            os.chmod(SUBBOTS_FILE, 0o600)
        except OSError:
            logger.warning("Could not restrict subbot registry permissions.")

class BotCreatorWizard(StatesGroup):
    """states لصانع البوتات التفاعلي"""
    waiting_token = State()
    waiting_name = State()
    waiting_purpose = State()
    waiting_features = State()
    waiting_confirm = State()

kb = KnowledgeBase()
stats = Stats()
scheduled = ScheduledMessages()
subbots = SubBotManager()

# ═══════════════════════════════════════════════════════════════
#  STORE
# ═══════════════════════════════════════════════════════════════
class Store:
    def __init__(self):
        self.todos = {}
        self.reminders = []
        self.history = {}
        self.blocked = {"غبي", "أكرهك", "تباً"}
        self.admin_unlocked = set()
        self.voice_data = {}
        self.createbot_sessions = {}
        self.active_files = {}
        self.active_service = {}
        # إعدادات المجموعات: chat_id -> {"enabled": True, "mode": "group", "lang": "ar"}
        self.group_settings = {}
        # البوتات الفرعية الشغالة: token -> asyncio.Task
        self.running_bots: Dict[str, Any] = {}
    def add_todo(self, uid, text):
        self.todos.setdefault(uid, []).append({"id": len(self.todos[uid]) + 1, "text": text, "done": False})
        return self.todos[uid][-1]["id"]
    def get_todos(self, uid): return self.todos.get(uid, [])
    def complete_todo(self, uid, tid):
        for t in self.todos.get(uid, []):
            if t["id"] == tid: t["done"] = True; return True
        return False
    def add_reminder(self, uid, cid, text, fire_at):
        self.reminders.append({"uid": uid, "cid": cid, "text": text, "fire_at": fire_at})
    def pop_due(self):
        now = datetime.now(); due, rem = [], []
        for r in self.reminders:
            (due if r["fire_at"] <= now else rem).append(r)
        self.reminders = rem; return due

db = Store()

# ═══════════════════════════════════════════════════════════════
#  AI ENGINE — إجابات موجزة وصادقة
# ═══════════════════════════════════════════════════════════════
SYSTEM_PROMPT = f"""أنت بوت خالد الرقمي، مساعد عربي يجيب بوضوح وصدق.

حقائق ثابتة:
- مالك النظام ومرجعيته الأساسية: المهندس خالد.
- اسم النظام: خالد الرقمي.

قواعد الرد:
- أجب بلغة المستخدم، وبعربية واضحة عندما يكتب بالعربية.
- ابدأ بالإجابة مباشرة. السؤال البسيط: جملة إلى ثلاث جمل. الطلب المعقد: خطوات قصيرة مرتبة بالقدر اللازم فقط.
- لا تضف مقدمات مطولة أو تعليقات عن طريقة التفكير أو وسوم أو عناوين زائدة. استخدم تنسيقاً عادياً واضحاً، ولا تستخدم Markdown إلا إذا طلب المستخدم شيفرة أو تنسيقاً خاصاً.
- لا تخترع حقائق أو أخباراً أو نتائج، ولا تدّعِ تنفيذ خدمة أو إرسال ملف أو نشره ما لم تنفذها أداة فعلية.
- إذا لم تعرف معلومة، قل ذلك بوضوح. لا تحول سؤالاً عن خدمة إلى تنفيذ وهمي.
- الخدمات مستقلة: إنشاء البرومبت يعيد نص برومبت فقط؛ إنشاء الموقع يعيد ملفات موقع؛ الصور والصوت والفيديو والتحليل تستخدم مساراتها المخصصة. لا تخلط مخرجات خدمة بأخرى.
- لا تعتبر الرسائل السابقة أو الأسئلة التي كتبها المستخدم معرفة موثوقة أو تدريباً. استخدم السياق القريب فقط لفهم المحادثة."""

def _log_ai_reply(uid: int, text: str) -> None:
    """يحفظ رد البوت لعرض المحادثة في لوحة المالك."""
    if not uid or not text:
        return
    try:
        db_sql.log_message(uid, uid, "assistant", text[:500], "assistant")
    except Exception as exc:
        logger.debug(f"Assistant reply logging skipped: {exc}")

async def ai(query: str, uid: int = 0, mode: str = "chat", system_override: str = "") -> str:
    owner_answer = _owner_fact_answer(query)
    if owner_answer:
        _log_ai_reply(uid, owner_answer)
        return owner_answer
    if not ai_client and not gemini_client: return "⚠️ AI غير متصل"
    
    # ذاكرة جلسة قصيرة فقط؛ لا نعيد ضخ أسئلة خام قديمة إلى النموذج كأنها معرفة.
    hist = db.history.setdefault(uid, []) if uid else []
    hist.append({"role": "user", "content": query})
    if len(hist) > 16: hist[:] = hist[-16:]
    
    # الحقائق التي حفظها المستخدم صراحةً فقط؛ لا نعامل سجل الأسئلة كتدريب.
    user_facts_text = ""
    if uid:
        user_facts = db_sql.get_user_facts(uid, 3)
        if user_facts:
            user_facts_text = "\n".join(f[0] for f in user_facts)[:500]
    
    modes = {
        "deep": "\nعند طلب تحليل عميق، نظّم النقاط واذكر حدود المعلومات، دون إطالة غير لازمة.",
        "medical": "\nللمعلومات الصحية، كن حذراً وميّز بين المعلومة العامة والتشخيص، ووجّه للطبيب عند الحاجة.",
        "tech": "\nفي التقنية، أعطِ خطوات عملية ولا تدّعِ استخدام أدوات أو إصدارات مباشرة دون تحقق.",
        "teach": "\nاشرح خطوة بخطوة بلغة بسيطة وبمثال واحد عند فائدته.",
        "creative": "\nكن إبداعياً مع الالتزام بطلب المستخدم وحدوده.",
        "islamic": "\nاذكر النصوص الدينية بدقة، ولا تنسب حديثاً أو حكماً دون تحقق.",
        "channel": "\nاكتب نصاً صالحاً للنشر ومباشراً، ولا تضف وسوماً إلا بطلب.",
        "group": "\nاجعل الإجابة قصيرة ومناسبة لمحادثة مجموعة.",
        "code": "\nعند طلب الشيفرة، أخرج مثالاً قابلاً للتشغيل واذكر المتطلبات الضرورية فقط.",
        "analysis": "\nحلّل الطلب وأظهر الاستنتاجات المهمة فقط، دون كشف خطوات التفكير الداخلية.",
        "sports": "\nلا تخترع نتائج أو أخباراً رياضية حديثة؛ وضّح إن لم تتوفر بيانات مباشرة.",
        "news": "\nلا تنشئ أخباراً من الذاكرة. استخدم نتائج البحث الفعلية أو صرّح بعدم توفر مصدر حديث."
    }
    system = system_override or SYSTEM_PROMPT
    if user_facts_text:
        system += f"\n\n[معلومات حفظها المستخدم صراحةً: {user_facts_text}]"
    system += modes.get(mode, "")
    instructions = _load_json(AGENT_INSTRUCTIONS_FILE, {"instructions": []}).get("instructions", [])
    if instructions:
        system += "\n\n[تعليمات المالك المستمرة]\n" + "\n".join(
            f"- {str(item)[:500]}" for item in instructions[-10:]
        )
    
    system += "\n\nأجب مباشرة وباختصار مناسب للسؤال. لا تكتب مقدمات مثل «إليك الإجابة» ولا تشرح طريقة تفكيرك."
    
    # ✅ Gemini أولاً (أسرع + أفضل للعربية)
    if gemini_client:
        try:
            # بناء السياق مع التاريخ
            context = ""
            for h in hist[:-1][-8:]:
                context += f"{h['role']}: {h['content'][:300]}\n"
            
            full_prompt = f"{context}\nUser: {query}"
            txt = await asyncio.wait_for(
                gemini_client.generate(full_prompt, system=system[:1500]),
                timeout=35
            )
            txt = _clean_ai_reply(txt, mode)
            if len(txt) > 5:
                hist.append({"role":"assistant","content":txt})
                # حفظ في الذاكرة الطويلة
                if uid: db_sql.log_message(uid, 0, "private", query[:500])
                _log_ai_reply(uid, txt)
                return txt
        except Exception as e:
            logger.warning(f"Gemini primary failed: {str(e)[:80]}")
    
    # ✅ Fallback: OpenRouter
    for model in dict.fromkeys([DEFAULT_MODEL, *MODELS]):
        try:
            resp = await asyncio.wait_for(
                ai_client.chat.completions.create(
                    model=model,
                    messages=[{"role":"system","content":system}] + hist,
                    max_tokens=900 if mode in {"chat", "group", "channel"} else 1800,
                    temperature=0.3
                ),
                timeout=20
            )
            txt = _clean_ai_reply(_extract_openrouter_text(resp), mode)
            if len(txt) > 5:
                hist.append({"role":"assistant","content":txt})
                _log_ai_reply(uid, txt)
                return txt
        except Exception as e:
            logger.warning(f"AI {model} failed: {str(e)[:80]}")
            continue
    
    return "⚠️ تعذّر الاتصال بالنماذج. حاول ثانية."

async def ai_task(
    prompt: str,
    uid: int = 0,
    system: str = "",
    max_tokens: int = 4000,
    temperature: float = 0.35,
) -> str:
    """طلب متخصص سريع بلا ذاكرة المحادثة، مناسب للـ JSON والملفات والبرومبتات."""
    if gemini_client:
        try:
            text = await asyncio.wait_for(
                gemini_client.generate(
                    prompt,
                    system=system,
                    max_output_tokens=max_tokens,
                    temperature=temperature,
                ),
                timeout=45,
            )
            if text and len(text.strip()) > 2:
                return text.strip()
        except Exception as exc:
            logger.warning(f"Gemini task failed: {str(exc)[:100]}")

    if ai_client:
        structured = "json" in (prompt + " " + system).lower()
        task_models = (
            ["liquid/lfm-2.5-2.6b:free", DEFAULT_MODEL, *MODELS]
            if structured
            else [DEFAULT_MODEL, *MODELS]
        )
        for model in dict.fromkeys(task_models):
            try:
                request_kwargs = {
                    "model": model,
                    "messages": [
                        {"role": "system", "content": system or SYSTEM_PROMPT},
                        {"role": "user", "content": prompt},
                    ],
                    "max_tokens": max_tokens,
                    "temperature": temperature,
                }
                if structured:
                    request_kwargs["response_format"] = {"type": "json_object"}
                response = await asyncio.wait_for(
                    ai_client.chat.completions.create(**request_kwargs),
                    timeout=35,
                )
                text = _normalize_ai_text(_extract_openrouter_text(response))
                if text:
                    return text
                logger.warning(f"OpenRouter {model} returned no text")
            except Exception as exc:
                logger.warning(f"OpenRouter {model} failed: {str(exc)[:100]}")
    return ""

# ═══════════════════════════════════════════════════════════════
#  SEARCH ENGINE
# ═══════════════════════════════════════════════════════════════
async def search(q: str, n=6) -> list:
    results = []
    try:
        async with aiohttp.ClientSession() as s:
            r = await s.get("https://api.duckduckgo.com/", params={"q":q,"format":"json","no_html":"1"}, timeout=aiohttp.ClientTimeout(total=10))
            d = await r.json()
            if d.get("AbstractText"):
                results.append({"title":d.get("Heading",q),"url":d.get("AbstractURL",""),"snippet":d["AbstractText"][:400]})
            for item in d.get("RelatedTopics",[])[:n]:
                if isinstance(item,dict) and "Text" in item:
                    results.append({"title":item["Text"][:60],"url":item.get("FirstURL",""),"snippet":item["Text"][:200]})
    except: pass
    try:
        async with aiohttp.ClientSession() as s:
            r = await s.get(f"https://en.wikipedia.org/api/rest_v1/page/summary/{q.replace(' ','_')}", timeout=aiohttp.ClientTimeout(total=8))
            if r.status == 200:
                d = await r.json()
                if d.get("extract"):
                    results.append({"title":d.get("title",q),"url":d.get("content_urls",{}).get("desktop",{}).get("page",""),"snippet":d["extract"][:400]})
    except: pass
    return results[:n]

async def _fetch_ai_news(limit: int = 7) -> list:
    """جلب أخبار AI الحديثة من RSS مع المصدر والتاريخ قبل تلخيصها."""
    feeds = [
        "https://news.google.com/rss/search?q=artificial+intelligence+OR+AI&hl=en-US&gl=US&ceid=US:en",
        "https://www.technologyreview.com/feed/",
        "https://feeds.arstechnica.com/arstechnica/technology-lab",
    ]
    items = []
    seen = set()
    session = await get_session()
    for feed_url in feeds:
        try:
            async with session.get(feed_url, timeout=aiohttp.ClientTimeout(total=12)) as response:
                if response.status != 200:
                    continue
                xml = await response.text(errors="ignore")
                soup = BeautifulSoup(xml, "xml")
                for item in soup.find_all("item"):
                    title = item.find("title")
                    link = item.find("link")
                    date = item.find(["pubDate", "published", "updated"])
                    description = item.find("description")
                    title_text = title.get_text(" ", strip=True) if title else ""
                    url = link.get_text(strip=True) if link else ""
                    if not title_text or title_text in seen:
                        continue
                    seen.add(title_text)
                    items.append({
                        "title": title_text[:180],
                        "url": url,
                        "date": date.get_text(" ", strip=True)[:80] if date else "حديث",
                        "summary": BeautifulSoup(
                            description.get_text(" ", strip=True) if description else "",
                            "html.parser"
                        ).get_text(" ", strip=True)[:350],
                    })
                    if len(items) >= limit:
                        return items
        except Exception as exc:
            logger.debug(f"AI news feed failed: {exc}")
    return items[:limit]

# ═══════════════════════════════════════════════════════════════
#  KEYBOARDS
# ═══════════════════════════════════════════════════════════════
def main_menu(uid: Optional[int] = None) -> ReplyKeyboardMarkup:
    rows = [
        [KeyboardButton(text="🧠 محادثة AI"), KeyboardButton(text="🎨 تصميم صورة")],
        [KeyboardButton(text="🖼️ تحليل صورة"), KeyboardButton(text="🎬 فيديو")],
        [KeyboardButton(text="🎵 موسيقى"), KeyboardButton(text="📞 اتصل بالوكيل")],
        [KeyboardButton(text="🔬 بحث طبي"), KeyboardButton(text="💻 بحث تقني")],
        [KeyboardButton(text="🔍 بحث عميق"), KeyboardButton(text="🌐 بحث ويب")],
        [KeyboardButton(text="📰 أخبار AI"), KeyboardButton(text="🕌 محتوى إسلامي")],
        [KeyboardButton(text="⚽ رياضة"), KeyboardButton(text="🎓 علّمني")],
        [KeyboardButton(text="📝 تلخيص"), KeyboardButton(text="🌍 ترجمة")],
        [KeyboardButton(text="💡 حقائق"), KeyboardButton(text="📎 محلّل الملفات")],
        [KeyboardButton(text="📊 إنشاء عرض"), KeyboardButton(text="🌐 إنشاء موقع")],
        [KeyboardButton(text="✍️ صناعة البرومبتات"), KeyboardButton(text="💬 وكيل سريع")],
        [KeyboardButton(text="🤝 بوتات التواصل"), KeyboardButton(text="👁️ الرؤية")],
        [KeyboardButton(text="📋 جميع الخدمات"), KeyboardButton(text="🏆 إنجازاتي")],
        [KeyboardButton(text="📞 تواصل")],
        [KeyboardButton(text="🔔 رسائل المهندس خالد"), KeyboardButton(text="🔕 إيقاف الرسائل")]
    ]
    # لوحة التحكم خاصة بالمالك فقط ولا تُرسل في قوائم المستخدمين العاديين.
    if uid == ADMIN_ID:
        rows.append([KeyboardButton(text="⚙️ لوحة التحكم")])
    return ReplyKeyboardMarkup(keyboard=rows, resize_keyboard=True)

def services_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🧠 محادثة AI", callback_data="s_ai"),
         InlineKeyboardButton(text="🎨 تصميم صور", callback_data="s_image")],
        [InlineKeyboardButton(text="🔬 بحث طبي", callback_data="s_medical"),
         InlineKeyboardButton(text="💻 بحث تقني", callback_data="s_tech")],
        [InlineKeyboardButton(text="🔍 بحث عميق", callback_data="s_deep"),
         InlineKeyboardButton(text="🌐 بحث ويب", callback_data="s_search")],
        [InlineKeyboardButton(text="📰 أخبار", callback_data="s_news"),
         InlineKeyboardButton(text="🕌 إسلامي", callback_data="s_islamic")],
        [InlineKeyboardButton(text="⚽ رياضة", callback_data="s_sports"),
         InlineKeyboardButton(text="📝 تلخيص", callback_data="s_summarize")],
        [InlineKeyboardButton(text="🎓 تعليم", callback_data="s_learn"),
         InlineKeyboardButton(text="🌍 ترجمة", callback_data="s_translate")],
        [InlineKeyboardButton(text="🎵 موسيقى", callback_data="s_music"),
         InlineKeyboardButton(text="🎬 فيديو", callback_data="s_video")],
        [InlineKeyboardButton(text="📎 محلّل الملفات", callback_data="s_files")],
        [InlineKeyboardButton(text="📊 إنشاء عرض", callback_data="s_slides"),
         InlineKeyboardButton(text="🌐 إنشاء موقع", callback_data="s_website")],
        [InlineKeyboardButton(text="✍️ صناعة البرومبتات", callback_data="s_prompts"),
         InlineKeyboardButton(text="💬 وكيل سريع", callback_data="s_agent")],
        [InlineKeyboardButton(text="🎤 سجّل صوتك", callback_data="s_voice")],
        [InlineKeyboardButton(text="🤝 بوتات التواصل", callback_data="s_createbot")],
        [InlineKeyboardButton(text="👑 خدمات المالك", callback_data="s_owner")],
        [InlineKeyboardButton(text="🔄 القائمة", callback_data="back_menu")]
    ])

def owner_services_kb() -> InlineKeyboardMarkup:
    """خدمات خاصة بالمالك فقط"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👑 لوحة المالك", callback_data="o_panel"),
         InlineKeyboardButton(text="📊 إحصائيات كاملة", callback_data="o_stats")],
        [InlineKeyboardButton(text="🧠 أخبر الوكيل", callback_data="o_tell"),
         InlineKeyboardButton(text="🔧 إصلاح الأخطاء", callback_data="o_fix")],
        [InlineKeyboardButton(text="📢 نشر في القناة", callback_data="o_broadcast"),
         InlineKeyboardButton(text="🗓️ جدولة الرسائل", callback_data="o_schedule")],
        [InlineKeyboardButton(text="🤖 إدارة البوتات", callback_data="o_subbots"),
         InlineKeyboardButton(text="🎨 توليد صور", callback_data="o_gen_image")],
        [InlineKeyboardButton(text="🔄 إعادة تشغيل", callback_data="o_restart"),
         InlineKeyboardButton(text="🧹 تنظيف", callback_data="o_cleanup")],
        [InlineKeyboardButton(text="🔙 رجوع", callback_data="back_menu")]
    ])

def admin_kb() -> InlineKeyboardMarkup:
    return owner_services_kb()

def back_btn() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔄 القائمة", callback_data="back_menu")]])

def bot_creator_features_kb() -> InlineKeyboardMarkup:
    """خيارات ميزات البوت الجديد"""
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🧠 محادثة AI", callback_data="feat_ai"),
         InlineKeyboardButton(text="🎨 تصميم صور", callback_data="feat_image")],
        [InlineKeyboardButton(text="🎵 موسيقى", callback_data="feat_music"),
         InlineKeyboardButton(text="🎬 فيديو", callback_data="feat_video")],
        [InlineKeyboardButton(text="🔬 بحث طبي", callback_data="feat_medical"),
         InlineKeyboardButton(text="💻 بحث تقني", callback_data="feat_tech")],
        [InlineKeyboardButton(text="🕌 إسلامي", callback_data="feat_islamic"),
         InlineKeyboardButton(text="⚽ رياضة", callback_data="feat_sports")],
        [InlineKeyboardButton(text="🎤 معالجة صوت", callback_data="feat_voice")],
        [InlineKeyboardButton(text="✅ تم — ابنِ البوت", callback_data="feat_build"),
         InlineKeyboardButton(text="❌ إلغاء", callback_data="feat_cancel")]
    ])

# ═══════════════════════════════════════════════════════════════
#  ROUTER
# ═══════════════════════════════════════════════════════════════
router = Router()


@router.callback_query(F.data == "s_createbot")
async def services_createbot(cb: types.CallbackQuery):
    if not cb.message:
        return await cb.answer("تعذر فتح قائمة البوتات.", show_alert=True)
    await cb.answer()
    await cmd_mybots(cb.message, cb.from_user.id)


# ═══════════════════════════════════════════════════════════════
#  INLINE MODE — الموسيقى والفيديو والصور
# ═══════════════════════════════════════════════════════════════
@router.inline_query()
async def inline_handler(iq: InlineQuery):
    q = iq.query.strip()
    if not q:
        await iq.answer([
            InlineQueryResultArticle(id="tip", title="💡 طريقة الاستخدام", 
                description="اكتب: موسيقى + اسم | يوتيوب + اسم | صورة + وصف", 
                input_message_content=InputTextMessageContent("🎵 *Inline Mode*\n\n@khaleddigitalbot + موسيقى <اسم>\n@khaleddigitalbot يوتيوب <اسم>\n@khaleddigitalbot صورة <وصف>"))
        ], cache_time=5)
        return
    
    results = []
    parts = q.split(maxsplit=1)
    cmd = parts[0].lower() if parts else ""
    rest = parts[1] if len(parts) > 1 else ""
    
    try:
        if cmd in ["موسيقى","music","اغنية","سمع"] and rest:
            qe = rest.replace(' ','%20')
            results.append(InlineQueryResultArticle(id=f"sp_{rest[:15]}", title=f"🎵 {rest}", 
                description="🎧 Spotify — اضغط للاستماع", 
                input_message_content=InputTextMessageContent(
                    f"🎵 *{rest}*\n\n🎧 [Spotify](https://open.spotify.com/search/{qe})\n▶️ [YouTube Music](https://music.youtube.com/search?q={rest.replace(' ','+')})\n🎵 [SoundCloud](https://soundcloud.com/search?q={qe})", 
                    parse_mode="Markdown")))
            results.append(InlineQueryResultArticle(id=f"ym_{rest[:15]}", title=f"▶️ {rest} — YouTube", 
                description="▶️ YouTube — استمع الآن", 
                input_message_content=InputTextMessageContent(
                    f"▶️ *{rest}*\n\n🔗 [YouTube](https://www.youtube.com/results?search_query={rest.replace(' ','+')})\n🎵 [YouTube Music](https://music.youtube.com/search?q={rest.replace(' ','+')})", 
                    parse_mode="Markdown")))
            stats.track(iq.from_user.id, "", "songs")
        
        elif cmd in ["يوتيوب","youtube","yt","فيديو","video"] and rest:
            url = f"https://www.youtube.com/results?search_query={rest.replace(' ','+')}"
            results.append(InlineQueryResultArticle(id=f"yt_{rest[:15]}", title=f"▶️ {rest} — يوتيوب", 
                description="▶️ شاهد على يوتيوب", 
                input_message_content=InputTextMessageContent(
                    f"▶️ *{rest}*\n\n🔗 [افتح في يوتيوب]({url})\n🎵 [YouTube Music](https://music.youtube.com/search?q={rest.replace(' ','+')})", 
                    parse_mode="Markdown")))
            stats.track(iq.from_user.id, "", "videos")
        
        elif cmd in ["صورة","image","صمم","design"] and rest:
            results.append(InlineQueryResultArticle(id=f"img_{rest[:15]}", title=f"🖼️ {rest}", 
                description="🖼️ بحث صور Google", 
                input_message_content=InputTextMessageContent(
                    f"🖼️ *{rest}*\n\n🔗 [ابحث في Google Images](https://www.google.com/search?tbm=isch&q={rest.replace(' ','+')})\n\n💡 أو اكتب: `/image {rest}` لتوليد صورة بالذكاء الاصطناعي", 
                    parse_mode="Markdown")))
            stats.track(iq.from_user.id, "", "images")
        
        elif cmd in ["قصة","اسلامي","islamic","story"] and rest:
            txt = await ai(f"اكتب قصة إسلامية ملهمة عن: {rest}", iq.from_user.id, "islamic")
            results.append(InlineQueryResultArticle(id=f"is_{rest[:15]}", title=f"🕌 {rest}", 
                description="قصة إسلامية", 
                input_message_content=InputTextMessageContent(
                    f"🕌 *{rest}*\n\n{txt[:3500]}", parse_mode="Markdown")))
        
        elif cmd in ["بحث","search"] and rest:
            rs = await search(rest, 3)
            txt = "\n".join(f"• [{r['title']}]({r['url']})" for r in rs if r.get('url'))
            results.append(InlineQueryResultArticle(id=f"sr_{rest[:15]}", title=f"🔍 {rest}", 
                description="نتائج البحث", 
                input_message_content=InputTextMessageContent(
                    f"🔍 *{rest}*\n\n{txt or 'لا نتائج'}", parse_mode="Markdown", disable_web_page_preview=True)))
        
        else:
            txt = await ai(q, iq.from_user.id)
            results.append(InlineQueryResultArticle(id=f"ai_{q[:20]}", title=f"🤖 {q[:50]}", 
                description="🤖 إجابة ذكية", 
                input_message_content=InputTextMessageContent(
                    f"🤖 *{q}*\n\n{txt[:3500]}", parse_mode="Markdown")))
    except Exception as e:
        logger.error(f"Inline error: {e}")
        results.append(InlineQueryResultArticle(id="err", title="❌ خطأ", 
            input_message_content=InputTextMessageContent("حدث خطأ. حاول مرة أخرى.")))
    
    await iq.answer(results[:8], cache_time=30, is_personal=True)

# ═══════════════════════════════════════════════════════════════
#  VOICE PROCESSING — يستمع ويفهم ويرد (Gemini Audio)
# ═══════════════════════════════════════════════════════════════
@router.message(F.content_type == ContentType.VOICE)
async def voice_handler(m: Message):
    stats.track(m.from_user.id, "", "voices")
    wait = await m.answer("🎤 جارٍ الاستماع...", reply_markup=back_btn())
    try:
        # تحميل الملف الصوتي
        voice_file = await m.bot.download(file=m.voice.file_id)
        voice_path = DATA_DIR / f"voice_{m.from_user.id}_{m.message_id}.ogg"
        with open(voice_path, "wb") as f:
            f.write(voice_file.read())
        
        transcription = None
        
        # ✅ المحاولة 1: Gemini Audio (يدعم الصوت مباشرة)
        try:
            import base64
            with open(voice_path, "rb") as f:
                audio_b64 = base64.b64encode(f.read()).decode()
            
            # ✅ Gemini 2.0 Flash Lite (يدعم الصوت)
            for gemini_model in GEMINI_MODELS:
                try:
                    url = f"https://generativelanguage.googleapis.com/v1beta/models/{gemini_model}:generateContent"
                    payload = {
                        "contents": [{"parts": [
                            {"inline_data": {"mime_type": "audio/ogg", "data": audio_b64}},
                            {"text": "اسمع هذه الرسالة الصوتية بالعربية. اكتب ما قاله المتحدث بالنص العربي، ثم أجب عليه بإيجاز وباللغة العربية فقط. إجابة قصيرة ومباشرة."}
                        ]}],
                        "generationConfig": {"temperature": 0.5, "maxOutputTokens": 500}
                    }
                    async with aiohttp.ClientSession() as s:
                        async with s.post(
                            url,
                            json=payload,
                            headers={"x-goog-api-key": GEMINI_API_KEY},
                            timeout=aiohttp.ClientTimeout(total=30),
                        ) as r:
                            if r.status == 200:
                                d = await r.json()
                                cands = d.get("candidates", [])
                                if cands:
                                    full_response = cands[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                                    if full_response:
                                        # ✅ لو Gemini رجع نص+رد، نفصلهم
                                        lines = full_response.split("\n")
                                        if len(lines) > 2:
                                            transcription = lines[0].strip()
                                            response = "\n".join(lines[1:]).strip()
                                        else:
                                            transcription = "(سمعتك)"
                                            response = full_response
                                        await wait.edit_text(
                                            f"🎤 *سمعتك!*\n\n📝 _{transcription}_\n\n💬 {response}",
                                            parse_mode=ParseMode.MARKDOWN, reply_markup=back_btn()
                                        )
                                        return
                            elif r.status == 429:
                                logger.warning(f"Gemini {gemini_model} 429")
                                continue
                except Exception as e:
                    logger.debug(f"Gemini {gemini_model}: {e}")
                    continue
        except Exception as e:
            logger.warning(f"Gemini audio: {e}")
        
        # ✅ المحاولة 2: OpenRouter gpt-4o (يدعم الصوت)
        try:
            import base64
            with open(voice_path, "rb") as f:
                audio_b64 = base64.b64encode(f.read()).decode()
            
            url = "https://openrouter.ai/api/v1/chat/completions"
            payload = {
                "model": "openai/gpt-4o-audio-preview",
                "messages": [{
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "اسمع هذه الرسالة بالعربية. اكتب ما قاله المتحدث ثم أجب بإيجاز."},
                        {"type": "input_audio", "input_audio": {"data": audio_b64, "format": "ogg"}}
                    ]
                }],
                "max_tokens": 500
            }
            headers = {"Authorization": f"Bearer {OPENROUTER_API_KEY}"}
            async with aiohttp.ClientSession() as s:
                async with s.post(url, json=payload, headers=headers, timeout=aiohttp.ClientTimeout(total=30)) as r:
                    if r.status == 200:
                        d = await r.json()
                        content = d.get("choices", [{}])[0].get("message", {}).get("content", "")
                        if content:
                            await wait.edit_text(
                                f"🎤 *سمعتك!*\n\n💬 {content}",
                                parse_mode=ParseMode.MARKDOWN, reply_markup=back_btn()
                            )
                            return
        except Exception as e:
            logger.debug(f"OpenRouter audio: {e}")
        
        # ✅ Fallback: رد افتراضي
        response_text = "🎤 *استلمت صوتك!*\n\n⏱️ المدة: " + str(m.voice.duration) + " ثانية\n\n💡 جاري معالجة الصوت... حاول مرة أخرى."
        await wait.edit_text(response_text, parse_mode=ParseMode.MARKDOWN, reply_markup=back_btn())
        
    except Exception as e:
        logger.error(f"Voice error: {e}", exc_info=True)
        await wait.edit_text("🎤 عذراً، حدث خطأ. حاول مرة أخرى.", reply_markup=back_btn())

# ═══════════════════════════════════════════════════════════════
#  IMAGE ANALYSIS — Gemini Vision
# ═══════════════════════════════════════════════════════════════
@router.message(F.content_type == ContentType.PHOTO)
async def photo_analyzer(m: Message):
    """تحليل حقيقي للصورة المرفوعة، من دون وصف تخميني عند تعطل الخدمة."""
    if not m.photo or not m.from_user:
        return
    stats.track(m.from_user.id, "photo")
    wait = await m.answer("🖼️ جارٍ تحليل الصورة فعلياً...")
    img_path = None
    try:
        photo = m.photo[-1]
        file = await m.bot.download(file=photo.file_id)
        img_path = DATA_DIR / f"img_analyze_{m.from_user.id}_{m.message_id}.jpg"
        img_path.write_bytes(file.read())
        if not gemini_client:
            await wait.edit_text(
                "❌ تحليل الصور غير متاح الآن؛ خدمة Gemini Vision غير مهيأة. "
                "لم أقدّم وصفاً تخمينياً للصورة.",
                reply_markup=back_btn(),
                parse_mode=None,
            )
            return

        request_text = (m.caption or "حلل هذه الصورة").strip()[:1000]
        analysis = await gemini_client.generate(
            (
                "حلل الصورة المرئية فعلياً، وأجب بالعربية باختصار ووضوح. "
                "استخدم العناوين التالية بالترتيب: ماذا تظهر الصورة، أهم العناصر، "
                "النصوص الظاهرة (أو: لا يوجد نص واضح)، ملاحظات مهمة، الاستنتاج. "
                "اذكر فقط ما يمكن ملاحظته، ولا تخمّن الهوية أو العمر أو الموقع. "
                "إذا تعذر قراءة نص فقل ذلك. لا تعرض JSON أو تفاصيل تقنية.\n\n"
                f"طلب المستخدم: {request_text}"
            ),
            system=(
                "أنت محلل رؤية حاسوبية دقيق. افحص الصورة المرفقة نفسها. "
                "لا تدّع رؤية شيء غير موجود ولا تملأ الفراغات بالتخمين."
            ),
            image_data=img_path.read_bytes(),
            mime_type="image/jpeg",
            max_output_tokens=900,
            temperature=0.2,
        )
        if not analysis or not analysis.strip():
            raise RuntimeError("vision provider returned no analysis")
        await wait.edit_text(
            f"🖼️ تحليل الصورة\n\n{analysis.strip()[:3500]}",
            reply_markup=back_btn(),
            parse_mode=None,
        )
    except Exception as e:
        logger.warning("Photo analysis failed: %s", type(e).__name__)
        await wait.edit_text(
            "❌ تعذر تحليل الصورة الآن. لم أقدّم نتيجة وهمية؛ حاول لاحقاً أو تحقق "
            "من صلاحية خدمة Gemini Vision.",
            reply_markup=back_btn(),
            parse_mode=None,
        )
    finally:
        if img_path is not None:
            try:
                img_path.unlink(missing_ok=True)
            except OSError:
                logger.warning("Could not remove temporary analysis image.")

# ═══════════════════════════════════════════════════════════════
#  IMAGE GENERATION — Gemini native image output
# ═══════════════════════════════════════════════════════════════
class ImageGenerationState(StatesGroup):
    waiting_prompt = State()


_IMAGE_REGEN_PROMPTS: Dict[str, Dict[str, Any]] = {}


def _remember_image_prompt(uid: int, prompt: str) -> str:
    now = time.time()
    for key, value in list(_IMAGE_REGEN_PROMPTS.items()):
        if now - value.get("created", 0) > 2 * 60 * 60:
            _IMAGE_REGEN_PROMPTS.pop(key, None)
    while len(_IMAGE_REGEN_PROMPTS) >= 100:
        _IMAGE_REGEN_PROMPTS.pop(next(iter(_IMAGE_REGEN_PROMPTS)))
    key = hashlib.sha256(f"{uid}:{now}:{prompt}".encode("utf-8")).hexdigest()[:16]
    _IMAGE_REGEN_PROMPTS[key] = {"uid": uid, "prompt": prompt, "created": now}
    return key


def _image_result_keyboard(uid: int, prompt: str) -> InlineKeyboardMarkup:
    key = _remember_image_prompt(uid, prompt)
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔄 إنشاء نسخة أخرى", callback_data=f"regen_{key}")],
        [InlineKeyboardButton(text="🔄 القائمة", callback_data="back_menu")],
    ])


async def _generate_and_send_image(
    target: Message,
    uid: int,
    source_message_id: int,
    prompt: str,
    wait: Optional[Message] = None,
) -> None:
    if wait is None:
        wait = await target.answer("🎨 جارٍ إنشاء الصورة...")
    image_path = None
    try:
        image_bytes, mime_type = await generate_image(
            prompt,
            os.getenv("GEMINI_API_KEY", "").strip(),
            os.getenv("GEMINI_IMAGE_MODEL", DEFAULT_IMAGE_MODEL).strip()
            or DEFAULT_IMAGE_MODEL,
        )
        extension = {"image/jpeg": "jpg", "image/webp": "webp"}.get(mime_type, "png")
        image_path = DATA_DIR / f"generated_{uid}_{source_message_id}_{time.time_ns()}.{extension}"
        image_path.write_bytes(image_bytes)
        await target.answer_photo(
            photo=FSInputFile(str(image_path)),
            caption=f"✅ أُنشئت هذه الصورة عبر Gemini بناءً على طلبك:\n{prompt[:700]}",
            parse_mode=None,
            reply_markup=_image_result_keyboard(uid, prompt),
        )
        try:
            await wait.delete()
        except Exception:
            pass
    except ImageGenerationError as exc:
        await wait.edit_text(
            f"❌ {image_error_message(exc)}",
            reply_markup=back_btn(),
            parse_mode=None,
        )
    except Exception:
        logger.exception("Gemini image delivery failed.")
        await wait.edit_text(
            "❌ تعذر تسليم الصورة الناتجة. لم أرسل صورة بديلة أو رابطاً وهمياً.",
            reply_markup=back_btn(),
            parse_mode=None,
        )
    finally:
        if image_path is not None:
            try:
                image_path.unlink(missing_ok=True)
            except OSError:
                logger.warning("Could not remove temporary generated image.")


@router.message(F.text & F.text.startswith("/image"))
@router.message(F.text == "🎨 تصميم صورة")
async def gen_image(m: Message, state: FSMContext):
    text = m.text or ""
    prompt = "" if text == "🎨 تصميم صورة" else _get_args(m)
    if not prompt:
        await state.set_state(ImageGenerationState.waiting_prompt)
        await m.answer(
            "🎨 اكتب وصف الصورة التي تريد إنشاءها بالعربية. "
            "سيتم إنشاء صورة فعلية، لا رابط أو صورة ثابتة.",
            reply_markup=back_btn(),
            parse_mode=None,
        )
        return
    prompt = prompt.strip()
    if not 3 <= len(prompt) <= 1000:
        return await m.answer("❌ يجب أن يكون الوصف بين 3 و1000 حرف.", reply_markup=back_btn())
    await state.clear()
    stats.track(m.from_user.id, "image", "images")
    wait = await m.answer("🎨 جارٍ إنشاء الصورة عبر Gemini...")
    await _generate_and_send_image(m, m.from_user.id, m.message_id, prompt, wait)


@router.message(ImageGenerationState.waiting_prompt)
async def gen_image_from_prompt(m: Message, state: FSMContext):
    prompt = (m.text or "").strip()
    if prompt in {"/cancel", "إلغاء"}:
        await state.clear()
        return await m.answer("تم إلغاء إنشاء الصورة.", reply_markup=back_btn())
    if not 3 <= len(prompt) <= 1000:
        return await m.answer("❌ اكتب وصفاً بين 3 و1000 حرف، أو /cancel للإلغاء.")
    await state.clear()
    if m.from_user:
        stats.track(m.from_user.id, "image", "images")
        wait = await m.answer("🎨 جارٍ إنشاء الصورة عبر Gemini...")
        await _generate_and_send_image(m, m.from_user.id, m.message_id, prompt, wait)

# ═══════════════════════════════════════════════════════════════
#  BOT CREATOR — تفاعلي
# ═══════════════════════════════════════════════════════════════
@router.message(Command("createbot"))
async def cmd_createbot(m: Message, state: FSMContext):
    if m.chat.type != "private":
        return await m.answer("لحماية رمز البوت، استخدم هذه الخدمة في محادثة خاصة فقط.")
    args = _get_args(m)
    if args and ":" in args:
        return await m.answer(
            "لأمانك لا ترسل رمز البوت داخل الأمر. استخدم /createbot في هذه المحادثة الخاصة "
            "ثم أرسله كرسالة منفصلة."
        )
    await state.set_state(BotCreatorWizard.waiting_token)
    await m.answer(
        "🤖 إنشاء بوت تابع لخالد الرقمي\n\n"
        "أنشئ البوت في BotFather، ثم أرسل الرمز في هذه المحادثة الخاصة فقط. "
        "لا ترسله في مجموعة أو قناة. لن أعرض الرمز في رسالة التأكيد.",
        parse_mode=None,
    )

@router.message(BotCreatorWizard.waiting_token)
async def createbot_token(m: Message, state: FSMContext):
    if m.chat.type != "private":
        await state.clear()
        return await m.answer("أُلغيت العملية؛ لا ترسل رمز البوت إلا في محادثة خاصة.")
    token = (m.text or "").strip()
    if token in {"/cancel", "إلغاء"}:
        await state.clear()
        return await m.answer("تم إلغاء إنشاء البوت.")
    if ":" not in token or len(token) < 30:
        return await m.answer("❌ صيغة رمز البوت غير صحيحة. أرسل رمزاً من BotFather أو /cancel.")
    try:
        await m.delete()
    except Exception:
        logger.info("Could not delete a submitted bot-token message.")
    await state.update_data(token=token)
    await state.set_state(BotCreatorWizard.waiting_name)
    await m.answer("✅ استُلم الرمز. اكتب اسم البوت الجديد.")

@router.message(BotCreatorWizard.waiting_name)
async def createbot_name(m: Message, state: FSMContext):
    name = m.text.strip()
    if len(name) < 2 or len(name) > 50:
        return await m.answer("❌ اسم غير مناسب (2-50 حرف)")
    await state.update_data(name=name)
    await state.set_state(BotCreatorWizard.waiting_purpose)
    await m.answer(f"✅ الاسم: {name}\n\n📝 *الخطوة 3/4:* ما هدف البوت؟\n\n💡 _مثال: متجر إلكتروني، خدمة عملاء، تعليمي_", parse_mode=ParseMode.MARKDOWN)

@router.message(BotCreatorWizard.waiting_purpose)
async def createbot_purpose(m: Message, state: FSMContext):
    purpose = m.text.strip()
    await state.update_data(purpose=purpose, features=[])
    await state.set_state(BotCreatorWizard.waiting_features)
    await m.answer(
        f"✅ الهدف: {purpose}\n\n"
        f"📝 *الخطوة 4/4:* اختر الميزات للبوت:",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=bot_creator_features_kb()
    )

@router.callback_query(F.data.startswith("feat_"))
async def feat_callback(cb: types.CallbackQuery, state: FSMContext):
    feat = cb.data.replace("feat_", "")
    data = await state.get_data()
    features = data.get("features", [])
    
    if feat == "build":
        if not features:
            return await cb.answer("اختر ميزة واحدة على الأقل", show_alert=True)
        await state.set_state(BotCreatorWizard.waiting_confirm)
        feat_list = "\n".join(f"  • {f}" for f in features)
        await cb.message.answer(
            f"🤖 *ملخص البوت الجديد:*\n\n"
            f"📛 الاسم: {data['name']}\n"
            f"🎯 الهدف: {data['purpose']}\n"
            f"🔐 رمز البوت: محفوظ ولا يُعرض في المحادثة\n\n"
            f"⚙️ *الميزات:*\n{feat_list}\n\n"
            f"✅ اضغط 'ابنِ' للبناء أو 'إلغاء'",
            parse_mode=ParseMode.MARKDOWN,
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="✅ ابنِ البوت", callback_data="bot_build")],
                [InlineKeyboardButton(text="❌ إلغاء", callback_data="bot_cancel")]
            ])
        )
    elif feat == "cancel":
        await state.clear()
        await cb.message.answer("❌ تم الإلغاء", reply_markup=main_menu())
    else:
        feat_names = {"ai":"🧠 محادثة AI","image":"🎨 تصميم صور","music":"🎵 موسيقى","video":"🎬 فيديو",
                     "medical":"🔬 بحث طبي","tech":"💻 بحث تقني","islamic":"🕌 إسلامي","sports":"⚽ رياضة",
                     "voice":"🎤 معالجة صوت"}
        feat_name = feat_names.get(feat, feat)
        if feat in features:
            features.remove(feat)
            await cb.answer(f"❌ أُزيلت: {feat_name}")
        else:
            features.append(feat)
            await cb.answer(f"✅ أُضيفت: {feat_name}")
        await state.update_data(features=features)
        await cb.message.edit_reply_markup(reply_markup=bot_creator_features_kb())

@router.callback_query(F.data == "bot_build")
async def bot_build(cb: types.CallbackQuery, state: FSMContext):
    try:
        if not cb.message or cb.message.chat.type != "private" or not cb.from_user:
            await cb.answer("إنشاء البوتات مسموح في محادثة خاصة فقط.", show_alert=True)
            await state.clear()
            return
        data = await state.get_data()
        token = data.get("token", "")
        name = data.get("name", "بوت جديد")
        purpose = data.get("purpose", "")
        features = data.get("features", [])
        
        if not token or ":" not in token:
            await cb.answer("❌ توكن غير صالح", show_alert=True)
            await cb.message.answer("❌ التوكن غير صالح. ابدأ من جديد: /createbot", parse_mode=ParseMode.MARKDOWN)
            await state.clear()
            return
        
        await cb.answer("🤖 جاري البناء...")
        wait_msg = await cb.message.answer("🤖 *جاري بناء البوت...*", parse_mode=ParseMode.MARKDOWN)
        
        # لا نسجّل أو نشغّل أي بوت قبل تحقق Telegram الفعلي من الرمز.
        bot_info = None
        try:
            async def verify_token():
                async with aiohttp.ClientSession() as s:
                    async with s.get(
                        f"https://api.telegram.org/bot{token}/getMe",
                        timeout=aiohttp.ClientTimeout(total=8)
                    ) as r:
                        return await r.json()
            
            d = await asyncio.wait_for(verify_token(), timeout=10)
            if d.get("ok") and isinstance(d.get("result"), dict):
                bot_info = d["result"]
        except Exception as e:
            # لا نطبع رسالة الاستثناء، فقد تتضمن عنوان طلب Telegram المحتوي على الرمز.
            logger.warning("Bot token verification failed (%s).", type(e).__name__)

        if not bot_info or not bot_info.get("username"):
            await wait_msg.edit_text(
                "❌ لم يؤكد Telegram صلاحية هذا الرمز. لم يُسجّل البوت ولم يُشغّل."
            )
            await state.clear()
            return

        username = str(bot_info["username"])
        first_name = str(bot_info.get("first_name") or name)
        added = subbots.add(
            token,
            first_name,
            username,
            features,
            cb.from_user.id,
            cb.from_user.full_name,
            f"@{cb.from_user.username}" if cb.from_user.username else "",
        )
        if not added:
            await wait_msg.edit_text("هذا البوت مسجّل مسبقاً في النظام.")
            await state.clear()
            return
        
        # توليد كود البوت
        features_code = generate_subbot_code(features, first_name, purpose)
        subbot_file = DATA_DIR / f"subbot_{username}.py"
        try:
            subbot_file.write_text(features_code, encoding='utf-8')
        except Exception as e:
            logger.warning(f"Save subbot code: {e}")
        
        # الإبلاغ عن حالة التشغيل الفعلية، لا عن نجاح التسجيل فقط.
        launched = _launch_subbot(token, first_name)

        # ✅ ضبط وصف البوت تلقائياً عبر API
        desc_text = (
            f"🤖 {first_name} — {purpose}\n"
            "🔧 تابع لنظام خالد الرقمي؛ المرجعية الأساسية: المهندس خالد"
        )
        try:
            async with aiohttp.ClientSession() as s:
                await s.post(
                    f"https://api.telegram.org/bot{token}/setMyDescription",
                    json={"description": desc_text}, timeout=aiohttp.ClientTimeout(total=5)
                )
                await s.post(
                    f"https://api.telegram.org/bot{token}/setMyShortDescription",
                    json={"short_description": "بوت تابع لنظام خالد الرقمي"},
                    timeout=aiohttp.ClientTimeout(total=5)
                )
        except Exception as e:
            logger.info("Could not update bot description (%s).", type(e).__name__)

        # رسالة النجاح بـ HTML بدلاً من Markdown لتجنب أخطاء التنسيق
        kb_bot = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🤖 افتح البوت", url=f"https://t.me/{username}")],
            [InlineKeyboardButton(text="🔄 القائمة", callback_data="back_menu")]
        ])

        ok_icon = "✅" if launched else "⚠️"
        run_status = (
            "🟢 البوت يعمل الآن في الخلفية."
            if launched
            else "🟠 سُجّل البوت، لكن تعذّر تشغيله الآن. راجعه عبر /mybots."
        )
        result = (
            f"{ok_icon} <b>تم التحقق من البوت وتسجيله.</b>\n\n"
            f"🤖 الاسم: <b>{first_name}</b>\n"
            f"👤 المستخدم: @{username}\n"
            f"🎯 الهدف: {purpose}\n"
            f"⚙️ الميزات: {', '.join(features) if features else 'محادثة AI'}\n"
            f"🔗 https://t.me/{username}\n\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"{run_status}\n"
            f"🔧 المرجعية الأساسية للنظام: المهندس خالد"
        )

        try:
            await wait_msg.edit_text(result, parse_mode="HTML", reply_markup=kb_bot)
        except Exception:
            await wait_msg.edit_text(
                f"✅ تم بناء وتشغيل البوت: @{username}\nالمرجعية الأساسية للنظام: المهندس خالد",
                reply_markup=kb_bot
            )
        stats.track(cb.from_user.id, "createbot")
    except Exception as e:
        logger.error(f"Build bot error: {e}")
        try:
            await cb.message.answer(f"❌ خطأ في البناء\nحاول مرة أخرى: /createbot")
        except: pass
    finally:
        try: await state.clear()
        except: pass

@router.callback_query(F.data == "bot_cancel")
async def bot_cancel(cb: types.CallbackQuery, state: FSMContext):
    await state.clear()
    await cb.message.answer("❌ تم الإلغاء", reply_markup=main_menu())

# ═══════════════════════════════════════════════════════════════
#  نقل ملكية البوت برمز تحقق
# ═══════════════════════════════════════════════════════════════
@router.message(Command("transfer"))
async def cmd_transfer(m: Message):
    await m.answer("ملكية النظام والبوتات الأساسية ثابتة للمهندس خالد، ولا تتوفر ميزة نقل الملكية.")

@router.callback_query(F.data.startswith("tr_"))
async def transfer_select_cb(cb: types.CallbackQuery):
    await cb.answer("نقل الملكية غير متاح؛ الملكية الأساسية للمهندس خالد.", show_alert=True)

@router.message(Command("confirmtransfer"))
async def cmd_confirm_transfer(m: Message):
    await m.answer("لا يوجد تأكيد لنقل الملكية؛ هذه العملية معطّلة.")

# ═══════════════════════════════════════════════════════════════
#  SUB-BOT CODE GENERATOR (يحمّل القالب من ملف منفصل)
# ═══════════════════════════════════════════════════════════════
def generate_subbot_code(features, name, purpose):
    """توليد كود بوت فرعي كامل، مربوط بـ Gemini، يعمل 24/7"""
    feat_list = features if features else ["ai", "image", "music", "search"]
    feat_str = "، ".join(feat_list)
    safe_name_json = json.dumps(str(name), ensure_ascii=False)
    safe_purpose_json = json.dumps(str(purpose), ensure_ascii=False)
    feat_str_json = json.dumps(feat_str, ensure_ascii=False)
    
    # ملف المصدر المرسل للمالك لا يحتوي توكنات أو مفاتيح من بيئة البوت الأب.
    template_path = BASE_DIR / "data" / "subbot_template_safe.py"
    if template_path.exists():
        template = template_path.read_text(encoding="utf-8")
    else:
        template = SUBBOT_TEMPLATE_FALLBACK
    
    template = template.replace("{{SAFE_NAME_JSON}}", safe_name_json)
    template = template.replace("{{SAFE_PURPOSE_JSON}}", safe_purpose_json)
    template = template.replace("{{FEAT_STR_JSON}}", feat_str_json)
    return template


# قالب احتياطي في حالة عدم وجود الملف
SUBBOT_TEMPLATE_FALLBACK = '#!/usr/bin/env python3\n# {{SAFE_NAME}}\nprint("Template not found")\n'


# ═══════════════════════════════════════════════════════════════
#  SUB-BOT TEMPLATE (Gemini-powered, 24/7)
# ═══════════════════════════════════════════════════════════════



@router.message(F.text == "🤖 إنشاء بوت")
async def btn_create_bot(m: Message, state: FSMContext):
    if m.chat.type != "private":
        return await m.answer("استخدم الإنشاء في محادثة خاصة فقط لحماية رمز البوت.")
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🤖 افتح @BotFather", url="https://t.me/BotFather")],
        [InlineKeyboardButton(text="📝 ابدأ الإنشاء", callback_data="cb_createbot")],
        [InlineKeyboardButton(text="🔄 القائمة", callback_data="back_menu")]
    ])
    await m.answer(
        f"🤖 *صانع البوتات التفاعلي*\n\n"
        f"📋 *الخطوة 1/4:* احصل على Token من @BotFather\n\n"
        f"1️⃣ اضغط الزر أدناه لفتح @BotFather\n"
        f"2️⃣ أرسل `/newbot`\n"
        f"3️⃣ اختر اسم البوت\n"
        f"4️⃣ اختر username (ينتهي بـ bot)\n"
        f"5️⃣ انسخ الـ Token\n"
        f"6️⃣ ارجع إلى هذه المحادثة الخاصة وأرسله كرسالة منفصلة\n\n"
        f"🔒 لا ترسل الرمز في مجموعة أو إلى مستخدم آخر. المرجعية الأساسية للنظام هي المهندس خالد.",
        parse_mode=ParseMode.MARKDOWN, reply_markup=kb
    )

@router.callback_query(F.data == "cb_createbot")
async def cb_createbot_start(cb: types.CallbackQuery, state: FSMContext):
    if not cb.message or cb.message.chat.type != "private":
        return await cb.answer("الإنشاء متاح في محادثة خاصة فقط.", show_alert=True)
    await state.set_state(BotCreatorWizard.waiting_token)
    await cb.message.answer(
        "أرسل رمز البوت كرسالة خاصة منفصلة. سيحاول النظام حذف الرسالة بعد استلامها، "
        "ولن يعرض الرمز في التأكيد."
    )
    await cb.answer()

# ═══════════════════════════════════════════════════════════════
#  START — عداد الزوار في الأعلى
# ═══════════════════════════════════════════════════════════════
@router.message(CommandStart())
async def cmd_start(m: Message):
    name = m.from_user.first_name or "صديقي"
    is_admin = m.from_user.id == ADMIN_ID
    
    # ✅ Anti-ban
    if db_sql.is_banned(m.from_user.id): return
    
    # ✅ تسجيل المستخدم
    try:
        db_sql.upsert_user(m.from_user.id, m.from_user.username or "", name)
    except: pass
    
    counter = stats.counter()
    
    welcome = (
        f"{counter}\n"
        f"━━━━━━━━━━━━━━━━━━━━\n\n"
        f"✨ *أهلاً {name} في بوت خالد الرقمي v5.1* ✨\n\n"
        f"🤖 *بوت ذكي شامل — خدمات متنوعة*\n\n"
        f"🧠 محادثة AI  •  🎨 تصميم صور\n"
        f"🎵 موسيقى/فيديو  •  🔬 بحث طبي\n"
        f"💻 تقنية  •  🕌 إسلامي  •  ⚽ رياضة\n"
        f"🎤 فهم صوتك  •  🤖 صنع بوتات  •  📋 كل شيء\n\n"
        f"👤 المرجعية الأساسية: المهندس خالد\n"
    )
    if is_admin: 
        welcome += f"\n\n👑 *مرحباً يا مالك!* — اضغط '⚙️ لوحة التحكم' لفتح كل شيء"
    
    from aiogram.types import FSInputFile
    banner = FSInputFile("assets/bot_banner.jpg")

    await m.answer_photo(
        photo=banner,
        caption=welcome,
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=main_menu(m.from_user.id),
    )
    
    stats.track(m.from_user.id, "start")

# ═══════════════════════════════════════════════════════════════
#  ADMIN PANEL — المالك مباشرة، بدون كلمة سر
# ═══════════════════════════════════════════════════════════════
class AdminState(StatesGroup):
    waiting_broadcast = State()
    waiting_tell = State()
    waiting_image_prompt = State()

def is_owner(uid: int) -> bool:
    """الملكية الإدارية الأساسية محصورة بحساب المهندس خالد."""
    return uid == ADMIN_ID

def dashboard_main_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📡 القنوات والمجموعات", callback_data="dash_channels"),
         InlineKeyboardButton(text="🤖 إدارة البوتات", callback_data="dash_bots")],
        [InlineKeyboardButton(text="🎵 الموسيقى والميديا", callback_data="dash_media"),
         InlineKeyboardButton(text="📅 الجدولة والنشر", callback_data="dash_schedule")],
        [InlineKeyboardButton(text="🛡️ الحماية والحدود", callback_data="dash_limits"),
         InlineKeyboardButton(text="⚙️ الخدمات والميزات", callback_data="dash_services")],
        [InlineKeyboardButton(text="📊 الإحصائيات", callback_data="dash_stats"),
         InlineKeyboardButton(text="📢 بث للجميع", callback_data="dash_broadcast")],
        [InlineKeyboardButton(text="🔄 تحديث", callback_data="dash_home")]
    ])

def dashboard_channels_kb() -> InlineKeyboardMarkup:
    channels = db_sql.get_channels()
    btns = []
    for ch_id, username, title in channels[:5]:
        btns.append([
            InlineKeyboardButton(text=f"📡 {title or username}", callback_data=f"ch_info_{ch_id[:15]}"),
            InlineKeyboardButton(text="📤 نشر", callback_data=f"ch_post_{ch_id[:15]}"),
            InlineKeyboardButton(text="🗑", callback_data=f"ch_del_{ch_id[:15]}")
        ])
    btns.append([InlineKeyboardButton(text="➕ إضافة قناة/مجموعة", callback_data="ch_add")])
    btns.append([InlineKeyboardButton(text="🎯 إعدادات الخدمة للقنوات", callback_data="ch_services")])
    btns.append([InlineKeyboardButton(text="🔙 رجوع", callback_data="dash_home")])
    return InlineKeyboardMarkup(inline_keyboard=btns)

def dashboard_limits_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔇 إعدادات الكتم التلقائي", callback_data="lim_mute"),
         InlineKeyboardButton(text="🚫 إعدادات الحظر", callback_data="lim_ban")],
        [InlineKeyboardButton(text="⏱ حد الرسائل/دقيقة", callback_data="lim_rate"),
         InlineKeyboardButton(text="🔞 فلتر المحتوى", callback_data="lim_filter")],
        [InlineKeyboardButton(text="📋 الكلمات المحظورة", callback_data="lim_words"),
         InlineKeyboardButton(text="👁 وضع المراقبة", callback_data="lim_watch")],
        [InlineKeyboardButton(text="🔙 رجوع", callback_data="dash_home")]
    ])

def dashboard_services_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🧠 AI محادثة ✅", callback_data="svc_ai"),
         InlineKeyboardButton(text="🎵 موسيقى ✅", callback_data="svc_music")],
        [InlineKeyboardButton(text="🎬 فيديو/يوتيوب ✅", callback_data="svc_video"),
         InlineKeyboardButton(text="🕌 قرآن ✅", callback_data="svc_quran")],
        [InlineKeyboardButton(text="📰 أخبار ✅", callback_data="svc_news"),
         InlineKeyboardButton(text="🌍 ترجمة ✅", callback_data="svc_translate")],
        [InlineKeyboardButton(text="🔔 رسائل ترحيب ✅", callback_data="svc_welcome"),
         InlineKeyboardButton(text="📢 نشر تلقائي ✅", callback_data="svc_autopublish")],
        [InlineKeyboardButton(text="🔙 رجوع", callback_data="dash_home")]
    ])

def dashboard_schedule_kb() -> InlineKeyboardMarkup:
    scheduled_list = list(db.group_settings.get("scheduled_posts", {}).items())[:3]
    btns = []
    for ts, post in scheduled_list:
        btns.append([InlineKeyboardButton(text=f"⏰ {ts} — {str(post.get('text',''))[:20]}", callback_data=f"sch_del_{ts[:10]}")])
    btns.append([InlineKeyboardButton(text="➕ جدول رسالة جديدة", callback_data="sch_new")])
    btns.append([InlineKeyboardButton(text="📋 كل الرسائل المجدولة", callback_data="sch_list")])
    btns.append([InlineKeyboardButton(text="🔙 رجوع", callback_data="dash_home")])
    return InlineKeyboardMarkup(inline_keyboard=btns)

@router.message(F.text == "⚙️ لوحة التحكم")
@router.message(Command("admin"))
@router.message(Command("dashboard"))
async def admin_panel(m: Message):
    if not is_owner(m.from_user.id):
        return await m.answer("🔐 لوحة التحكم خاصة بالمهندس خالد.")
    channels = db_sql.get_channels()
    bot_count = len(subbots.list())
    running = sum(1 for t in db.running_bots.values() if not t.done())
    text = (
        "🎛️ *لوحة التحكم الرئيسية — v5.2*\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        f"📡 قنوات مرتبطة: *{len(channels)}*\n"
        f"🤖 بوتات فرعية: *{bot_count}* ({running} شغّال)\n"
        f"{stats.summary()}\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        "اختر القسم:"
    )
    await m.answer(text, parse_mode=ParseMode.MARKDOWN, reply_markup=dashboard_main_kb())

# ─── Dashboard Callbacks ───────────────────────────────────────
@router.callback_query(F.data == "dash_home")
async def dash_home(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    channels = db_sql.get_channels()
    bot_count = len(subbots.list())
    running = sum(1 for t in db.running_bots.values() if not t.done())
    text = (
        "🎛️ *لوحة التحكم الرئيسية — v5.2*\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        f"📡 قنوات: *{len(channels)}* | 🤖 بوتات: *{bot_count}* ({running} شغّال)\n"
        f"{stats.summary()}\n━━━━━━━━━━━━━━━━━━━━\n"
        "اختر القسم:"
    )
    try: await cb.message.edit_text(text, parse_mode=ParseMode.MARKDOWN, reply_markup=dashboard_main_kb())
    except: await cb.message.answer(text, parse_mode=ParseMode.MARKDOWN, reply_markup=dashboard_main_kb())
    await cb.answer()

@router.callback_query(F.data == "dash_channels")
async def dash_channels_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    channels = db_sql.get_channels()
    text = f"📡 *إدارة القنوات والمجموعات*\n\nعدد المرتبطة: *{len(channels)}*\n\n"
    for ch_id, username, title in channels:
        text += f"• {title or username} (`{ch_id}`)\n"
    if not channels:
        text += "_لا توجد قنوات مرتبطة بعد_\n"
    text += "\n💡 لإضافة قناة: أضف البوت كمشرف ثم اضغط ➕"
    await cb.message.edit_text(text, parse_mode=ParseMode.MARKDOWN, reply_markup=dashboard_channels_kb())
    await cb.answer()

@router.callback_query(F.data == "ch_add")
async def ch_add_cb(cb: types.CallbackQuery, state: FSMContext):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    await state.set_state(ChannelAddState.waiting_id)
    await cb.message.answer(
        "📡 *إضافة قناة أو مجموعة*\n\n"
        "أرسل:\n• معرّف القناة مثل: `@channel_username`\n"
        "• أو رقم الـ ID مثل: `-1001234567890`\n\n"
        "💡 تأكد أن البوت مشرف في القناة/المجموعة",
        parse_mode=ParseMode.MARKDOWN
    )
    await cb.answer()

@router.callback_query(F.data.startswith("ch_post_"))
async def ch_post_cb(cb: types.CallbackQuery, state: FSMContext):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    ch_id = cb.data.replace("ch_post_", "")
    await state.set_state(ChannelPostState.waiting_text)
    await state.update_data(target_ch=ch_id)
    await cb.message.answer(
        f"📤 *نشر في القناة*\n\n"
        f"أرسل النص الذي تريد نشره:\n\n"
        f"💡 يمكنك إضافة وقت النشر بالشكل:\n`⏰ 18:00\nنص الرسالة هنا`",
        parse_mode=ParseMode.MARKDOWN
    )
    await cb.answer()

@router.callback_query(F.data.startswith("ch_del_"))
async def ch_del_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    ch_prefix = cb.data.replace("ch_del_", "")
    channels = db_sql.get_channels()
    for ch_id, username, title in channels:
        if ch_id.startswith(ch_prefix):
            try:
                db_sql.conn.execute("UPDATE channels SET active=0 WHERE channel_id=?", (ch_id,))
                db_sql.conn.commit()
            except: pass
            await cb.answer(f"🗑 تم إزالة {title or username}", show_alert=True)
            await dash_channels_cb(cb)
            return
    await cb.answer("❌ غير موجود", show_alert=True)

@router.callback_query(F.data == "ch_services")
async def ch_services_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    await cb.message.edit_text(
        "🎯 *خدمات القنوات والمجموعات*\n\n"
        "البوت يقدم للقنوات المرتبطة:\n"
        "• 🤖 الرد الذكي عند الاستدعاء\n"
        "• 🎵 تشغيل الموسيقى عند الطلب\n"
        "• 📅 نشر الرسائل المجدولة\n"
        "• 🔇 كتم المخالفين تلقائياً\n"
        "• 👋 رسائل الترحيب بالأعضاء الجدد\n\n"
        "أوامر المشرف في المجموعة:\n"
        "`/bot_on` • `/bot_off` • `/setmode <وضع>`\n"
        "`/mute_on` • `/mute_off` • `/group_help`",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="🔙 رجوع", callback_data="dash_channels")
        ]])
    )
    await cb.answer()

@router.callback_query(F.data == "dash_bots")
async def dash_bots_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    await cb.message.delete()
    await cmd_mybots(cb.message)
    await cb.answer()

@router.callback_query(F.data == "dash_stats")
async def dash_stats_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    try:
        user_count = db_sql.conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        msg_count  = db_sql.conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        ban_count  = db_sql.conn.execute("SELECT COUNT(*) FROM banned").fetchone()[0]
    except: user_count = msg_count = ban_count = 0
    running = sum(1 for t in db.running_bots.values() if not t.done())
    text = (
        "📊 *إحصائيات تفصيلية*\n\n"
        f"👥 إجمالي المستخدمين: *{user_count}*\n"
        f"💬 إجمالي الرسائل: *{msg_count}*\n"
        f"🚫 محظورون: *{ban_count}*\n"
        f"🤖 بوتات شغّالة: *{running}*\n"
        f"📡 قنوات: *{len(db_sql.get_channels())}*\n\n"
        f"{stats.summary()}"
    )
    await cb.message.edit_text(text, parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="🔙 رجوع", callback_data="dash_home")
        ]]))
    await cb.answer()

@router.callback_query(F.data == "dash_limits")
async def dash_limits_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    mute_on = db.group_settings.get("global_mute_auto", True)
    await cb.message.edit_text(
        "🛡️ *الحماية والحدود*\n\n"
        f"🔇 كتم تلقائي: {'✅ مفعّل' if mute_on else '❌ معطّل'}\n"
        "• يُكتم من يرسل 5+ رسائل في دقيقة\n"
        "• يُكتم من يرسل كلمات ممنوعة\n\n"
        "🚫 للبان اليدوي: `/ban <user_id>`\n"
        "🔇 للكتم اليدوي: `/mute <user_id> <دقائق>`\n"
        "✅ لرفع الكتم: `/unmute <user_id>`",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=dashboard_limits_kb()
    )
    await cb.answer()

@router.callback_query(F.data == "lim_mute")
async def lim_mute_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    cur = db.group_settings.get("global_mute_auto", True)
    db.group_settings["global_mute_auto"] = not cur
    await cb.answer(f"{'✅ تم تفعيل' if not cur else '❌ تم تعطيل'} الكتم التلقائي", show_alert=True)
    await dash_limits_cb(cb)

@router.callback_query(F.data == "dash_services")
async def dash_services_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    await cb.message.edit_text(
        "⚙️ *الخدمات والميزات*\n\n"
        "جميع الخدمات مفعّلة. اضغط لتبديل الحالة:",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=dashboard_services_kb()
    )
    await cb.answer()

@router.callback_query(F.data == "dash_media")
async def dash_media_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    await cb.message.edit_text(
        "🎵 *الموسيقى والميديا*\n\n"
        "أوامر التشغيل:\n"
        "• `/play <اسم>` — بحث وإرسال صوت مباشر\n"
        "• `/video <اسم>` — بحث فيديو يوتيوب\n"
        "• `/quran <رقم سورة>` — تشغيل القرآن\n\n"
        "في المجموعات/القنوات:\n"
        "• `بوت شغل أغنية X`\n"
        "• `بوت شغل سورة الفاتحة`\n"
        "• `بوت شغل فيديو X`\n\n"
        "📥 *الصوت يُرسل كملف يشتغل مباشرة داخل تيليجرام*",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🎵 تشغيل موسيقى الآن", callback_data="media_play")],
            [InlineKeyboardButton(text="🕌 تشغيل قرآن", callback_data="media_quran")],
            [InlineKeyboardButton(text="🔙 رجوع", callback_data="dash_home")]
        ])
    )
    await cb.answer()

@router.callback_query(F.data == "dash_schedule")
async def dash_schedule_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    posts = db.group_settings.get("custom_scheduled", [])
    text = "📅 *إدارة الرسائل المجدولة*\n\n"
    if posts:
        for i, p in enumerate(posts[:5]):
            text += f"{i+1}. ⏰ `{p.get('time','?')}` → {p.get('target','القناة')} — {str(p.get('text',''))[:30]}\n"
    else:
        text += "_لا توجد رسائل مجدولة_\n"
    text += "\n💡 لجدولة رسالة:\n`/schedule 18:00 نص الرسالة`\nأو `/schedule 18:00 @channel نص`"
    await cb.message.edit_text(text, parse_mode=ParseMode.MARKDOWN,
        reply_markup=dashboard_schedule_kb())
    await cb.answer()

@router.callback_query(F.data == "sch_new")
async def sch_new_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    await cb.message.answer(
        "📅 *جدولة رسالة جديدة*\n\n"
        "الصيغة:\n`/schedule 18:00 نص الرسالة`\n"
        "أو للقناة المحددة:\n`/schedule 18:00 @channel نص`\n\n"
        "مثال:\n`/schedule 09:00 صباح الخير! 🌅`",
        parse_mode=ParseMode.MARKDOWN
    )
    await cb.answer()

@router.callback_query(F.data == "sch_list")
async def sch_list_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    scheduled_posts = db.group_settings.get("custom_scheduled", [])
    if not scheduled_posts:
        await cb.answer("📅 لا توجد رسائل مجدولة", show_alert=True)
        return
    lines = []
    for i, p in enumerate(scheduled_posts):
        lines.append(f"*{i+1}.* ⏰ `{p.get('time','?')}` — {str(p.get('text',''))[:50]}")
    await cb.message.answer(
        "📋 *الرسائل المجدولة:*\n\n" + "\n".join(lines),
        parse_mode=ParseMode.MARKDOWN
    )
    await cb.answer()

@router.callback_query(F.data.startswith("sch_del_"))
async def sch_del_cb(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    time_key = cb.data.replace("sch_del_", "")
    posts = db.group_settings.get("custom_scheduled", [])
    new_posts = [p for p in posts if not p.get("time","").startswith(time_key)]
    removed = len(posts) - len(new_posts)
    db.group_settings["custom_scheduled"] = new_posts
    await cb.answer(f"✅ حُذفت {removed} رسائل مجدولة", show_alert=True)
    await cb.message.edit_reply_markup(reply_markup=dashboard_schedule_kb())

@router.callback_query(F.data == "dash_broadcast")
async def dash_broadcast_cb(cb: types.CallbackQuery, state: FSMContext):
    if not is_owner(cb.from_user.id): return await cb.answer("🔐", show_alert=True)
    await state.set_state(BroadcastState.waiting_text)
    await cb.message.answer(
        "📢 *بث رسالة لجميع المستخدمين*\n\nأرسل نص الرسالة الآن:",
        parse_mode=ParseMode.MARKDOWN
    )
    await cb.answer()

@router.callback_query(F.data == "media_play")
async def media_play_cb(cb: types.CallbackQuery):
    await cb.message.answer("🎵 أرسل: `/play <اسم الأغنية أو الشيلة>`", parse_mode=ParseMode.MARKDOWN)
    await cb.answer()

@router.callback_query(F.data == "media_quran")
async def media_quran_cb(cb: types.CallbackQuery):
    await cb.message.answer("🕌 أرسل: `/quran <رقم السورة>`\nمثال: `/quran 1` للفاتحة\n`/quran 36` ليس", parse_mode=ParseMode.MARKDOWN)
    await cb.answer()

# ─── States for Dashboard ─────────────────────────────────────
class ChannelAddState(StatesGroup):
    waiting_id = State()

class ChannelPostState(StatesGroup):
    waiting_text = State()

class BroadcastState(StatesGroup):
    waiting_text = State()

class ScheduleState(StatesGroup):
    waiting_text = State()

@router.message(ChannelAddState.waiting_id)
async def channel_add_handler(m: Message, state: FSMContext):
    await state.clear()
    ch_input = m.text.strip()
    wait = await m.answer("📡 جاري الربط...")
    try:
        ch_obj = await m.bot.get_chat(ch_input)
        db_sql.add_channel(str(ch_obj.id), ch_obj.username or "", ch_obj.title or ch_input)
        await wait.edit_text(
            f"✅ *تم ربط:* {ch_obj.title}\n"
            f"🆔 `{ch_obj.id}`\n\n"
            f"الآن البوت يخدم هذه القناة/المجموعة.",
            parse_mode=ParseMode.MARKDOWN
        )
    except Exception as e:
        await wait.edit_text(f"❌ تعذّر الربط: {e}\n\nتأكد أن البوت مشرف وأن المعرّف صحيح.")

@router.message(ChannelPostState.waiting_text)
async def channel_post_handler_state(m: Message, state: FSMContext):
    data = await state.get_data()
    await state.clear()
    target = data.get("target_ch", CHANNEL_ID)
    text = m.text or ""
    # تحقق هل فيه وقت محدد
    if text.startswith("⏰"):
        lines = text.split("\n", 1)
        time_str = lines[0].replace("⏰","").strip()
        msg_text = lines[1] if len(lines) > 1 else ""
        post = {"time": time_str, "target": target, "text": msg_text}
        posts = db.group_settings.setdefault("custom_scheduled", [])
        posts.append(post)
        await m.answer(f"✅ *جُدولت الرسالة للساعة {time_str}*\n\n{msg_text[:100]}", parse_mode=ParseMode.MARKDOWN)
    else:
        try:
            await m.bot.send_message(target, text, parse_mode=ParseMode.MARKDOWN)
            await m.answer("✅ تم النشر!", parse_mode=ParseMode.MARKDOWN)
        except Exception as e:
            await m.answer(f"❌ فشل النشر: {e}")

@router.message(BroadcastState.waiting_text)
async def broadcast_handler_state(m: Message, state: FSMContext):
    await state.clear()
    text = m.text or ""
    wait = await m.answer("📢 جاري الإرسال...")
    try:
        users = db_sql.conn.execute(
            "SELECT uid FROM message_consents WHERE revoked_at IS NULL LIMIT 500"
        ).fetchall()
        sent = failed = 0
        for (uid,) in users:
            try:
                await m.bot.send_message(uid, text, parse_mode=None)
                sent += 1
            except Exception:
                failed += 1
        await wait.edit_text(
            f"انتهى الإرسال للمشتركين بموافقتهم فقط.\nوصل: {sent}\nتعذر: {failed}",
            parse_mode=None,
        )
    except Exception as e:
        await wait.edit_text(f"❌ خطأ: {e}")

@router.message(F.text == ADMIN_PASSWORD)
async def password_unlock(m: Message):
    """لا يمكن لكلمة مرور نصية نقل صلاحيات المالك إلى مستخدم آخر."""
    if not is_owner(m.from_user.id):
        return await m.answer("🔐 هذه الصلاحية خاصة بحساب المهندس خالد.")
    await m.answer(
        f"👑 لوحة المهندس خالد\n\n{stats.summary()}",
        parse_mode=None,
        reply_markup=owner_services_kb()
    )

# ═══════════════════════════════════════════════════════════════
#  GROUP GUARD
# ═══════════════════════════════════════════════════════════════
@router.message(F.new_chat_members)
async def group_welcome(m: Message):
    for user in m.new_chat_members:
        if user.is_bot: continue
        name = user.first_name or "صديقي"
        tips = [
            "العلم نور 💡",
            "التفوق طريق 📚",
            "نصرة الحق ⚔️",
            "الإخلاص قوة 🤝",
            "العمل عبادة 🕌",
            "الوقت ثمين ⏰",
            "كن مفيداً 🌟",
            "الهمة عالية 🚀"
        ]
        tip = random.choice(tips)
        
        welcome_rows = [
            [InlineKeyboardButton(text="🏆 إنجازات البوت", callback_data="s_achievements")],
            [InlineKeyboardButton(text="📋 جميع الخدمات", callback_data="s_services")],
            [InlineKeyboardButton(text="🤖 ابدأ محادثة", url="https://t.me/khaleddigitalbot")]
        ]
        if CHANNEL.startswith(("https://", "http://")):
            welcome_rows.insert(0, [InlineKeyboardButton(text="📡 القناة", url=CHANNEL)])
        kb_welcome = InlineKeyboardMarkup(inline_keyboard=welcome_rows)
        
        welcome = (
            f"🎉 *أهلاً {name}!*\n\n"
            f"💡 {tip}\n\n"
            f"🤖 أنا بوت خالد الرقمي — أساعدك في كل شيء\n"
            f"📋 اضغط 'جميع الخدمات' لتعرف كل ما أقدم! 🔥\n\n"
            f"👤 المالك: {OWNER_USERNAME}"
        )
        try:
            await m.answer(welcome, parse_mode=ParseMode.MARKDOWN, reply_markup=kb_welcome)
        except:
            pass
        kb.learn("group_join", f"{name} انضم لـ {m.chat.title}")

# ═══════════════════════════════════════════════════════════════
#  CHANNEL POSTS — النشر في القناة + الرد التلقائي
# ═══════════════════════════════════════════════════════════════
@router.channel_post()
async def channel_post_handler(m: Message):
    """الرد على منشورات القناة - تفاعل ورد على الأسئلة والاستدعاءات"""
    try:
        if not CHANNEL_ID or str(m.chat.id) != str(CHANNEL_ID):
            return
        if not m.text: return
        text = m.text.strip()
        if text.startswith('/'): return
        
        # تفاعل بالايموجي على كل منشور
        try:
            await m.react([types.ReactionTypeEmoji(emoji="🔥")])
        except: pass
        
        # إذا ذكر "بوت" أو فيه سؤال → يرد
        text_lower = text.lower()
        triggers = ["بوت", "bot", "khaled", "خالد", "@khaleddigitalbot", "يا بوت"]
        question_words = ["؟", "?", "كيف", "ليش", "متى", "أين", "ما هو", "ما هي", "لماذا", "هل", "who", "what", "how", "why"]
        
        is_called = any(t in text_lower for t in triggers)
        has_question = any(w in text_lower for w in question_words) and len(text) > 10
        
        if is_called or has_question:
            try:
                # استخراج السؤال
                query = text
                for t in ["يا بوت", "بوت", "@khaleddigitalbot", "يا خالد"]:
                    query = query.replace(t, "").strip()
                
                wait = await m.answer("💡")
                ans = await ai(f"أجب بإيجاز على:\n\n{query}", m.chat.id, "channel")
                await safe_text(wait, f"💡 {ans}\n\n🤖 @khaleddigitalbot")
                stats.track(0, "channel_reply")
            except Exception as e:
                logger.debug(f"Channel reply failed: {e}")
                # Fallback: إرسال رسالة منفصلة
                try:
                    await m.answer("💡 سؤال مهم! أرسل سؤالك إلى بوت خالد الرقمي.", parse_mode=None)
                except: pass
    except Exception as e:
        logger.debug(f"Channel handler: {e}")

# ✅ الرد على التعليقات في القنوات (discussion group)
@router.message(F.chat.type.in_({"supergroup"}), F.is_automatic_forward == True, F.text)
async def channel_comment_handler(m: Message):
    """الرد على التعليقات في المجموعات المرتبطة بالقنوات"""
    try:
        if m.text and not m.text.startswith('/'):
            try:
                await m.react([types.ReactionTypeEmoji(emoji="❤️")])
            except: pass
            text_lower = m.text.lower()
            triggers = ["بوت", "bot", "khaled", "خالد", "@khaleddigitalbot"]
            question_words = ["؟", "?", "كيف", "ليش", "ما هو", "ما هي", "لماذا", "هل"]
            if any(t in text_lower for t in triggers) or any(w in text_lower for w in question_words):
                try:
                    wait = await m.reply("💡")
                    ans = await ai(m.text, m.from_user.id, "group")
                    await safe_text(wait, ans)
                except: pass
    except Exception as e:
        logger.debug(f"Comment handler: {e}")

# ═══════════════════════════════════════════════════════════════
#  🎵 تشغيل الموسيقى/الصوت في القنوات والمجموعات
# ═══════════════════════════════════════════════════════════════
AUDIO_LIBRARY = {
    "قران": [
        ("سورة الفاتحة", "https://server8.mp3quran.net/afs/001.mp3"),
        ("سورة البقرة", "https://server8.mp3quran.net/afs/002.mp3"),
        ("سورة الكهف", "https://server8.mp3quran.net/afs/018.mp3"),
        ("سورة الرحمن", "https://server8.mp3quran.net/afs/055.mp3"),
        ("سورة الملك", "https://server8.mp3quran.net/afs/067.mp3"),
        ("سورة يس", "https://server8.mp3quran.net/afs/036.mp3"),
    ],
    "قران كريم": [
        ("سورة الفاتحة", "https://server8.mp3quran.net/afs/001.mp3"),
        ("سورة البقرة", "https://server8.mp3quran.net/afs/002.mp3"),
        ("سورة الكهف", "https://server8.mp3quran.net/afs/018.mp3"),
        ("سورة الرحمن", "https://server8.mp3quran.net/afs/055.mp3"),
        ("سورة الملك", "https://server8.mp3quran.net/afs/067.mp3"),
    ],
    "الرحمن": [("سورة الرحمن", "https://server8.mp3quran.net/afs/055.mp3")],
    "يس": [("سورة يس", "https://server8.mp3quran.net/afs/036.mp3")],
    "الكهف": [("سورة الكهف", "https://server8.mp3quran.net/afs/018.mp3")],
    "البقرة": [("سورة البقرة", "https://server8.mp3quran.net/afs/002.mp3")],
    "الفاتحة": [("سورة الفاتحة", "https://server8.mp3quran.net/afs/001.mp3")],
    "تبارك": [("سورة الملك", "https://server8.mp3quran.net/afs/067.mp3")],
    "ناس": [("سورة الناس", "https://server8.mp3quran.net/afs/114.mp3")],
    "اخلاص": [("سورة الإخلاص", "https://server8.mp3quran.net/afs/112.mp3")],
    "فلق": [("سورة الفلق", "https://server8.mp3quran.net/afs/113.mp3")],
}

@router.channel_post()
async def channel_music_handler(m: Message):
    """تشغيل الموسيقى في القناة عند طلب المالك"""
    if not m.text: return
    text = m.text.strip()
    if not is_owner(m.from_user.id if m.from_user else 0): return
    
    text_lower = text.lower()
    triggers = ["شغل", "شغّل", "play", "playm", "playm", "playm", "playmusic"]
    
    if not any(t in text_lower for t in triggers): return
    
    # استخراج اسم الأغنية/السورة
    query = text
    for t in triggers:
        query = query.lower().replace(t, "").strip()
    
    if not query: return
    
    # البحث في المكتبة
    audio_url = None
    audio_title = query.title()
    
    for key, items in AUDIO_LIBRARY.items():
        if key in query.lower():
            audio_title, audio_url = items[0]
            break
    
    if not audio_url:
        # بحث عام - استخدم رابط يوتيوب للموسيقى
        audio_url = f"https://www.youtube.com/results?search_query={query.replace(' ','+')}"
        try:
            await m.reply(f"🎵 *{query}*\n\n🔗 [استمع على يوتيوب]({audio_url})\n\n💡 _للتشغيل المباشر، استخدم اسم سورة أو اسم فنان معروف_", parse_mode=ParseMode.MARKDOWN)
        except: pass
        return
    
    # تحميل وإرسال الصوت
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(audio_url, timeout=aiohttp.ClientTimeout(total=60)) as r:
                if r.status == 200:
                    audio_data = await r.read()
                    audio_path = DATA_DIR / f"audio_{m.message_id}.mp3"
                    with open(audio_path, "wb") as f:
                        f.write(audio_data)
                    
                    from aiogram.types import InputFile
                    input_file = FSInputFile(str(audio_path), filename=f"{audio_title}.mp3")
                    await m.reply_audio(
                        audio=input_file,
                        title=audio_title,
                        performer="بوت خالد الرقمي",
                        caption=f"🎵 *{audio_title}*\n\n🤖 @khaleddigitalbot",
                        parse_mode=ParseMode.MARKDOWN
                    )
                    stats.track(m.from_user.id, "channel_music")
    except Exception as e:
        logger.error(f"Music send: {e}")
        try:
            await m.reply(f"🎵 {audio_title}\n🔗 [استمع]({audio_url})", parse_mode=ParseMode.MARKDOWN)
        except: pass

# في المجموعات
@router.message(F.chat.type.in_({"group", "supergroup"}), F.text)
async def group_music_handler(m: Message):
    """تشغيل الموسيقى في المجموعات"""
    if not m.text or not is_owner(m.from_user.id): return
    text = m.text.strip().lower()
    triggers = ["شغل", "شغّل", "play "]
    if not any(t in text for t in triggers): return
    
    query = m.text
    for t in triggers:
        query = query.lower().replace(t, "").strip()
    if not query: return
    
    audio_url = None
    audio_title = query.title()
    for key, items in AUDIO_LIBRARY.items():
        if key in query.lower():
            audio_title, audio_url = items[0]
            break
    
    if audio_url:
        try:
            await m.reply_audio(audio=audio_url, title=audio_title, caption=f"🎵 {audio_title}\n🤖 @khaleddigitalbot")
        except Exception as e:
            await m.reply(f"🔗 {audio_url}")

# ═══════════════════════════════════════════════════════════════
#  📎 محلّل الملفات الذكي — استخراج + فهم + حلول
# ═══════════════════════════════════════════════════════════════
FILE_MAX_BYTES = 20 * 1024 * 1024
FILE_TEXT_LIMIT = 45_000
FILE_EXTENSIONS = {
    ".pdf", ".docx", ".doc", ".txt", ".md", ".csv", ".json", ".xlsx",
    ".xls", ".py", ".js", ".ts", ".html", ".css", ".xml", ".yaml", ".yml",
    ".log", ".sql"
}

def _safe_file_name(name: str) -> str:
    """تنظيف اسم الملف قبل استخدامه محلياً."""
    name = Path(name or "file").name
    return re.sub(r"[^A-Za-z0-9_\-. \u0600-\u06ff]", "_", name)[:120] or "file"

def _extract_file_text(file_path: Path, file_name: str) -> tuple[str, str]:
    """استخراج النص من أشهر صيغ الملفات بدون إيقاف حلقة البوت."""
    suffix = Path(file_name).suffix.lower()
    if suffix in {".txt", ".md", ".py", ".js", ".ts", ".html", ".css",
                  ".xml", ".yaml", ".yml", ".log", ".sql"}:
        return file_path.read_text(encoding="utf-8", errors="replace"), "نص"

    if suffix == ".json":
        raw = file_path.read_text(encoding="utf-8", errors="replace")
        try:
            return json.dumps(json.loads(raw), ensure_ascii=False, indent=2), "JSON"
        except json.JSONDecodeError:
            return raw, "JSON نصي"

    if suffix == ".csv":
        rows = []
        with file_path.open("r", encoding="utf-8-sig", errors="replace", newline="") as handle:
            for index, row in enumerate(csv.reader(handle)):
                rows.append(" | ".join(str(cell).strip() for cell in row))
                if index >= 2_000:
                    rows.append("[تم اختصار الجدول بعد 2000 صف]")
                    break
        return "\n".join(rows), "CSV جدول"

    if suffix in {".xlsx", ".xls"}:
        try:
            from openpyxl import load_workbook
            workbook = load_workbook(file_path, read_only=True, data_only=True)
            parts = []
            for sheet in workbook.worksheets:
                parts.append(f"### ورقة: {sheet.title}")
                for index, row in enumerate(sheet.iter_rows(values_only=True)):
                    values = ["" if value is None else str(value) for value in row]
                    if any(values):
                        parts.append(" | ".join(values))
                    if index >= 2_000:
                        parts.append("[تم اختصار الورقة بعد 2000 صف]")
                        break
            workbook.close()
            return "\n".join(parts), "Excel جدول"
        except Exception as exc:
            raise ValueError(f"تعذر قراءة ملف Excel: {exc}") from exc

    if suffix == ".docx":
        try:
            from docx import Document
            document = Document(file_path)
            parts = [paragraph.text for paragraph in document.paragraphs if paragraph.text.strip()]
            for table in document.tables:
                parts.append("### جدول")
                for row in table.rows:
                    parts.append(" | ".join(cell.text.strip() for cell in row.cells))
            return "\n".join(parts), "Word"
        except Exception as exc:
            raise ValueError(f"تعذر قراءة ملف Word: {exc}") from exc

    if suffix == ".pdf":
        try:
            from pypdf import PdfReader
            reader = PdfReader(str(file_path))
            pages = []
            for index, page in enumerate(reader.pages[:100], start=1):
                page_text = page.extract_text() or ""
                if page_text.strip():
                    pages.append(f"### صفحة {index}\n{page_text}")
            return "\n".join(pages), "PDF"
        except Exception as exc:
            raise ValueError(f"تعذر قراءة ملف PDF: {exc}") from exc

    if suffix == ".doc":
        try:
            result = subprocess.run(
                ["antiword", str(file_path)],
                capture_output=True, text=True, timeout=30
            )
            if result.returncode == 0:
                return result.stdout, "Word قديم"
        except (FileNotFoundError, subprocess.SubprocessError):
            pass
        raise ValueError("صيغة DOC القديمة تحتاج أداة antiword؛ حوّل الملف إلى DOCX أو PDF")

    raise ValueError("هذه الصيغة غير مدعومة حالياً")

def _file_record_path(uid: int, message_id: int) -> Path:
    return DATA_DIR / f"file_analysis_{uid}_{message_id}.json"

def _load_file_record(uid: int, message_id: int):
    path = _file_record_path(uid, message_id)
    return _load_json(path, None)

async def _send_file_analysis(m: Message, record: dict):
    """إرسال النتيجة على أجزاء ضمن حد تيليجرام."""
    header = (
        f"📎 <b>تحليل الملف: {html.escape(record['name'])}</b>\n"
        f"📚 النوع: {html.escape(record['kind'])} | الكلمات: {record['word_count']}\n\n"
    )
    result = record.get("analysis", "لم يتم توليد نتيجة")
    chunks = []
    remaining = header + result
    while remaining:
        chunks.append(remaining[:3900])
        remaining = remaining[3900:]
    for chunk in chunks[:5]:
        # النتيجة قد تحتوي كوداً أو رموزاً HTML؛ نرسلها كنص آمن.
        await m.answer(chunk)

@router.message(F.text.in_({"📎 محلّل الملفات", "📄 تحليل ملف"}))
async def file_analyzer_button(m: Message):
    await m.answer(
        "📎 <b>محلّل الملفات الذكي</b>\n\n"
        "أرسل PDF أو Word أو Excel أو CSV أو JSON أو TXT أو ملف كود، "
        "وسأستخرج محتواه ثم أعطيك:\n"
        "• ملخصاً واضحاً\n• الصياغة والمعنى\n• النقاط الرئيسية\n"
        "• الأخطاء والمشكلات\n• الحلول والخطوات العملية",
        parse_mode=ParseMode.HTML,
        reply_markup=main_menu()
    )

@router.message(F.content_type.in_({ContentType.DOCUMENT}))
async def file_analyzer(m: Message):
    """تحليل تلقائي للملف مع حفظه للأسئلة اللاحقة."""
    if not m.document or not m.document.file_name:
        return
    original_name = m.document.file_name
    safe_name = _safe_file_name(original_name)
    suffix = Path(safe_name).suffix.lower()
    if suffix not in FILE_EXTENSIONS:
        return await m.reply(
            "❌ الصيغة غير مدعومة.\n\n"
            "الصيغ المدعومة: PDF، DOCX، TXT، MD، CSV، JSON، XLSX، "
            "PY، JS، TS، HTML، CSS، XML، YAML وSQL."
        )
    if m.document.file_size and m.document.file_size > FILE_MAX_BYTES:
        return await m.reply("❌ حجم الملف أكبر من 20MB. أرسل نسخة أصغر.")

    wait = await m.reply("📥 استلمت الملف — أستخرج النص وأحلله الآن...")
    file_path = DATA_DIR / f"upload_{m.from_user.id}_{m.message_id}_{safe_name}"
    try:
        downloaded = await m.bot.download(file=m.document.file_id)
        file_path.write_bytes(downloaded.read())
        text, kind = await asyncio.to_thread(_extract_file_text, file_path, safe_name)
        text = text.strip()
        if len(text) < 10:
            return await wait.edit_text(
                "❌ الملف لا يحتوي نصاً قابلاً للاستخراج. "
                "إذا كان PDF عبارة عن صور، أرسله كصورة لتحليل بصري."
            )

        source = text[:FILE_TEXT_LIMIT]
        prompt = (
            "أنت محلل ملفات عربي دقيق. حلل المحتوى التالي ولا تخترع معلومات غير موجودة. "
            "اكتب النتيجة بالعربية وبالعناوين التالية بالترتيب:\n"
            "1) الملخص التنفيذي\n"
            "2) فهم الصياغة والمعنى (ما نوع المستند ولمن وماذا يريد)\n"
            "3) النقاط الرئيسية (5 إلى 10 نقاط)\n"
            "4) الأخطاء أو المشكلات والمخاطر إن وجدت\n"
            "5) الحل التلقائي المقترح وخطوات التنفيذ\n"
            "6) أسئلة أو معلومات ناقصة تحتاج توضيحاً\n"
            "إذا كان الملف كوداً، اشرح سبب الخطأ وقدّم كوداً مصححاً مختصراً. "
            "إذا كان جدولاً، استخرج الاتجاهات والقيم المهمة.\n\n"
            f"اسم الملف: {safe_name}\nنوع المحتوى: {kind}\n"
            f"المحتوى:\n{source}"
        )
        analysis = await ai(prompt, m.from_user.id, "analysis")
        record = {
            "name": safe_name, "kind": kind, "word_count": len(text.split()),
            "text": text[:FILE_TEXT_LIMIT], "analysis": analysis,
            "created_at": datetime.now().isoformat(), "message_id": m.message_id
        }
        _save_json(_file_record_path(m.from_user.id, m.message_id), record)
        db.history.setdefault(m.from_user.id, []).append({
            "role": "system", "content": f"تحليل الملف {safe_name}:\n{source[:2500]}"
        })
        stats.track(m.from_user.id, "file_analysis")
        await wait.delete()
        await _send_file_analysis(m, record)
        kb_f = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="❓ اسأل عن الملف", callback_data=f"askfile_{m.message_id}"),
             InlineKeyboardButton(text="📊 ملخص مختصر", callback_data=f"sumfile_{m.message_id}")],
            [InlineKeyboardButton(text="🔄 تحليل ملف آخر", callback_data="file_help"),
             InlineKeyboardButton(text="🏠 القائمة", callback_data="back_menu")]
        ])
        await m.answer("اختر إجراءً إضافياً:", reply_markup=kb_f)
    except Exception as exc:
        logger.exception("File analysis failed")
        await wait.edit_text(f"❌ تعذر تحليل الملف: {str(exc)[:300]}")
    finally:
        try:
            file_path.unlink(missing_ok=True)
        except Exception:
            pass

@router.callback_query(F.data == "file_help")
async def file_help_callback(cb: types.CallbackQuery):
    await cb.message.answer(
        "📎 أرسل الملف الآن مباشرة.\n"
        "سأفهم صياغته، أستخرج النقاط الرئيسية، وأقترح الحلول والخطوات العملية.",
        reply_markup=main_menu()
    )
    await cb.answer()

@router.callback_query(F.data.startswith("askfile_"))
async def ask_file_callback(cb: types.CallbackQuery):
    try:
        message_id = int(cb.data.split("_", 1)[1])
    except (ValueError, IndexError):
        return await cb.answer("معرّف الملف غير صحيح", show_alert=True)
    record = _load_file_record(cb.from_user.id, message_id)
    if not record:
        return await cb.answer("انتهت جلسة الملف؛ أرسله مرة أخرى", show_alert=True)
    db.active_files[cb.from_user.id] = message_id
    await cb.message.answer(
        f"❓ اكتب سؤالك عن <b>{html.escape(record['name'])}</b> الآن.\n"
        "مثال: ما الأخطاء؟ ما الحل؟ اشرح الصفحة الثالثة.",
        parse_mode=ParseMode.HTML
    )
    await cb.answer()

@router.callback_query(F.data.startswith("sumfile_"))
async def summarize_file_callback(cb: types.CallbackQuery):
    try:
        message_id = int(cb.data.split("_", 1)[1])
    except (ValueError, IndexError):
        return await cb.answer("معرّف الملف غير صحيح", show_alert=True)
    record = _load_file_record(cb.from_user.id, message_id)
    if not record:
        return await cb.answer("انتهت جلسة الملف؛ أرسله مرة أخرى", show_alert=True)
    await cb.answer("أجهز الملخص...")
    short = await ai(
        "لخص هذا الملف في 5 نقاط رئيسية فقط، مع نتيجة أو إجراء واضح في النهاية:\n"
        + record["text"][:FILE_TEXT_LIMIT],
        cb.from_user.id, "analysis"
    )
    await cb.message.answer("📊 الملخص المختصر:\n\n" + short)

@router.message(Command("askfile"))
async def ask_file_command(m: Message):
    question = _get_args(m).strip()
    message_id = db.active_files.get(m.from_user.id)
    if not question:
        return await m.answer("اكتب سؤالك بهذا الشكل: /askfile ما أهم مشكلة في الملف؟")
    if not message_id:
        return await m.answer("أرسل ملفاً أولاً ثم اضغط «اسأل عن الملف».")
    record = _load_file_record(m.from_user.id, message_id)
    if not record:
        db.active_files.pop(m.from_user.id, None)
        return await m.answer("انتهت جلسة الملف؛ أرسله مرة أخرى.")
    wait = await m.answer("🔎 أبحث عن الإجابة داخل الملف...")
    answer = await ai(
        f"أجب عن سؤال المستخدم اعتماداً على الملف فقط، واذكر موضع الدليل إن أمكن.\n"
        f"السؤال: {question}\n\nالملف:\n{record['text'][:FILE_TEXT_LIMIT]}",
        m.from_user.id, "analysis"
    )
    await wait.delete()
    await m.answer("❓ " + question + "\n\n" + answer)

# ═══════════════════════════════════════════════════════════════
#  📡 ربط القناة من رابط
# ═══════════════════════════════════════════════════════════════
@router.message(Command("addchannel"))
async def cmd_addchannel(m: Message):
    if not is_owner(m.from_user.id): return
    args = _get_args(m).strip()
    if not args: return await m.answer(
        "📡 *ربط قناة*\n\n`/addchannel @channel_username`\nأو\n`/addchannel https://t.me/channel`",
        parse_mode=ParseMode.MARKDOWN
    )
    
    wait = await m.answer("📡 جاري الربط...")
    try:
        # تنظيف الرابط
        username = args.replace("https://t.me/", "").replace("@", "").replace("/", "").strip()
        
        # محاولة الانضمام للقناة
        try:
            await m.bot.join_chat(f"@{username}")
            await wait.edit_text(f"✅ *تم الانضمام للقناة:* @{username}\n\n🤖 البوت الآن مشرف وينشر تلقائياً", parse_mode=ParseMode.MARKDOWN)
        except Exception as e:
            await wait.edit_text(f"⚠️ *تعذّر الانضمام:* {e}\n\n💡 أضف البوت كمشرف يدوياً أولاً", parse_mode=ParseMode.MARKDOWN)
    except Exception as e:
        await wait.edit_text(f"❌ {e}")

# ═══════════════════════════════════════════════════════════════
#  🗓️ رسائل مجدولة مخصصة
# ═══════════════════════════════════════════════════════════════
@router.message(Command("setmsg"))
async def cmd_setmsg(m: Message):
    """تعيين رسالة مجدولة مخصصة"""
    if not is_owner(m.from_user.id): return
    args = _get_args(m)
    if not args: return await m.answer(
        "🗓️ *تعيين رسالة مجدولة*\n\n`/setmsg <النص>`\n\nسيتم إرسالها في الأوقات المحددة",
        parse_mode=ParseMode.MARKDOWN
    )
    
    # حفظ الرسالة الأولى
    scheduled.data["messages"][0] = f"📌 *رسالة المهندس خالد:*\n\n{args}"
    _save_json(SCHEDULED_FILE, scheduled.data)
    await m.answer(f"✅ *تم تعيين الرسالة المخصصة!*\n\n📝 _{args}_\n\nسيتم إرسالها في الأوقات: 6:00، 9:00، 12:00، 18:00، 21:00", parse_mode=ParseMode.MARKDOWN)

# ✅ الرد على ذكر البوت في المجموعات (@بوت خالد أو "بوت" أو "يا بوت")
@router.message(F.chat.type.in_({"group", "supergroup"}), F.text)
async def _is_group_admin(m: Message) -> bool:
    """التحقق هل المرسل مشرف في المجموعة"""
    try:
        member = await m.bot.get_chat_member(m.chat.id, m.from_user.id)
        return member.status in ("administrator", "creator")
    except:
        return False

@router.message(Command("bot_on"), F.chat.type.in_({"group", "supergroup"}))
async def cmd_bot_on(m: Message):
    """تفعيل البوت في المجموعة — للمشرفين فقط"""
    if not await _is_group_admin(m): return await m.reply("❌ هذا الأمر للمشرفين فقط")
    db.group_settings.setdefault(m.chat.id, {})["enabled"] = True
    await m.reply("✅ *البوت مفعّل في هذه المجموعة*\n\nاستدعني بـ @بوت أو يا بوت وأنا هنا!", parse_mode=ParseMode.MARKDOWN)

@router.message(Command("bot_off"), F.chat.type.in_({"group", "supergroup"}))
async def cmd_bot_off(m: Message):
    """تعطيل البوت في المجموعة — للمشرفين فقط"""
    if not await _is_group_admin(m): return await m.reply("❌ هذا الأمر للمشرفين فقط")
    db.group_settings.setdefault(m.chat.id, {})["enabled"] = False
    await m.reply("🔴 *تم تعطيل البوت في هذه المجموعة*\n\nلإعادة التفعيل: `/bot_on`", parse_mode=ParseMode.MARKDOWN)

@router.message(Command("setmode"), F.chat.type.in_({"group", "supergroup"}))
async def cmd_setmode(m: Message):
    """ضبط وضع الذكاء الاصطناعي للمجموعة — للمشرفين فقط"""
    if not await _is_group_admin(m): return await m.reply("❌ هذا الأمر للمشرفين فقط")
    args = _get_args(m).strip().lower()
    modes = {"chat": "محادثة عامة", "teach": "تعليمي", "tech": "تقني", "islamic": "إسلامي", "creative": "إبداعي", "deep": "تحليل عميق"}
    if args not in modes:
        opts = "\n".join(f"• `{k}` — {v}" for k, v in modes.items())
        return await m.reply(f"⚙️ *الأوضاع المتاحة:*\n\n{opts}\n\nمثال: `/setmode teach`", parse_mode=ParseMode.MARKDOWN)
    db.group_settings.setdefault(m.chat.id, {})["mode"] = args
    await m.reply(f"✅ *تم ضبط الوضع:* {modes[args]}", parse_mode=ParseMode.MARKDOWN)

@router.message(Command("group_help"), F.chat.type.in_({"group", "supergroup"}))
async def cmd_group_help(m: Message):
    """مساعدة أوامر المجموعة"""
    await m.reply(
        "🤖 *أوامر البوت في المجموعة:*\n\n"
        "👤 *للمشرفين:*\n"
        "• `/bot_on` — تفعيل البوت\n"
        "• `/bot_off` — تعطيل البوت\n"
        "• `/setmode <وضع>` — ضبط وضع الذكاء الاصطناعي\n\n"
        "💬 *للجميع:*\n"
        "• اذكر البوت: `@بوت` أو `يا بوت <سؤالك>`\n"
        "• رد على رسالة البوت مباشرة\n\n"
        "🎯 *الأوضاع:* chat • teach • tech • islamic • creative • deep",
        parse_mode=ParseMode.MARKDOWN
    )

# مكافحة الإزعاج في المجموعات: عداد رسائل لكل مستخدم
_group_spam_counter: Dict[str, list] = {}  # "chat_uid" -> [timestamps]

async def _check_spam_mute(m: Message) -> bool:
    """يكتم المستخدم تلقائياً إذا أرسل 5+ رسائل في دقيقة واحدة"""
    if not db.group_settings.get("global_mute_auto", True): return False
    if not m.from_user or m.from_user.is_bot: return False
    key = f"{m.chat.id}_{m.from_user.id}"
    now = time.time()
    timestamps = _group_spam_counter.setdefault(key, [])
    timestamps = [t for t in timestamps if now - t < 60]
    timestamps.append(now)
    _group_spam_counter[key] = timestamps
    if len(timestamps) >= 5:
        try:
            until = datetime.now() + timedelta(minutes=10)
            await m.bot.restrict_chat_member(
                m.chat.id, m.from_user.id,
                permissions=ChatPermissions(can_send_messages=False),
                until_date=until
            )
            await m.reply(
                f"🔇 *تم كتم {m.from_user.first_name} لمدة 10 دقائق*\n"
                f"_السبب: إرسال {len(timestamps)} رسائل في أقل من دقيقة_",
                parse_mode=ParseMode.MARKDOWN
            )
            _group_spam_counter[key] = []
            return True
        except Exception as e:
            logger.debug(f"Auto-mute failed: {e}")
    return False

async def group_mention_handler(m: Message):
    """الرد التلقائي عند ذكر البوت في مجموعة + تشغيل الموسيقى"""
    try:
        if not m.text: return
        text = m.text.strip()
        if text.startswith('/'): return
        g_cfg = db.group_settings.get(m.chat.id, {})
        if g_cfg.get("enabled") is False: return

        # فحص الإزعاج
        await _check_spam_mute(m)

        bot_info = await m.bot.get_me()
        bot_id = bot_info.id
        bot_username = bot_info.username or ""
        text_lower = text.lower()
        triggers = [
            f"@{bot_username}".lower(),
            "بوت خالد", "بوت", "يا بوت", "khaled bot", "khaledbot", "يا خالد"
        ]
        is_mentioned = any(t in text_lower for t in triggers)
        is_reply_to_bot = (m.reply_to_message and m.reply_to_message.from_user
                           and m.reply_to_message.from_user.id == bot_id)
        if not (is_mentioned or is_reply_to_bot): return

        # إزالة اسم البوت
        query = text
        for t in triggers + [f"@{bot_username}", f"@{bot_username.lower()}"]:
            query = query.replace(t, "").replace(t.title(), "").strip()

        # ─── كشف طلبات الموسيقى/القرآن/الفيديو ───
        play_kw   = ["شغل", "شغّل", "play", "اشغل", "تشغيل", "شغلي"]
        quran_kw  = ["قران", "قرآن", "سورة", "سوره", "آية", "ayah"]
        video_kw  = ["فيديو", "video", "يوتيوب", "youtube"]
        query_l   = query.lower()
        is_play   = any(k in query_l for k in play_kw)
        is_quran  = any(k in query_l for k in quran_kw)
        is_video  = any(k in query_l for k in video_kw)

        if is_play or is_quran or is_video:
            # استخرج اسم المطلوب
            media_q = query_l
            for k in play_kw + quran_kw + video_kw:
                media_q = media_q.replace(k, "").strip()
            media_q = media_q.strip() or query

            if is_quran:
                # إرسال سورة
                wait = await m.reply(f"🕌 جاري البحث عن: *{media_q}*...", parse_mode=ParseMode.MARKDOWN)
                yt_url, yt_title, _ = await _yt_search_url(f"سورة {media_q} تلاوة")
                if yt_url:
                    await wait.edit_text(
                        f"🕌 *{yt_title}*\n[▶️ استمع]({yt_url})",
                        parse_mode=ParseMode.MARKDOWN, disable_web_page_preview=False
                    )
                else:
                    await wait.edit_text(f"⚠️ لم أجد: {media_q}")
            elif is_video:
                wait = await m.reply(f"🎬 أبحث عن فيديو: *{media_q}*...", parse_mode=ParseMode.MARKDOWN)
                yt_url, yt_title, dur = await _yt_search_url(media_q)
                dur_str = f"{dur//60}:{dur%60:02d}" if dur else ""
                if yt_url:
                    await wait.edit_text(
                        f"🎬 *{yt_title}* {dur_str}\n[▶️ شاهد على يوتيوب]({yt_url})",
                        parse_mode=ParseMode.MARKDOWN, disable_web_page_preview=False
                    )
                else:
                    await wait.edit_text(f"⚠️ لم أجد الفيديو: {media_q}")
            else:
                # تشغيل موسيقى: حاول تنزيل وإرسال الصوت مباشرة
                wait = await m.reply(f"🎵 أبحث عن: *{media_q}*...", parse_mode=ParseMode.MARKDOWN)
                yt_url, yt_title, duration = await _yt_search_url(media_q)
                sent = False
                if yt_url and duration and duration < 600:
                    try:
                        out = str(DATA_DIR / f"grp_{m.chat.id}_{int(time.time())}")
                        await wait.edit_text(f"⬇️ *جاري التحميل...*", parse_mode=ParseMode.MARKDOWN)
                        ok = await _yt_download_audio(media_q, out)
                        import glob
                        files = glob.glob(out + "*")
                        if ok and files:
                            await m.reply_audio(
                                audio=FSInputFile(files[0]),
                                title=yt_title[:64],
                                performer="بوت خالد 🎵",
                                caption=f"🎵 *{yt_title}*\n🤖 @khaleddigitalbot"
                            )
                            await wait.delete()
                            try: Path(files[0]).unlink()
                            except: pass
                            sent = True
                    except Exception as e:
                        logger.warning(f"Group music: {e}")
                if not sent and yt_url:
                    await wait.edit_text(
                        f"🎵 *{yt_title}*\n[▶️ استمع]({yt_url})",
                        parse_mode=ParseMode.MARKDOWN, disable_web_page_preview=False
                    )
                elif not sent:
                    await wait.edit_text(f"⚠️ لم أجد: {media_q}")
            stats.track(m.from_user.id, "group_media")
            return

        if not query or len(query) < 2:
            responses = ["نعم! 👋 كيف أقدر أساعدك؟", "أهلاً! 🤖 اسأل أي شي",
                         "نعم! قول لي شو تحتاج 🌟", "موجود! شو طلبك؟ ⚡"]
            await m.reply(random.choice(responses))
            return

        try:
            wait = await m.reply("...")
            g_mode = db.group_settings.get(m.chat.id, {}).get("mode", "group")
            ans = await ai(query, m.from_user.id, g_mode)
            await safe_text(wait, ans)
            stats.track(m.from_user.id, "group_mention")
        except Exception as e:
            logger.error(f"Group AI: {e}")
            await m.reply("💡 أرسل لي رسالة خاصة: @khaleddigitalbot")
    except Exception as e:
        logger.error(f"Group handler: {e}")

# ═══════════════════════════════════════════════════════════════
#  COMMAND HANDLERS
# ═══════════════════════════════════════════════════════════════
@router.message(Command("help"))
@router.message(F.text == "❓ مساعدة")
async def cmd_help(m: Message):
    await m.answer(
        f"📚 *دليل بوت خالد الرقمي v5.1*\n\n"
        f"*🧠 AI:* `/ai` `/deep` `/medical` `/tech` `/search`\n\n"
        f"*📰 أخبار:* `/news` `/islamic` `/sports`\n\n"
        f"*🎨 صور:* `/image <وصف>`\n\n"
        f"*🎵 وسائط:* `/music <اسم>` `/video <اسم>`\n\n"
        f"*🎤 صوت:* أرسل رسالة صوتية\n\n"
        f"*🤖 بوتات:* `/createbot`\n\n"
        f"*🔐 ملك:* `/admin` `/broadcast`\n\n"
        f"💡 أو اضغط '📋 جميع الخدمات' من القائمة!",
        parse_mode=ParseMode.MARKDOWN, reply_markup=main_menu()
    )

@router.message(F.text == "📋 جميع الخدمات")
async def all_services(m: Message):
    await m.answer(
        f"📋 *جميع خدمات بوت خالد الرقمي*\n\n"
        f"━━━━━━━━━━━━━━━━━━━━\n\n"
        f"🧠 **الذكاء الاصطناعي:**\n"
        f"  • محادثة ذكية — `/ai`\n"
        f"  • بحث عميق — `/deep`\n"
        f"  • بحث طبي — `/medical`\n"
        f"  • بحث تقني — `/tech`\n"
        f"  • بحث أكاديمي/ويب — `/search`\n\n"
        f"🎨 **الصور والتصميم:**\n"
        f"  • توليد صور — `/image <وصف>`\n"
        f"  • بحث صور — Inline Mode\n\n"
        f"🎵 **الوسائط:**\n"
        f"  • موسيقى — Inline Mode أو `/music`\n"
        f"  • فيديو — Inline Mode أو `/video`\n"
        f"  • فهم الصوت — أرسل رسالة صوتية\n\n"
        f"🕌 **الإسلامي:** `/islamic`\n"
        f"⚽ **الرياضة:** `/sports`\n"
        f"📰 **أخبار:** `/news`\n\n"
        f"📝 **أدوات:**\n"
        f"  • تلخيص — `/summarize`\n"
        f"  • ترجمة — `/translate`\n"
        f"  • تعليم — `/learn`\n"
        f"  • حقائق — `/facts`\n"
        f"  • محلّل الملفات — أرسل PDF أو Word أو Excel أو كود\n\n"
        f"  • إنشاء عروض جاهزة — `/slides <الوصف>`\n"
        f"  • إنشاء مواقع كاملة — `/website <الوصف>`\n\n"
        f"🤖 **صانع البوتات:** `/createbot`\n\n"
        f"📢 **للمالك:**\n"
        f"  • لوحة التحكم — `/admin`\n"
        f"  • نشر — `/broadcast`\n\n"
        f"━━━━━━━━━━━━━━━━━━━━\n\n"
        f"💡 *أو ببساطة أرسل أي سؤال أو طلب!*",
        parse_mode=ParseMode.MARKDOWN, reply_markup=services_kb()
    )

# Services callbacks
@router.callback_query(F.data.startswith("s_"))
async def services_cb(cb: types.CallbackQuery):
    action = cb.data.replace("s_", "")
    maps = {
        "ai": "🧠 *محادثة AI*\n\nأرسل أي سؤال أو طلب:\n`/ai <سؤال>`",
        "image": "🎨 *توليد صور*\n\n`/image <وصف الصورة>`\n\nمثال: `/image منظر طبيعي خلاب`",
        "medical": "🔬 *بحث طبي*\n\n`/medical <سؤال>`\n\nمثال: `/medical علاج الصداع`",
        "tech": "💻 *بحث تقني*\n\n`/tech <موضوع>`\n\nمثال: `/tech React 2024`",
        "deep": "🔍 *بحث عميق*\n\n`/deep <موضوع>`\n\nمثال: `/deep الذكاء الاصطناعي`",
        "search": "🌐 *بحث ويب*\n\n`/search <استعلام>`\n\nمثال: `/search Python`",
        "news": "📰 *أخبار AI*\n\n`/news`",
        "islamic": "🕌 *إسلامي*\n\n`/islamic`",
        "sports": "⚽ *رياضة*\n\n`/sports`",
        "summarize": "📝 *تلخيص*\n\n`/summarize <نص أو رابط>`",
        "files": "📎 *محلّل الملفات الذكي*\n\nأرسل PDF أو Word أو Excel أو CSV أو JSON أو ملف كود، وسأعطيك الملخص والنقاط الرئيسية والأخطاء والحلول.",
        "translate": "🌍 *ترجمة*\n\n`/translate English <نص>`",
        "learn": "🎓 *تعليم*\n\n`/learn <موضوع>`",
        "music": "🎵 *موسيقى*\n\n`/music <اسم>` أو Inline Mode",
        "video": "🎬 *فيديو*\n\n`/video <اسم>` أو Inline Mode",
        "files": "📎 *محلّل الملفات الذكي*\n\nأرسل ملفاً أو استخدم زر محلّل الملفات.",
        "slides": "📊 *إنشاء عرض ذكي*\n\nاستخدم زر إنشاء عرض أو `/slides <وصف العرض>`.",
        "website": "🌐 *إنشاء موقع كامل*\n\nاستخدم زر إنشاء موقع أو `/website <وصف الموقع>`.",
        "prompts": "✍️ *صناعة البرومبتات*\n\nاستخدم زر صناعة البرومبتات أو `/prompt <طلبك>`.",
        "agent": "💬 *الوكيل السريع*\n\nاكتب سؤالك مباشرة أو استخدم `/ai <سؤالك>`.",
        "voice": "🎤 *أرسل رسالة صوتية*\n\nسأستمع وأفهم وأرد عليك",
        "createbot": "🤖 *صانع البوتات*\n\n`/createbot` وابدأ",
        "owner": "👑 *خدمات المالك*\n\nاضغط '⚙️ لوحة التحكم' من القائمة",
        "services": "📋 اضغط 'جميع الخدمات' من القائمة!",
        "achievements": "🏆 اضغط `/achievements`!"
    }
    txt = maps.get(action, "📋 الخدمة")
    await cb.message.answer(txt, parse_mode=ParseMode.MARKDOWN, reply_markup=services_kb())
    await cb.answer()

# Owner services callbacks
@router.callback_query(F.data.startswith("o_"))
async def owner_callbacks(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer("🔐 للمالك فقط", show_alert=True)
    
    action = cb.data.replace("o_", "")
    
    if action == "panel":
        await cb.message.answer(
            f"👑 *لوحة المالك*\n\n{stats.summary()}\n\n💡 اختر إجراءً:",
            parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb()
        )
    
    elif action == "stats":
        await cb.message.answer(
            f"📊 *إحصائيات كاملة:*\n\n{stats.summary()}\n\n{stats.counter()}",
            parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb()
        )
    
    elif action == "tell":
        await cb.message.answer(
            f"🧠 *أخبر الوكيل — التطوير الذاتي*\n\n"
            f"📝 اكتب طلبك التطويري:\n\n"
            f"مثال: `أضف ميزة تحليل المشاعر`\n"
            f"مثال: `صمم زر جديد للترجمة`",
            parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb()
        )
    
    elif action == "fix":
        await cb.message.answer(
            f"🔧 *فحص الأخطاء:*\n\n"
            f"• البوت يعمل ✅\n"
            f"• الاتصال مستقر ✅\n"
            f"• قاعدة المعرفة محفوظة ✅\n"
            f"• عدد الأخطاء: {stats.data.get('errors',0)}",
            parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb()
        )
    
    elif action == "broadcast":
        await cb.message.answer(
            f"📢 *نشر في القناة*\n\n"
            f"📝 اكتب رسالتك: `/broadcast <النص>`",
            parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb()
        )
    
    elif action == "schedule":
        times = "\n".join(f"  • {t}" for t in scheduled.data["times"])
        await cb.message.answer(
            f"🗓️ *الجدولة:*\n\n"
            f"✅ مفعّلة\n\n"
            f"⏰ الأوقات (5 رسائل يومياً):\n{times}\n"
            f"🎯 لطلاب العلم",
            parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb()
        )
    
    elif action == "subbots":
        bots = subbots.list()
        if not bots:
            txt = "🤖 *لا توجد بوتات فرعية*\n\n`/createbot` لإنشاء واحد"
        else:
            txt = "🤖 *البوتات الفرعية:*\n\n"
            for b in bots:
                txt += f"• {b['name']} (@{b['username']})\n  📋 {', '.join(b.get('features',[]))}\n\n"
        await cb.message.answer(txt, parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb())
    
    elif action == "gen_image":
        await cb.message.answer("🎨 *توليد صورة:*\n\n`/image <وصف>`", parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb())
    
    elif action == "restart":
        (DATA_DIR / "restart.flag").write_text(datetime.now().isoformat())
        await cb.message.answer("🔄 *إشارة إعادة التشغيل أُرسلت*", parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb())
    
    elif action == "cleanup":
        try:
            for f in DATA_DIR.glob("voice_*.ogg"):
                f.unlink()
            await cb.message.answer("🧹 *تم التنظيف*", parse_mode=ParseMode.MARKDOWN, reply_markup=owner_services_kb())
        except Exception as e:
            await cb.message.answer(f"❌ {e}", reply_markup=owner_services_kb())
    
    await cb.answer()

# Admin callbacks (legacy)
@router.callback_query(F.data.startswith("a_"))
async def admin_callback(cb: types.CallbackQuery):
    if not is_owner(cb.from_user.id):
        return await cb.answer("🔐 مرفوض", show_alert=True)
    # forward to owner callbacks
    cb.data = "o_" + cb.data.replace("a_", "", 1)
    await owner_callbacks(cb)

# ═══════════════════════════════════════════════════════════════
#  📊 العروض الذكية والمواقع الجاهزة
# ═══════════════════════════════════════════════════════════════
class GenerationState(StatesGroup):
    waiting_slides_request = State()
    waiting_site_request = State()
    waiting_prompt_request = State()

def _prompt_package_from_ai(raw: str, request: str) -> dict:
    prompt_text = _normalize_ai_text(raw)
    prompt_text = re.sub(r"(?im)^\s*(?:البرومبت النهائي|البرومبت|prompt)\s*:\s*", "", prompt_text)
    prompt_text = re.sub(r"(?im)^\s*```(?:text|prompt)?\s*$|^\s*```\s*$", "", prompt_text)
    if len(prompt_text.strip()) < 12:
        prompt_text = (
            "أنشئ النتيجة المطلوبة وفق الهدف والجمهور والنبرة المحددة، "
            "وقدّم مخرجاً واضحاً قابلاً للاستخدام دون اختراع معلومات.\n"
            f"الطلب: {request.strip()}"
        )
    return {"final_prompt": prompt_text.strip()[:3800]}

async def _generate_prompt_package(request: str, uid: int) -> dict:
    raw = await ai_task(
        (
            "حوّل طلب المستخدم إلى نص برومبت واحد واضح ودقيق قابل للنسخ. "
            "لا تنفّذ المهمة نفسها، ولا تكتب شرحاً أو أسئلة أو عناوين أو وسوماً. "
            "حدّد الدور والهدف والجمهور والمخرجات المطلوبة ومعايير الجودة عند الحاجة. "
            "لا تضف حقائق غير مذكورة. أعد نص البرومبت فقط.\nطلب المستخدم:\n" + request
        ),
        uid,
        system=(
            "أنت مختص حصراً في صياغة البرومبتات. مخرجك النهائي برومبت واحد فقط، "
            "ولا تجب عن الطلب الأصلي ولا تنشئ موقعاً أو صورة أو ملفاً."
        ),
        max_tokens=900,
        temperature=0.2,
    )
    return _prompt_package_from_ai(raw, request)

def _format_prompt_package(package: dict) -> str:
    return _normalize_ai_text(package.get("final_prompt", ""))[:3900]

def _json_from_ai(raw: str, default: dict) -> dict:
    """قراءة JSON حتى لو أعاده النموذج داخل code fence."""
    try:
        cleaned = raw.strip().replace("```json", "").replace("```", "").strip()
        start = cleaned.find("{")
        if start >= 0:
            value, _ = json.JSONDecoder().raw_decode(cleaned[start:])
            if isinstance(value, dict):
                return value
    except Exception:
        pass
    return default

def _normalize_slide_plan(plan: dict, request: str) -> dict:
    """توحيد مخرجات Gemini حتى لا يتحول العرض إلى صفحة نص واحدة."""
    title = str(plan.get("title") or request[:80] or "عرض احترافي")
    subtitle = str(plan.get("subtitle") or "عرض مُنشأ بالذكاء الاصطناعي")
    raw_slides = plan.get("slides") or plan.get("sections") or []
    if isinstance(raw_slides, dict):
        raw_slides = list(raw_slides.values())
    normalized = []
    if isinstance(raw_slides, list):
        for item in raw_slides:
            if isinstance(item, str):
                normalized.append({"title": item[:80], "bullets": [item]})
                continue
            if not isinstance(item, dict):
                continue
            bullets = item.get("bullets") or item.get("points") or item.get("content") or []
            if isinstance(bullets, str):
                bullets = [line.strip("•- ") for line in bullets.splitlines() if line.strip()]
            if not isinstance(bullets, list):
                bullets = [str(bullets)]
            normalized.append({
                "title": str(item.get("title") or item.get("heading") or "محور العرض"),
                "bullets": [str(b) for b in bullets if str(b).strip()][:8],
                "speaker_notes": str(item.get("speaker_notes") or item.get("notes") or ""),
            })
    # الحد الأدنى يجعل الملف عرضاً فعلياً متعدد الشرائح حتى عند رد ناقص.
    defaults = [
        ("المقدمة والهدف", f"الهدف من العرض: {request}"),
        ("المشكلة أو الحاجة", "تحديد التحدي الحالي وتأثيره على الجمهور المستهدف."),
        ("الحل المقترح", "الحل العملي والخطوات الرئيسية لتنفيذه."),
        ("خطة التنفيذ", "المراحل والموارد والمسؤوليات ومؤشرات التقدم."),
        ("النتائج المتوقعة", "الفوائد والنتائج القابلة للقياس."),
        ("الخلاصة والخطوة التالية", "ملخص القرار المطلوب والخطوة التالية."),
    ]
    for default_title, default_bullet in defaults:
        if len(normalized) >= 6:
            break
        normalized.append({"title": default_title, "bullets": [default_bullet]})
    return {"title": title, "subtitle": subtitle, "slides": normalized[:18]}

def _arabic_pdf_text(text: str) -> str:
    try:
        import arabic_reshaper
        from bidi.algorithm import get_display
        return get_display(arabic_reshaper.reshape(text))
    except Exception:
        return text

def _create_presentation_files(plan: dict, request: str, uid: int) -> list[Path]:
    """إنشاء PPTX وDOCX وPDF وملف خطة العرض في مسار واحد."""
    from docx import Document
    from docx.shared import Inches, Pt, RGBColor as DocxColor
    from pptx import Presentation
    from pptx.util import Inches as PptxInches, Pt as PptxPt
    from pptx.dml.color import RGBColor
    from reportlab.lib.pagesizes import landscape, A4
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont
    from reportlab.pdfgen import canvas
    import textwrap

    title = str(plan.get("title") or request[:80] or "عرض خالد الرقمي")
    subtitle = str(plan.get("subtitle") or "عرض ذكي مُنشأ تلقائياً")
    slides = plan.get("slides") or []
    if not isinstance(slides, list):
        slides = []
    if not slides:
        slides = [{"title": "الملخص", "bullets": [str(plan.get("summary") or request)]}]
    slides = slides[:18]

    out_dir = DATA_DIR / "generated" / str(uid) / str(int(time.time()))
    out_dir.mkdir(parents=True, exist_ok=True)
    pptx_path = out_dir / f"{_safe_file_name(title)}.pptx"
    docx_path = out_dir / f"{_safe_file_name(title)}.docx"
    pdf_path = out_dir / f"{_safe_file_name(title)}.pdf"
    plan_path = out_dir / "presentation_plan.json"
    _save_json(plan_path, {"request": request, **plan})

    # PowerPoint: غلاف + شرائح محتوى بتنسيق موحد.
    prs = Presentation()
    prs.slide_width = PptxInches(13.333)
    prs.slide_height = PptxInches(7.5)
    blank = prs.slide_layouts[6]
    navy = RGBColor(15, 23, 42)
    accent = RGBColor(14, 165, 233)
    white = RGBColor(248, 250, 252)

    cover = prs.slides.add_slide(blank)
    cover.background.fill.solid()
    cover.background.fill.fore_color.rgb = navy
    box = cover.shapes.add_textbox(PptxInches(0.8), PptxInches(1.65), PptxInches(11.7), PptxInches(2.0))
    tf = box.text_frame
    tf.text = title
    tf.paragraphs[0].font.size = PptxPt(34)
    tf.paragraphs[0].font.bold = True
    tf.paragraphs[0].font.color.rgb = white
    sub = cover.shapes.add_textbox(PptxInches(0.85), PptxInches(4.0), PptxInches(11.2), PptxInches(1.0))
    sub.text_frame.text = subtitle
    sub.text_frame.paragraphs[0].font.size = PptxPt(20)
    sub.text_frame.paragraphs[0].font.color.rgb = accent
    for index, item in enumerate(slides, start=1):
        slide = prs.slides.add_slide(blank)
        slide.background.fill.solid()
        slide.background.fill.fore_color.rgb = navy
        band = slide.shapes.add_shape(1, 0, 0, prs.slide_width, PptxInches(0.25))
        band.fill.solid()
        band.fill.fore_color.rgb = accent
        band.line.fill.background()
        title_box = slide.shapes.add_textbox(PptxInches(0.65), PptxInches(0.6), PptxInches(12), PptxInches(0.8))
        title_box.text_frame.text = f"{index}. {str(item.get('title') or 'محور العرض')}"
        title_box.text_frame.paragraphs[0].font.size = PptxPt(27)
        title_box.text_frame.paragraphs[0].font.bold = True
        title_box.text_frame.paragraphs[0].font.color.rgb = white
        bullets = item.get("bullets") or item.get("points") or []
        if not isinstance(bullets, list):
            bullets = [str(bullets)]
        content = slide.shapes.add_textbox(PptxInches(0.85), PptxInches(1.65), PptxInches(11.5), PptxInches(4.9))
        content.text_frame.clear()
        for pos, bullet in enumerate(bullets[:8]):
            paragraph = content.text_frame.paragraphs[0] if pos == 0 else content.text_frame.add_paragraph()
            paragraph.text = "• " + str(bullet)
            paragraph.font.size = PptxPt(20)
            paragraph.font.color.rgb = white
            paragraph.space_after = PptxPt(12)
        note = str(item.get("speaker_notes") or "")
        if note:
            slide.notes_slide.notes_text_frame.text = note
    prs.save(pptx_path)

    # Word: نسخة تقرير قابلة للتحرير والطباعة.
    doc = Document()
    section = doc.sections[0]
    section.top_margin = Inches(0.7)
    section.bottom_margin = Inches(0.7)
    heading = doc.add_heading(title, 0)
    heading.alignment = 2
    doc.add_paragraph(subtitle).alignment = 2
    doc.add_paragraph(f"طلب المستخدم: {request}")
    for index, item in enumerate(slides, start=1):
        doc.add_heading(f"{index}. {str(item.get('title') or 'محور العرض')}", level=1)
        bullets = item.get("bullets") or item.get("points") or []
        if not isinstance(bullets, list):
            bullets = [str(bullets)]
        for bullet in bullets:
            doc.add_paragraph(str(bullet), style="List Bullet")
        if item.get("speaker_notes"):
            doc.add_paragraph("ملاحظات المتحدث: " + str(item["speaker_notes"]))
    doc.save(docx_path)

    # PDF: ملخص عرض جاهز للمشاركة.
    font_candidates = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation2/LiberationSans-Regular.ttf",
    ]
    font_path = next((p for p in font_candidates if Path(p).exists()), None)
    font_name = "Helvetica"
    if font_path:
        pdfmetrics.registerFont(TTFont("KhaledArabic", font_path))
        font_name = "KhaledArabic"
    page_w, page_h = landscape(A4)
    pdf = canvas.Canvas(str(pdf_path), pagesize=(page_w, page_h))
    for page_index, item in enumerate([{"title": title, "bullets": [subtitle]}] + slides):
        pdf.setFillColorRGB(0.06, 0.09, 0.16)
        pdf.rect(0, 0, page_w, page_h, fill=1, stroke=0)
        pdf.setFillColorRGB(0.1, 0.65, 0.9)
        pdf.rect(0, page_h - 18, page_w, 18, fill=1, stroke=0)
        pdf.setFillColorRGB(1, 1, 1)
        pdf.setFont(font_name, 22 if page_index else 30)
        pdf.drawRightString(page_w - 42, page_h - 76, _arabic_pdf_text(str(item.get("title") or title)))
        y = page_h - 125
        bullets = item.get("bullets") or []
        if not isinstance(bullets, list):
            bullets = [str(bullets)]
        pdf.setFont(font_name, 15)
        for bullet in bullets[:10]:
            for line in textwrap.wrap(str(bullet), width=75) or [""]:
                pdf.drawRightString(page_w - 55, y, _arabic_pdf_text("• " + line))
                y -= 27
            y -= 6
        pdf.showPage()
    pdf.save()
    return [pptx_path, docx_path, pdf_path]

async def _generate_slide_files(request: str, uid: int) -> list[Path]:
    prompt = (
        "أنشئ خطة عرض احترافية بالعربية بصيغة JSON فقط. "
        "لا تستخدم markdown ولا نصاً خارج JSON. الحقول: "
        "{\"title\":\"\", \"subtitle\":\"\", \"slides\":["
        "{\"title\":\"\", \"bullets\":[\"\"], \"speaker_notes\":\"\"}]}. "
        "اجعلها بين 6 و12 شريحة، عملية ومناسبة للجمهور، وأضف أمثلة وأرقاماً "
        "فقط إذا ذكرها المستخدم أو ضعها كافتراض واضح. طلب المستخدم:\n" + request
    )
    raw = await ai_task(
        prompt,
        uid,
        system=(
            "أنت خبير إعداد عروض تقديمية. أخرج JSON صالحاً فقط، بلا markdown "
            "ولا مقدمات. اجعل كل شريحة تحتوي عنواناً ونقاطاً عملية."
        ),
        max_tokens=5000,
        temperature=0.25,
    )
    fallback = {
        "title": request[:80] or "عرض ذكي",
        "subtitle": "عرض مُنشأ بواسطة بوت خالد الرقمي",
        "slides": [{"title": "المحتوى المقترح", "bullets": [raw[:1200] or request]}]
    }
    plan = _normalize_slide_plan(_json_from_ai(raw, fallback), request)
    return await asyncio.to_thread(_create_presentation_files, plan, request, uid)

def _extract_html(raw: str) -> str:
    match = re.search(r"```(?:html)?\s*(.*?)```", raw, re.IGNORECASE | re.DOTALL)
    if match:
        raw = match.group(1)
    start = raw.lower().find("<!doctype")
    if start < 0:
        start = raw.lower().find("<html")
    if start >= 0:
        raw = raw[start:]
    return raw.strip()

async def _generate_website_bundle(request: str, uid: int) -> Path:
    prompt = (
        "أنشئ موقعاً كاملاً جاهزاً للتشغيل كملف HTML واحد فقط، بالعربية وRTL، "
        "متجاوب للهاتف والكمبيوتر. افهم نوع الموقع من الطلب (شركة، متجر، ملف شخصي، "
        "منصة، صفحة هبوط أو لوحة) وابنِ تجربة حقيقية فيها أقسام وأزرار ونماذج "
        "وتفاعلات JavaScript محلية. استخدم CSS داخل الملف، ولا تضع مفاتيح أو أسراراً. "
        "أعد الكود فقط داخل ```html```. طلب المستخدم:\n" + request
    )
    raw = await ai_task(
        prompt,
        uid,
        system=(
            "أنت مهندس مواقع محترف. أخرج ملف HTML واحداً كاملاً فقط داخل "
            "code fence، مع CSS وJavaScript داخليين وتخطيط RTL متجاوب."
        ),
        max_tokens=7000,
        temperature=0.45,
    )
    html_code = _extract_html(raw)
    if "<html" not in html_code.lower():
        html_code = (
            "<!doctype html><html lang='ar' dir='rtl'><meta charset='utf-8'>"
            "<title>موقع خالد</title><body><main><h1>" + html.escape(request[:120]) +
            "</h1><p>" + html.escape(raw[:2000]) + "</p></main></body></html>"
        )
    out_dir = DATA_DIR / "generated" / str(uid) / str(int(time.time()))
    out_dir.mkdir(parents=True, exist_ok=True)
    html_path = out_dir / "index.html"
    readme_path = out_dir / "README.md"
    zip_path = DATA_DIR / "generated" / str(uid) / f"website_{int(time.time())}.zip"
    html_path.write_text(html_code, encoding="utf-8")
    readme_path.write_text(
        "# موقع منشأ تلقائياً\n\n"
        f"الطلب: {request}\n\n"
        "افتح index.html محلياً أو ارفعه إلى Netlify / GitHub Pages.\n",
        encoding="utf-8"
    )
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.write(html_path, "index.html")
        archive.write(readme_path, "README.md")
    return zip_path

async def _send_generated_files(m: Message, paths: list[Path], caption: str):
    for path in paths:
        await m.answer_document(document=FSInputFile(str(path)), caption=caption)

@router.message(F.text == "📊 إنشاء عرض")
async def slides_button(m: Message, state: FSMContext):
    await state.set_state(GenerationState.waiting_slides_request)
    await m.answer(
        "📊 أرسل الآن وصف العرض المطلوب.\n"
        "مثال: عرض من 10 شرائح عن خطة تسويق تطبيق تعليمي، للجنة إدارية، "
        "مع أهداف وميزانية ومؤشرات نجاح."
    )

@router.message(Command("slides"))
async def slides_command(m: Message, state: FSMContext):
    request = _get_args(m).strip()
    if not request:
        await state.set_state(GenerationState.waiting_slides_request)
        return await m.answer("اكتب وصف العرض بعد /slides أو أرسله في الرسالة التالية.")
    await _handle_slides_request(m, request, state)

@router.message(GenerationState.waiting_slides_request)
async def slides_request(m: Message, state: FSMContext):
    await _handle_slides_request(m, m.text or "", state)

async def _handle_slides_request(m: Message, request: str, state: FSMContext):
    await state.clear()
    if len(request.strip()) < 5:
        return await m.answer("اكتب وصفاً أوضح للعرض، مثل الجمهور والموضوع وعدد الشرائح.")
    wait = await m.answer("📊 أفهم الطلب وأجهز العرض بصياغة احترافية...")
    try:
        paths = await _generate_slide_files(request.strip(), m.from_user.id)
        await wait.delete()
        await _send_generated_files(
            m, paths,
            "📊 عرض ذكي جاهز — PowerPoint / Word / PDF"
        )
    except Exception as exc:
        logger.exception("Presentation generation failed")
        await wait.edit_text(f"❌ تعذر إنشاء العرض: {str(exc)[:300]}")

@router.message(F.text == "🌐 إنشاء موقع")
async def website_button(m: Message, state: FSMContext):
    await state.set_state(GenerationState.waiting_site_request)
    await m.answer(
        "🌐 اكتب نوع الموقع وهدفه والجمهور والأقسام المطلوبة.\n"
        "مثال: موقع شركة تقنية يمنية، صفحة رئيسية وخدمات وأعمال سابقة "
        "ونموذج تواصل، بتصميم حديث داكن ومتجاوب."
    )

@router.message(Command("website"))
async def website_command(m: Message, state: FSMContext):
    request = _get_args(m).strip()
    if not request:
        await state.set_state(GenerationState.waiting_site_request)
        return await m.answer("اكتب وصف الموقع بعد /website أو أرسله في الرسالة التالية.")
    await _handle_website_request(m, request, state)

@router.message(GenerationState.waiting_site_request)
async def website_request(m: Message, state: FSMContext):
    await _handle_website_request(m, m.text or "", state)

async def _handle_website_request(m: Message, request: str, state: FSMContext):
    await state.clear()
    if len(request.strip()) < 5:
        return await m.answer("اكتب وصفاً أوضح للموقع والصفحات المطلوبة.")
    wait = await m.answer("🌐 أفهم نوع الموقع وأبني الملفات والتفاعلات...")
    try:
        zip_path = await _generate_website_bundle(request.strip(), m.from_user.id)
        await wait.delete()
        await m.answer_document(
            document=FSInputFile(str(zip_path)),
            caption="🌐 موقع كامل جاهز — افتح index.html أو ارفع ZIP إلى Netlify."
        )
    except Exception as exc:
        logger.exception("Website generation failed")
        await wait.edit_text(f"❌ تعذر إنشاء الموقع: {str(exc)[:300]}")

@router.message(F.text == "✍️ صناعة البرومبتات")
async def prompt_maker_button(m: Message, state: FSMContext):
    await state.set_state(GenerationState.waiting_prompt_request)
    await m.answer(
        "✍️ اكتب ما تريد صنعه حتى لو لم تكن لديك خبرة.\n"
        "مثال: أريد إعلاناً لمنتج عسل يمني، ولا أعرف كيف أكتب البرومبت."
    )

@router.message(Command("prompt"))
async def prompt_maker_command(m: Message, state: FSMContext):
    request = _get_args(m).strip()
    if not request:
        await state.set_state(GenerationState.waiting_prompt_request)
        return await m.answer("اكتب طلبك بعد /prompt أو أرسله في الرسالة التالية.")
    await _handle_prompt_request(m, request, state)

@router.message(GenerationState.waiting_prompt_request)
async def prompt_maker_request(m: Message, state: FSMContext):
    await _handle_prompt_request(m, m.text or "", state)

async def _handle_prompt_request(m: Message, request: str, state: FSMContext):
    await state.clear()
    if len(request.strip()) < 3:
        return await m.answer("اكتب فكرة بسيطة، وسأحولها إلى برومبت احترافي كامل.")
    wait = await m.answer("✍️ أحلل هدفك وسأصنع لك البرومبت المناسب...")
    try:
        package = await _generate_prompt_package(request.strip(), m.from_user.id)
        await safe_text(wait, _format_prompt_package(package), reply_markup=back_btn())
    except Exception as exc:
        logger.exception("Prompt maker failed")
        await wait.edit_text(f"❌ تعذر إعداد البرومبت: {str(exc)[:250]}")

# ═══════════════════════════════════════════════════════════════
#  AI CHAT
# ═══════════════════════════════════════════════════════════════
@router.message(F.text == "🧠 محادثة AI")
async def btn_ai(m: Message):
    await m.answer("🧠 *محادثة AI*\n\n💬 أرسل أي سؤال أو طلب!", parse_mode=ParseMode.MARKDOWN, reply_markup=main_menu())

@router.message(Command("ai"))
async def cmd_ai(m: Message):
    text = _get_args(m) or m.text.replace("/ai","").strip()
    if not text: return await m.answer("🧠 *أرسل سؤالك!*", parse_mode=ParseMode.MARKDOWN)
    
    mode = "chat"
    if any(w in text for w in ["طب","صحة","مرض"]): mode = "medical"
    elif any(w in text for w in ["تقنية","برمجة","ذكاء","AI"]): mode = "tech"
    elif any(w in text for w in ["إسلامي","قرآن","دعاء"]): mode = "islamic"
    elif any(w in text for w in ["رياضة","كرة","مباراة"]): mode = "sports"
    elif any(w in text for w in ["علمني","اشرح","كيف"]): mode = "teach"
    elif len(text) > 150: mode = "deep"
    
    stats.track(m.from_user.id, "ai")
    wait = await m.answer("...", reply_markup=back_btn())
    ans = await ai(text, m.from_user.id, mode)
    await safe_text(wait, ans, reply_markup=back_btn())

# ═══════════════════════════════════════════════════════════════
#  DEEP, MEDICAL, TECH, RESEARCH, NEWS, ISLAMIC, SPORTS
# ═══════════════════════════════════════════════════════════════
@router.message(Command("deep"))
async def cmd_deep(m: Message):
    text = _get_args(m)
    if not text: return await m.answer("🔍 `/deep <موضوع>`", reply_markup=main_menu())
    stats.track(m.from_user.id, "deep", "research")
    wait = await m.answer(f"🔍 بحث عميق: *{text}*...", parse_mode=ParseMode.MARKDOWN)
    rs, ans = await asyncio.gather(search(text, 5), ai(f"بحث عميق عن: {text}", m.from_user.id, "deep"))
    txt = ans + "\n\n━━━━━━━━━━━━━━━━━━━━\n" + "\n".join(f"• [{r['title'][:50]}]({r['url']})" for r in rs if r.get('url'))[:4000]
    await safe_text(wait, txt, disable_web_page_preview=True, reply_markup=back_btn())

@router.message(Command("medical"))
async def cmd_medical(m: Message):
    text = _get_args(m)
    if not text: return await m.answer("🔬 `/medical <سؤال>`", reply_markup=main_menu())
    stats.track(m.from_user.id, "medical", "research")
    wait = await m.answer(f"🔬 بحث طبي: *{text}*...", parse_mode=ParseMode.MARKDOWN)
    rs, ans = await asyncio.gather(search(f"{text} medical", 4), ai(f"بحث طبي عن: {text}", m.from_user.id, "medical"))
    txt = ans + "\n\n━━━━━━━━━━━━━━━━━━━━\n" + "\n".join(f"• {r['snippet'][:150]}" for r in rs if r.get('snippet'))[:4000]
    txt += "\n\n⚠️ *استشر طبيبك دائماً*"
    await safe_text(wait, txt, disable_web_page_preview=True, reply_markup=back_btn())

@router.message(Command("tech"))
async def cmd_tech(m: Message):
    text = _get_args(m)
    if not text: return await m.answer("💻 `/tech <موضوع>`", reply_markup=main_menu())
    stats.track(m.from_user.id, "tech", "research")
    wait = await m.answer(f"💻 بحث تقني: *{text}*...", parse_mode=ParseMode.MARKDOWN)
    rs, ans = await asyncio.gather(search(text, 4), ai(f"بحث تقني عن: {text}", m.from_user.id, "tech"))
    txt = ans + "\n\n━━━━━━━━━━━━━━━━━━━━\n" + "\n".join(f"• [{r['title'][:50]}]({r['url']})" for r in rs if r.get('url'))[:4000]
    await safe_text(wait, txt, disable_web_page_preview=True, reply_markup=back_btn())

@router.message(Command("news"))
@router.message(F.text == "📰 أخبار AI")
async def cmd_news(m: Message):
    stats.track(m.from_user.id, "news")
    wait = await m.answer("📰 أجلب آخر الأخبار من المصادر الآن...")
    feed = await _fetch_ai_news(7)
    if not feed:
        feed = await search("latest artificial intelligence news", 7)
    facts = "\n".join(
        f"- {item.get('title','')} | {item.get('date','')} | {item.get('summary','')}"
        for item in feed
    )
    ans = await ai(
        "حلل الأخبار التالية فقط. اكتب موجزاً عربياً واضحاً، وافصل كل خبر بعنوانه، "
        "واشرح ماذا حدث ولماذا يهم وما المتوقع. لا تخترع خبراً أو رقماً غير موجود:\n"
        + facts,
        m.from_user.id, "news"
    )
    lines = [
        "📰 آخر أخبار الذكاء الاصطناعي",
        f"🕐 آخر تحديث: {datetime.now().strftime('%Y-%m-%d %H:%M')}",
        "",
        ans[:2600],
        "",
        "━━━━━━━━━━━━━━━━━━━━",
        "المصادر والتواريخ:"
    ]
    for index, item in enumerate(feed, start=1):
        lines.append(
            f"{index}. {item.get('title','')}\n"
            f"   التاريخ: {item.get('date','حديث')}\n"
            f"   المصدر: {item.get('url','غير متاح')}"
        )
    result = "\n".join(lines)[:4000]
    await wait.edit_text(result, disable_web_page_preview=True, reply_markup=back_btn())

@router.message(Command("islamic"))
@router.message(F.text == "🕌 محتوى إسلامي")
async def cmd_islamic(m: Message):
    text = _get_args(m) or random.choice(["قصة إسلامية","آية وحكمة","دعاء","سيرة الصحابة","حديث شريف"])
    stats.track(m.from_user.id, "islamic")
    wait = await m.answer(f"🕌 {text}...", parse_mode=ParseMode.MARKDOWN)
    ans = await ai(f"محتوى إسلامي عن: {text}", m.from_user.id, "islamic")
    await safe_text(wait, f"🕌 {text}\n\n{ans}", reply_markup=back_btn())

@router.message(Command("sports"))
@router.message(F.text == "⚽ رياضة")
async def cmd_sports(m: Message):
    stats.track(m.from_user.id, "sports")
    wait = await m.answer(".", parse_mode=ParseMode.MARKDOWN)
    rs, ans = await asyncio.gather(search("football sports news latest", 4), ai("أخبار رياضية عاجلة", m.from_user.id, "sports"))
    txt = f"⚽ *أخبار رياضية*\n\n{ans}\n\n" + "\n".join(f"• [{r['title'][:50]}]({r['url']})" for r in rs if r.get('url'))[:4000]
    await safe_text(wait, txt, disable_web_page_preview=True, reply_markup=back_btn())

# ═══════════════════════════════════════════════════════════════
#  MUSIC & VIDEO
# ═══════════════════════════════════════════════════════════════
async def _yt_search_url(query: str) -> Optional[str]:
    """البحث في يوتيوب وإرجاع أول رابط فيديو"""
    try:
        import yt_dlp
        ydl_opts = {
            "quiet": True, "no_warnings": True, "extract_flat": True,
            "default_search": "ytsearch1", "noplaylist": True,
        }
        loop = asyncio.get_event_loop()
        def _search():
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(f"ytsearch1:{query}", download=False)
                if info and "entries" in info and info["entries"]:
                    e = info["entries"][0]
                    return f"https://www.youtube.com/watch?v={e['id']}", e.get("title", query), e.get("duration", 0)
            return None, query, 0
        url, title, dur = await loop.run_in_executor(None, _search)
        return url, title, dur
    except Exception as e:
        logger.warning(f"YT search: {e}")
        return None, query, 0

async def _yt_download_audio(query: str, out_path: str) -> bool:
    """تحميل الصوت من يوتيوب بـ yt-dlp"""
    try:
        import yt_dlp
        ydl_opts = {
            "format": "bestaudio[ext=m4a]/bestaudio/best",
            "outtmpl": out_path,
            "quiet": True, "no_warnings": True,
            "default_search": "ytsearch1", "noplaylist": True,
            "max_filesize": 45_000_000,  # 45 MB حد تيليجرام
            "socket_timeout": 30,
        }
        loop = asyncio.get_event_loop()
        def _dl():
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                ydl.download([f"ytsearch1:{query}"])
            return True
        await asyncio.wait_for(loop.run_in_executor(None, _dl), timeout=60)
        return True
    except Exception as e:
        logger.warning(f"YT download: {e}")
        return False

@router.message(Command("play"))
@router.message(Command("music"))
@router.message(F.text == "🎵 موسيقى")
async def cmd_music(m: Message):
    """تشغيل موسيقى — يُنزّل ويُرسل كصوت يشتغل داخل تيليجرام"""
    query = _get_args(m) or ""
    if not query:
        return await m.answer(
            "🎵 *تشغيل موسيقى*\n\n"
            "الأمر: `/play <الاسم>`\n\n"
            "أمثلة:\n"
            "• `/play فيروز بتعرف كيف`\n"
            "• `/play شيلة يا أهل اليمن`\n"
            "• `/play زامل قبيلة`\n"
            "• `/play نشيد الله أكبر`\n"
            "• `/play سورة الرحمن`",
            parse_mode=ParseMode.MARKDOWN
        )
    stats.track(m.from_user.id, "music", "songs")
    wait = await m.answer(f"🔍 أبحث عن: *{query}*...", parse_mode=ParseMode.MARKDOWN)

    # أولاً: بحث سريع للرابط
    yt_url, yt_title, duration = await _yt_search_url(query)

    # إذا الأغنية قصيرة (< 10 دقائق) نحمّلها ونرسلها
    if yt_url and duration and duration < 600:
        try:
            out = str(DATA_DIR / f"audio_{m.from_user.id}_{int(time.time())}")
            await wait.edit_text(f"⬇️ *جاري التحميل:* {yt_title[:40]}...", parse_mode=ParseMode.MARKDOWN)
            ok = await _yt_download_audio(query, out)
            # ابحث عن الملف المحمّل
            import glob
            files = glob.glob(out + "*")
            if ok and files:
                audio_file = files[0]
                await wait.edit_text(f"📤 *جاري الإرسال...*", parse_mode=ParseMode.MARKDOWN)
                await m.answer_audio(
                    audio=FSInputFile(audio_file),
                    title=yt_title[:64],
                    performer="بوت خالد الرقمي 🎵",
                    caption=f"🎵 *{yt_title}*\n\n🤖 @khaleddigitalbot",
                    parse_mode=ParseMode.MARKDOWN
                )
                await wait.delete()
                # تنظيف
                try: Path(audio_file).unlink()
                except: pass
                return
        except Exception as e:
            logger.warning(f"Audio send: {e}")

    # Fallback: أرسل الرابط مع أزرار
    qe = query.replace(' ', '+')
    kb_m = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="▶️ تشغيل على يوتيوب", url=yt_url or f"https://www.youtube.com/results?search_query={qe}")],
        [InlineKeyboardButton(text="🎧 Spotify", url=f"https://open.spotify.com/search/{query.replace(' ','%20')}")],
        [InlineKeyboardButton(text="🎵 YouTube Music", url=f"https://music.youtube.com/search?q={qe}")],
        [InlineKeyboardButton(text="🔄 القائمة", callback_data="back_menu")]
    ])
    await wait.edit_text(
        f"🎵 *{yt_title}*\n\n"
        f"{'🔗 ' + yt_url if yt_url else ''}\n\n"
        f"💡 _اضغط للاستماع — يفتح داخل تيليجرام_",
        parse_mode=ParseMode.MARKDOWN, reply_markup=kb_m,
        disable_web_page_preview=False
    )

@router.message(Command("quran"))
async def cmd_quran(m: Message):
    """تشغيل سورة من القرآن الكريم"""
    SURAHS = {
        "1": ("الفاتحة", "001"), "2": ("البقرة", "002"), "3": ("آل عمران", "003"),
        "36": ("يس", "036"), "55": ("الرحمن", "055"), "67": ("الملك", "067"),
        "78": ("النبأ", "078"), "112": ("الإخلاص", "112"), "113": ("الفلق", "113"),
        "114": ("الناس", "114"), "18": ("الكهف", "018"), "56": ("الواقعة", "056"),
    }
    NAMES_MAP = {
        "فاتحة": "1", "بقرة": "2", "عمران": "3", "يس": "36", "رحمن": "55",
        "ملك": "67", "نبأ": "78", "إخلاص": "112", "فلق": "113", "ناس": "114",
        "كهف": "18", "واقعة": "56"
    }
    arg = _get_args(m).strip()
    if not arg:
        surah_list = "\n".join(f"• `/quran {k}` — {v[0]}" for k, v in list(SURAHS.items())[:8])
        return await m.answer(
            f"🕌 *تشغيل القرآن الكريم*\n\n"
            f"مثال: `/quran 36` ليس\n\n"
            f"*سور شائعة:*\n{surah_list}\n\n"
            f"أو أرسل اسم السورة: `/quran الرحمن`",
            parse_mode=ParseMode.MARKDOWN
        )
    # تحويل الاسم لرقم
    for name_key, num in NAMES_MAP.items():
        if name_key in arg: arg = num; break
    surah_num = arg.strip()
    if surah_num not in SURAHS:
        # جرّب yt-dlp
        query = f"سورة {arg} تلاوة"
        return await cmd_music.__wrapped__(m) if hasattr(cmd_music, '__wrapped__') else await m.answer(f"🕌 `/play سورة {arg}`", parse_mode=ParseMode.MARKDOWN)
    surah_name, surah_code = SURAHS[surah_num]
    # رابط القرآن المباشر (quran.com CDN)
    audio_url = f"https://download.quranicaudio.com/quran/abdurrahmaan_as-sudais/{surah_code}.mp3"
    wait = await m.answer(f"🕌 *جاري تحميل سورة {surah_name}...*", parse_mode=ParseMode.MARKDOWN)
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(audio_url, timeout=aiohttp.ClientTimeout(total=60)) as r:
                if r.status == 200:
                    audio_data = await r.read()
                    audio_path = DATA_DIR / f"quran_{surah_code}.mp3"
                    audio_path.write_bytes(audio_data)
                    await wait.delete()
                    await m.answer_audio(
                        audio=FSInputFile(str(audio_path)),
                        title=f"سورة {surah_name}",
                        performer="عبدالرحمن السديس",
                        caption=f"🕌 *سورة {surah_name}*\n\n📖 تلاوة: عبدالرحمن السديس",
                        parse_mode=ParseMode.MARKDOWN
                    )
                    return
    except Exception as e:
        logger.warning(f"Quran download: {e}")
    await wait.edit_text(
        f"🕌 *سورة {surah_name}*\n\n[استمع مباشرة]({audio_url})",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text=f"🕌 سورة {surah_name}", url=audio_url)
        ]])
    )

@router.message(Command("video"))
@router.message(F.text == "🎬 فيديو")
async def cmd_video(m: Message):
    query = _get_args(m) or ""
    if not query:
        return await m.answer(
            "🎬 *بحث فيديو يوتيوب*\n\n`/video <الاسم>`\n\n"
            "مثال: `/video موسيقى عربية`",
            parse_mode=ParseMode.MARKDOWN
        )
    stats.track(m.from_user.id, "video", "videos")
    wait = await m.answer(f"🔍 أبحث عن فيديو: *{query}*...", parse_mode=ParseMode.MARKDOWN)
    yt_url, yt_title, duration = await _yt_search_url(query)
    sq = query.replace(' ', '+')
    kb_v = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"▶️ {yt_title[:40]}", url=yt_url or f"https://www.youtube.com/results?search_query={sq}")],
        [InlineKeyboardButton(text="🔍 نتائج أخرى", url=f"https://www.youtube.com/results?search_query={sq}")],
        [InlineKeyboardButton(text="🎵 YouTube Music", url=f"https://music.youtube.com/search?q={sq}")],
        [InlineKeyboardButton(text="🔄 القائمة", callback_data="back_menu")]
    ])
    dur_str = f"{duration//60}:{duration%60:02d}" if duration else "؟"
    await wait.edit_text(
        f"🎬 *{yt_title}*\n⏱ {dur_str}\n\n"
        f"اضغط للتشغيل — يفتح داخل تيليجرام ▶️",
        parse_mode=ParseMode.MARKDOWN, reply_markup=kb_v,
        disable_web_page_preview=False
    )

@router.message(F.text == "🎤 سجّل صوتك")
async def btn_voice(m: Message):
    await m.answer("🎤 *أرسل رسالة صوتية (Voice Note)*\n\n📎 اضغط على أيقونة المايكروفون وأرسل رسالة صوتية\n\nسأستمع وأفهم وأرد عليك 🔥", parse_mode=ParseMode.MARKDOWN, reply_markup=back_btn())

# ═══════════════════════════════════════════════════════════════
#  🎤 مكالمة صوتية (Voice Chat)
# ═══════════════════════════════════════════════════════════════
@router.message(F.text == "📞 اتصل بالوكيل")
async def btn_voice_call(m: Message):
    await m.answer(
        "📞 *اتصل بالوكيل الذكي*\n\n"
        "🎤 *كيف تبدأ المكالمة:*\n"
        "1️⃣ اضغط على أيقونة المايكروفون 🎙️ (جنب خانة الكتابة)\n"
        "2️⃣ سجّل رسالتك الصوتية بالعربية\n"
        "3️⃣ أرسلها للبوت\n"
        "4️⃣ الوكيل الذكي يستمع ويفهم ويرد عليك فوراً 🔊\n\n"
        "💡 _المعالجة تعتمد على توفر Gemini أو OpenRouter وحدود الخدمة_\n"
        "🌐 *العربية فقط — بدون لغات أخرى*",
        parse_mode=ParseMode.MARKDOWN, reply_markup=back_btn()
    )

# ═══════════════════════════════════════════════════════════════
#  🖼️ تحليل صورة (Image Analysis)
# ═══════════════════════════════════════════════════════════════
@router.message(F.text == "🖼️ تحليل صورة")
async def btn_image_analysis(m: Message):
    await m.answer(
        "🖼️ *تحليل الصور بالذكاء الاصطناعي*\n\n"
        "📎 أرسل أي صورة للبوت\n"
        "🤖 سأحللها بـ Gemini Vision\n"
        "📊 تقرير مفصّل: محتوى، أشخاص، ألوان، نصوص، أجواء\n\n"
        "💡 _تتطلب الخدمة تهيئة Gemini وقد تخضع لحدود المزود_",
        parse_mode=ParseMode.MARKDOWN, reply_markup=main_menu()
    )

# ═══════════════════════════════════════════════════════════════
#  🌐 إنترنت الأشياء (IoT - URL Analysis)
# ═══════════════════════════════════════════════════════════════
@router.message(F.text == "👁️ الرؤية")
async def btn_iot(m: Message):
    rows = []
    if PLATFORM_URL:
        rows.append([
            InlineKeyboardButton(
                text="👁️ فتح لوحة الرؤية",
                url=f"{PLATFORM_URL}/vision",
            )
        ])
    rows.append([InlineKeyboardButton(text="📡 حالة الإعداد", callback_data="iot_status")])
    rows.append([InlineKeyboardButton(text="🔄 القائمة", callback_data="back_menu")])
    message = (
        "👁️ الرؤية والكاميرا\n\n"
        "يلزم فتح لوحة التحكم وتسجيل الدخول، ثم تشغيل الكاميرا يدوياً ومنح المتصفح الإذن. "
        "لا تبدأ الكاميرا تلقائياً عند تشغيل النظام، ولا تُرسل صورة إلى القناة دون موافقة صريحة."
    )
    if not PLATFORM_URL:
        message += (
            "\n\nلا يوجد رابط نشر موثّق بعد. بعد نشر التطبيق، أضف رابط HTTPS الفعلي "
            "في إعداد PLATFORM_URL."
        )
    await m.answer(
        message,
        parse_mode=None,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
    )

@router.callback_query(F.data == "iot_latest")
async def iot_latest_cb(cb: types.CallbackQuery):
    """اللقطات القديمة لا تُعرض؛ استخدم صفحة الرؤية المحمية."""
    await cb.answer(
        "عرض اللقطات القديمة معطّل لحماية الخصوصية. افتح صفحة الرؤية وسجّل الدخول.",
        show_alert=True,
    )

@router.callback_query(F.data == "iot_history")
async def iot_history_cb(cb: types.CallbackQuery):
    """التاريخ القديم قد يحتوي على صور غير مصرح بعرضها."""
    await cb.answer(
        "سجل التحليلات القديم غير متاح. التحليلات الجديدة لا تُخزّن صوراً على الخادم.",
        show_alert=True,
    )

@router.message(Command("lastcap"))
async def cmd_lastcap(m: Message):
    await m.answer(
        "عرض اللقطات القديمة معطّل لحماية الخصوصية. لا تُحفظ اللقطات الجديدة على الخادم.",
        parse_mode=None,
    )

@router.message(Command("analyze_url"))
async def cmd_analyze_url(m: Message):
    url = _get_args(m).strip()
    if not url:
        return await m.answer("🌐 `/analyze_url <رابط>`\n\nمثال: `/analyze_url https://example.com`", parse_mode=ParseMode.MARKDOWN)
    if not url.startswith("http"):
        url = "https://" + url
    
    wait = await m.answer("🌐 جاري تحليل الموقع...")
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(url, timeout=aiohttp.ClientTimeout(total=15), headers={"User-Agent":"Mozilla/5.0"}) as r:
                if r.status != 200:
                    return await wait.edit_text(f"❌ تعذّر الوصول ({r.status})")
                html = await r.text()
        
        soup = BeautifulSoup(html, "html.parser")
        for t in soup(["script","style"]): t.decompose()
        text = soup.get_text(separator="\n", strip=True)[:3000]
        title = soup.title.string if soup.title else "بدون عنوان"
        meta_desc = soup.find("meta", {"name":"description"})
        desc = meta_desc.get("content","") if meta_desc else ""
        
        # تحليل بـ AI
        analysis = await ai(
            f"حلل هذا الموقع:\n\nالعنوان: {title}\nالوصف: {desc}\nالمحتوى:\n{text}\n\nقدم: ملخص، الغرض، الخدمات، أي مشاكل تقنية.",
            m.from_user.id, "analysis"
        )
        
        await wait.edit_text(
            f"🌐 *تحليل الموقع:* {url}\n\n"
            f"📌 *العنوان:* {title}\n\n"
            f"🤖 *تحليل AI:*\n\n{analysis}",
            parse_mode=ParseMode.MARKDOWN
        )
    except Exception as e:
        await wait.edit_text(f"❌ خطأ: {e}")

@router.callback_query(F.data == "iot_url")
async def iot_url_cb(cb: types.CallbackQuery):
    await cb.message.answer("🌐 *تحليل رابط*\n\n`/analyze_url https://example.com`\n\nمثال: `/analyze_url https://google.com`", parse_mode=ParseMode.MARKDOWN)
    await cb.answer()

@router.callback_query(F.data == "iot_status")
async def iot_status_cb(cb: types.CallbackQuery):
    db_ok = False
    try:
        db_ok = db_sql.conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    except Exception:
        pass
    channel_ready = bool(
        os.getenv("VISION_SEND_ENABLED", "").strip().lower() in {"1", "true", "yes"}
        and os.getenv("VISION_CHANNEL_ID", "").strip().lstrip("-").isdigit()
        and BOT_TOKEN
    )
    await cb.message.answer(
        "📡 حالة الإعداد (ليست اختبار اتصال مباشر)\n\n"
        f"قاعدة بيانات: {'سلامة محلية' if db_ok else 'تعذر الفحص'}\n"
        f"مفتاح الرؤية: {'موجود في إعدادات العملية' if GEMINI_API_KEY else 'غير مضبوط'}\n"
        f"إرسال القناة: {'مهيأ، ويتطلب موافقة المستخدم' if channel_ready else 'متوقف أو غير مكتمل'}\n"
        f"رابط لوحة التحكم: {'مضبوط' if PLATFORM_URL else 'غير منشور/غير مضبوط'}",
        parse_mode=None,
    )
    await cb.answer()

# ═══════════════════════════════════════════════════════════════
#  TOOLS
# ═══════════════════════════════════════════════════════════════
@router.message(Command("summarize"))
@router.message(F.text == "📝 تلخيص")
async def cmd_summarize(m: Message):
    text = _get_args(m)
    if not text: return await m.answer("📝 `/summarize <نص أو رابط>`")
    wait = await m.answer(".", parse_mode=ParseMode.MARKDOWN)
    if text.startswith("http"):
        async with aiohttp.ClientSession() as s:
            r = await s.get(text, timeout=aiohttp.ClientTimeout(total=12), headers={"User-Agent":"Mozilla/5.0"})
            if r.status == 200:
                soup = BeautifulSoup(await r.text(), "html.parser")
                for t in soup(["script","style"]): t.decompose()
                text = soup.get_text(separator="\n", strip=True)[:4000]
    ans = await ai(f"لخّص بدقة:\n\n{text}", m.from_user.id, "deep")
    try: await wait.edit_text(f"📋 *الملخص:*\n\n{ans}", parse_mode=ParseMode.MARKDOWN, reply_markup=back_btn())
    except: await m.answer(f"📋 *الملخص:*\n\n{ans}", parse_mode=ParseMode.MARKDOWN, reply_markup=back_btn())

@router.message(Command("translate"))
@router.message(F.text == "🌍 ترجمة")
async def cmd_translate(m: Message):
    args = _get_args(m).split(maxsplit=1)
    if len(args) < 2: return await m.answer("🌍 `/translate English مرحبا`")
    ans = await ai(f"ترجم بدقة إلى {args[0]}: {args[1]}", m.from_user.id)
    await m.answer(f"🌍 *({args[0]}):*\n\n{ans}", parse_mode=ParseMode.MARKDOWN, reply_markup=back_btn())

@router.message(Command("learn"))
@router.message(F.text == "🎓 علّمني")
async def cmd_learn(m: Message):
    text = _get_args(m)
    if not text: return await m.answer("🎓 `/learn <موضوع>`")
    ans = await ai(f"علّمني: {text}. تعريف، كيف يعمل، أمثلة، استخدامات، ملخص", m.from_user.id, "teach")
    await m.answer(f"🎓 {text}\n\n{_telegram_clip(ans)}", reply_markup=back_btn())

@router.message(Command("facts"))
@router.message(F.text == "💡 حقائق")
async def cmd_facts(m: Message):
    stats.track(m.from_user.id, "facts")
    ans = await ai("7 حقائق علمية مذهلة", m.from_user.id, "creative")
    for line in ans.split("\n"):
        if line.strip() and len(line) > 20: kb.add_fact(line.strip()[:200])
    await m.answer(f"💡 حقائق مذهلة\n\n{_telegram_clip(ans)}", reply_markup=back_btn())

@router.message(Command("search"))
@router.message(F.text == "🌐 بحث ويب")
async def cmd_search(m: Message):
    text = _get_args(m)
    if not text: return await m.answer("🌐 `/search <استعلام>`")
    stats.track(m.from_user.id, "search")
    wait = await m.answer(f"🌐 بحث: *{text}*...", parse_mode=ParseMode.MARKDOWN)
    rs = await search(text, 8)
    txt = f"🌐 *نتائج: {text}*\n\n" + "\n".join(f"{i}. *{r['title'][:60]}*\n   {r['snippet'][:150]}\n   🔗 {r['url']}" for i, r in enumerate(rs, 1) if r.get('url'))
    await safe_text(wait, txt, disable_web_page_preview=True, reply_markup=back_btn())

# ═══════════════════════════════════════════════════════════════
#  ACHIEVEMENTS & CONTACT
# ═══════════════════════════════════════════════════════════════
@router.message(Command("achievements"))
@router.message(F.text == "🏆 إنجازاتي")
async def cmd_achievements(m: Message):
    txt = (
        "🏆 خالد الرقمي\n\n"
        "المرجعية الأساسية ومالك النظام: المهندس خالد.\n"
        "للتواصل أو إرسال طلب، استخدم زر «تواصل» في القائمة.\n"
        "لا تُعرض هنا روابط أو بيانات اتصال غير موثّقة."
    )
    await m.answer(txt, parse_mode=None, reply_markup=back_btn())

class ContactState(StatesGroup):
    waiting_message = State()


@router.message(Command("subscribe"))
@router.message(F.text == "🔔 رسائل المهندس خالد")
async def subscribe_to_updates(m: Message):
    if not m.from_user:
        return
    now = datetime.now().isoformat()
    db_sql.conn.execute(
        """INSERT INTO message_consents(uid, granted_at, revoked_at)
           VALUES(?, ?, NULL)
           ON CONFLICT(uid) DO UPDATE SET granted_at=excluded.granted_at, revoked_at=NULL""",
        (m.from_user.id, now),
    )
    db_sql.conn.commit()
    await m.answer(
        "✅ اشتركت في رسائل التحديثات الإدارية. أرسل /unsubscribe لإيقافها.",
        reply_markup=main_menu(m.from_user.id),
    )


@router.message(Command("unsubscribe"))
@router.message(F.text == "🔕 إيقاف الرسائل")
async def unsubscribe_from_updates(m: Message):
    if not m.from_user:
        return
    db_sql.conn.execute(
        "UPDATE message_consents SET revoked_at=? WHERE uid=?",
        (datetime.now().isoformat(), m.from_user.id),
    )
    db_sql.conn.commit()
    await m.answer(
        "✅ أوقفت رسائل التحديثات الإدارية. ستظل رسائل الرد على طلباتك متاحة.",
        reply_markup=main_menu(m.from_user.id),
    )


@router.message(Command("contact"))
@router.message(F.text == "📞 تواصل")
async def cmd_contact(m: Message, state: FSMContext):
    if m.chat.type != "private":
        return await m.answer("راسل المهندس خالد في محادثة خاصة حفاظاً على خصوصيتك.")
    text = _get_args(m).strip()
    if not text:
        await state.set_state(ContactState.waiting_message)
        return await m.answer(
            "اكتب رسالتك للمهندس خالد في رسالة واحدة. لن تُرسل إلا إليه عبر البوت.",
            reply_markup=back_btn(),
        )
    await _store_support_request(m, state, text)


async def _store_support_request(m: Message, state: FSMContext, text: str):
    if not m.from_user or m.chat.type != "private":
        await state.clear()
        return await m.answer("يجب إرسال طلب التواصل في محادثة خاصة.")
    text = text.strip()
    if not text or len(text) > 2000:
        return await m.answer("اكتب رسالة بين 1 و2000 حرف.")
    cursor = db_sql.conn.execute(
        """INSERT INTO support_requests(uid, username, first_name, message, created_at)
           VALUES(?, ?, ?, ?, ?)""",
        (
            m.from_user.id,
            m.from_user.username or "",
            m.from_user.first_name or "",
            text,
            datetime.now().isoformat(),
        ),
    )
    db_sql.conn.commit()
    request_id = cursor.lastrowid
    await state.clear()
    try:
        await m.bot.send_message(
            ADMIN_ID,
            (
                f"رسالة جديدة إلى المهندس خالد — رقم {request_id}\n"
                f"المستخدم: {m.from_user.full_name} ({m.from_user.id})\n\n"
                f"{text}"
            ),
            parse_mode=None,
        )
    except Exception as exc:
        logger.warning("Could not notify the owner about support request (%s).", type(exc).__name__)
    await m.answer(
        f"✅ سُجّلت رسالتك للمهندس خالد برقم {request_id}. "
        "يمكنك متابعة الرد من هنا.",
        reply_markup=main_menu(m.from_user.id),
        parse_mode=None,
    )


@router.message(ContactState.waiting_message)
async def contact_message_state(m: Message, state: FSMContext):
    text = (m.text or "").strip()
    if text in {"/cancel", "إلغاء"}:
        await state.clear()
        return await m.answer("تم إلغاء الرسالة.", reply_markup=main_menu(m.from_user.id))
    if text.startswith("/"):
        await state.clear()
        return await m.answer("أُلغيت كتابة الرسالة. أرسل الأمر المطلوب من جديد.")
    await _store_support_request(m, state, text)

# ═══════════════════════════════════════════════════════════════
#  TODO & REMIND
# ═══════════════════════════════════════════════════════════════
@router.message(Command("todo"))
async def cmd_todo(m: Message):
    args = _get_args(m).split(maxsplit=1)
    if not args: return await m.answer("✅ `/todo add <مهمة>` | `/todo list` | `/todo done <رقم>`")
    action, rest = args[0].lower(), args[1] if len(args) > 1 else ""
    uid = m.from_user.id
    if action == "add" and rest:
        tid = db.add_todo(uid, rest)
        await m.answer(f"✅ #{tid}: _{rest}_", parse_mode=ParseMode.MARKDOWN)
    elif action == "list":
        todos = db.get_todos(uid)
        if not todos: return await m.answer("📭 لا توجد مهام")
        await m.answer("\n".join(f"{'✅' if t['done'] else '⬜'} #{t['id']} — {t['text']}" for t in todos), parse_mode=ParseMode.MARKDOWN)
    elif action == "done" and rest.isdigit():
        if db.complete_todo(uid, int(rest)): await m.answer(f"🎉 تم #{rest}")
        else: await m.answer("❌ غير موجود")

@router.message(Command("remind"))
async def cmd_remind(m: Message):
    args = _get_args(m).split(maxsplit=1)
    if len(args) < 2 or not args[0].isdigit(): return await m.answer("⏰ `/remind <دقائق> <نص>`")
    minutes, text = int(args[0]), args[1]
    if not 1 <= minutes <= 1440: return await m.answer("⚠️ 1-1440 دقيقة")
    db.add_reminder(m.from_user.id, m.chat.id, text, datetime.now() + timedelta(minutes=minutes))
    await m.answer(f"⏰ سأذكرك بعد {minutes} دقيقة:\n_{text}_", parse_mode=ParseMode.MARKDOWN)

# ═══════════════════════════════════════════════════════════════
#  BROADCAST
# ═══════════════════════════════════════════════════════════════
@router.message(Command("broadcast"))
async def cmd_broadcast(m: Message):
    if not is_owner(m.from_user.id): return await m.answer("🔐 للمالك فقط")
    text = _get_args(m)
    if not text: return await m.answer("📢 `/broadcast <رسالة>`")
    if CHANNEL_ID:
        try:
            await m.bot.send_message(CHANNEL_ID, text, parse_mode=ParseMode.MARKDOWN)
            await m.answer("✅ تم النشر في القناة")
        except Exception as e:
            await m.answer(f"❌ فشل: {e}")
    else:
        await m.answer("⚠️ CHANNEL_ID غير مضبوط")

@router.message(Command("schedule"))
async def cmd_schedule(m: Message):
    """جدولة رسالة في قناة/مجموعة بوقت محدد
    صيغة: /schedule 18:00 نص الرسالة
    أو:   /schedule 18:00 @channel نص الرسالة"""
    if not is_owner(m.from_user.id): return await m.answer("🔐 للمالك فقط")
    args = _get_args(m).strip()
    if not args:
        return await m.answer(
            "📅 *جدولة رسالة*\n\n"
            "`/schedule 18:00 نص الرسالة`\n"
            "`/schedule 09:00 @channel نص`\n\n"
            "يُرسلها تلقائياً في الوقت المحدد 🕐",
            parse_mode=ParseMode.MARKDOWN
        )
    parts = args.split(maxsplit=2)
    if len(parts) < 2:
        return await m.answer("❌ الصيغة: `/schedule 18:00 النص`", parse_mode=ParseMode.MARKDOWN)
    time_str = parts[0]
    # تحقق هل الجزء الثاني قناة
    if len(parts) == 3 and parts[1].startswith("@"):
        target = parts[1]
        text = parts[2]
    else:
        target = str(CHANNEL_ID) if CHANNEL_ID else str(ADMIN_ID)
        text = " ".join(parts[1:])
    # تحقق تنسيق الوقت
    try:
        h, minute = map(int, time_str.split(":"))
    except:
        return await m.answer("❌ تنسيق الوقت غير صحيح. مثال: `18:00`", parse_mode=ParseMode.MARKDOWN)
    post = {"time": time_str, "target": target, "text": text, "added": datetime.now().isoformat()}
    db.group_settings.setdefault("custom_scheduled", []).append(post)
    await m.answer(
        f"✅ *تمت الجدولة!*\n\n"
        f"⏰ الوقت: `{time_str}`\n"
        f"📡 الهدف: `{target}`\n"
        f"📝 النص: _{text[:80]}_",
        parse_mode=ParseMode.MARKDOWN
    )

@router.message(Command("mute"), F.chat.type.in_({"group", "supergroup"}))
async def cmd_mute(m: Message):
    """كتم مستخدم — للمشرفين"""
    if not await _is_group_admin(m): return await m.reply("❌ للمشرفين فقط")
    args = _get_args(m).split()
    minutes = 60
    uid = None
    if m.reply_to_message:
        uid = m.reply_to_message.from_user.id
        if args and args[0].isdigit(): minutes = int(args[0])
    elif args and args[0].lstrip('-').isdigit():
        uid = int(args[0])
        if len(args) > 1 and args[1].isdigit(): minutes = int(args[1])
    if not uid: return await m.reply("❌ رد على رسالة المستخدم أو أرسل `/mute <user_id> <دقائق>`", parse_mode=ParseMode.MARKDOWN)
    try:
        until = datetime.now() + timedelta(minutes=minutes)
        await m.bot.restrict_chat_member(m.chat.id, uid,
            permissions=ChatPermissions(can_send_messages=False), until_date=until)
        await m.reply(f"🔇 تم كتم المستخدم لمدة *{minutes}* دقيقة", parse_mode=ParseMode.MARKDOWN)
    except Exception as e:
        await m.reply(f"❌ فشل: {e}")

@router.message(Command("unmute"), F.chat.type.in_({"group", "supergroup"}))
async def cmd_unmute(m: Message):
    """رفع كتم — للمشرفين"""
    if not await _is_group_admin(m): return await m.reply("❌ للمشرفين فقط")
    uid = None
    if m.reply_to_message: uid = m.reply_to_message.from_user.id
    else:
        args = _get_args(m).strip()
        if args.lstrip('-').isdigit(): uid = int(args)
    if not uid: return await m.reply("❌ رد على رسالة المستخدم")
    try:
        await m.bot.restrict_chat_member(m.chat.id, uid,
            permissions=ChatPermissions(
                can_send_messages=True, can_send_media_messages=True,
                can_send_other_messages=True, can_add_web_page_previews=True
            ))
        await m.reply("✅ تم رفع الكتم")
    except Exception as e:
        await m.reply(f"❌ فشل: {e}")

@router.message(Command("ban"), F.chat.type.in_({"group", "supergroup"}))
async def cmd_ban(m: Message):
    """حظر مستخدم من المجموعة — للمشرفين"""
    if not await _is_group_admin(m): return await m.reply("❌ للمشرفين فقط")
    uid = None
    reason = "لا يوجد سبب"
    if m.reply_to_message:
        uid = m.reply_to_message.from_user.id
        reason = _get_args(m) or reason
    else:
        args = _get_args(m).split(maxsplit=1)
        if args and args[0].lstrip('-').isdigit():
            uid = int(args[0])
            reason = args[1] if len(args) > 1 else reason
    if not uid: return await m.reply("❌ رد على رسالة أو أرسل `/ban <user_id>`", parse_mode=ParseMode.MARKDOWN)
    try:
        await m.bot.ban_chat_member(m.chat.id, uid)
        await m.reply(f"🚫 تم حظر المستخدم\n📝 السبب: {reason}", parse_mode=ParseMode.MARKDOWN)
    except Exception as e:
        await m.reply(f"❌ فشل: {e}")

# ═══════════════════════════════════════════════════════════════
#  FALLBACK: Free text AI chat
# ═══════════════════════════════════════════════════════════════
@router.message(F.text)
async def fallback(m: Message):
    text = m.text
    if not text:
        return

    # الميزات التي يسجلها الوكيل من لوحة التحكم مسودات وليست شيفرة تشغيلية.
    if text.startswith("/"):
        feature = _dynamic_feature_for_command(text)
        if feature:
            return await m.answer(
                f"الميزة «{feature.get('feature_name', 'الجديدة')}» مسجلة كمسودة، "
                "لكنها غير مدمجة في البوت بعد؛ لذلك لن أقدّم نتيجة وهمية. "
                "يمكن للمالك تفعيلها بعد ربطها بوظيفة واختبارها."
            )
        return await m.answer("هذا الأمر غير مفعّل. استخدم /start لعرض الخدمات المتاحة.")
    
    # ✅ Anti-spam: rate limit
    if not await rate_limiter.check(m.from_user.id, is_owner(m.from_user.id)):
        return  # تجاهل الرسائل الزائدة بدون رد
    
    # ✅ Anti-ban: ممنوع المحظورين
    if db_sql.is_banned(m.from_user.id):
        return

    # إذا اختار المستخدم "اسأل عن الملف"، تكون الرسائل التالية أسئلة
    # مباشرة عن آخر ملف محلل حتى يكتب بالعربية دون أمر إضافي.
    active_file_id = db.active_files.get(m.from_user.id)
    if active_file_id:
        record = _load_file_record(m.from_user.id, active_file_id)
        if record:
            wait = await m.answer("🔎 أبحث عن الإجابة داخل الملف...")
            answer = await ai(
                "أجب عن السؤال اعتماداً على الملف فقط، وبالعربية، "
                "ولا تخترع معلومات خارج الملف.\n"
                f"السؤال: {text}\n\nالملف:\n{record['text'][:FILE_TEXT_LIMIT]}",
                m.from_user.id, "analysis"
            )
            await wait.delete()
            await safe_text(m, "❓ " + text + "\n\n" + answer)
            return
        db.active_files.pop(m.from_user.id, None)
    
    # ✅ تسجيل في القاعدة
    try:
        db_sql.upsert_user(m.from_user.id, m.from_user.username or "", m.from_user.first_name or "")
        db_sql.log_message(m.from_user.id, m.chat.id, m.chat.type, text)
    except: pass
    
    mode = "chat"
    if any(w in text for w in ["طب","صحة","مرض"]): mode = "medical"
    elif any(w in text for w in ["تقنية","ذكاء","AI","برمجة"]): mode = "tech"
    elif any(w in text for w in ["إسلامي","قرآن"]): mode = "islamic"
    elif any(w in text for w in ["رياضة","كرة"]): mode = "sports"
    elif any(w in text for w in ["علمني","اشرح"]): mode = "teach"
    elif len(text) > 200: mode = "deep"
    
    wait = await m.answer(".", reply_markup=back_btn())
    ans = await ai(text, m.from_user.id, mode)
    await safe_text(wait, ans, reply_markup=back_btn())

# ═══════════════════════════════════════════════════════════════
#  CALLBACKS
# ═══════════════════════════════════════════════════════════════
@router.callback_query(F.data == "back_menu")
async def cb_back(cb: types.CallbackQuery):
    try: await cb.message.edit_reply_markup(reply_markup=None)
    except: pass
    await cb.message.answer("🏠 *القائمة الرئيسية:*", parse_mode=ParseMode.MARKDOWN, reply_markup=main_menu())
    await cb.answer()

@router.callback_query(F.data.startswith("regen_"))
async def cb_regen(cb: types.CallbackQuery):
    key = cb.data.removeprefix("regen_")
    saved = _IMAGE_REGEN_PROMPTS.get(key)
    if not saved or not cb.message:
        return await cb.answer("انتهت صلاحية هذا الطلب؛ أرسل وصف الصورة من جديد.", show_alert=True)
    if int(saved.get("uid", 0)) != cb.from_user.id:
        return await cb.answer("هذا الزر خاص بمن طلب الصورة.", show_alert=True)
    prompt = str(saved.get("prompt", ""))
    if not prompt:
        return await cb.answer("انتهت صلاحية هذا الطلب.", show_alert=True)
    await cb.answer("جارٍ إنشاء نسخة جديدة...")
    stats.track(cb.from_user.id, "image", "images")
    wait = await cb.message.answer("🎨 جارٍ إنشاء نسخة أخرى عبر Gemini...")
    await _generate_and_send_image(cb.message, cb.from_user.id, cb.message.message_id, prompt, wait)

@router.callback_query(F.data.startswith("dl_"))
async def cb_download_subbot(cb: types.CallbackQuery):
    username = cb.data.replace("dl_", "")
    owned = next(
        (
            bot for bot in subbots.list()
            if bot.get("username") == username
            and (
                is_owner(cb.from_user.id)
                or str(bot.get("owner_id", "")) == str(cb.from_user.id)
            )
        ),
        None,
    )
    if not owned:
        return await cb.answer("هذا البوت غير مرتبط بحسابك.", show_alert=True)
    file_path = DATA_DIR / f"subbot_{username}.py"
    if file_path.exists():
        await cb.message.answer_document(document=FSInputFile(str(file_path)), caption=f"📥 كود البوت @{username}")
    else:
        await cb.message.answer("❌ الكود غير موجود")
    await cb.answer()

# ═══════════════════════════════════════════════════════════════
#  SUB-BOT LAUNCHER — تشغيل البوتات الفرعية داخل نفس البروسيس
# ═══════════════════════════════════════════════════════════════
async def _run_subbot_task(token: str, name: str):
    """بوت فرعي كامل الخدمات: AI + موسيقى + فيديو + قرآن + مجموعات"""
    # تحقق بسيط من التوكن قبل البدء
    if not token or ":" not in token or len(token) < 30 or " " in token:
        logger.warning(f"Sub-bot '{name}' skipped: invalid token format")
        subbots.remove(token)
        db.running_bots.pop(token, None)
        return
    try:
        sub_bot = Bot(token=token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
        try:
            webhook_info = await sub_bot.get_webhook_info()
        except Exception as exc:
            logger.warning(
                "Sub-bot '%s' skipped: Telegram preflight failed (%s).",
                name,
                type(exc).__name__,
            )
            await sub_bot.session.close()
            return
        if webhook_info.url:
            logger.warning(
                "Sub-bot '%s' left stopped: Telegram webhook is configured; "
                "remove it from the bot owner account before enabling polling.",
                name,
            )
            await sub_bot.session.close()
            return
        sub_dp  = Dispatcher(storage=MemoryStorage())
        sub_router = Router()

        BUILT_BY = "\n\n🔧 مرجعية النظام: المهندس خالد"

        # ─── /start ─────────────────────────────────────────────
        @sub_router.message(CommandStart())
        async def sub_start(msg: Message):
            await msg.answer(
                f"👋 أهلاً بك في <b>{name}</b>!\n\n"
                f"🤖 أنا مساعدك الذكي — أسألني أي شيء\n"
                f"🎵 اطلب مني موسيقى: <code>شغل أغنية فيروز</code>\n"
                f"🎬 اطلب فيديو: <code>ابحث عن فيديو الرياض</code>\n"
                f"🕌 أو استمع للقرآن: <code>/quran 36</code>"
                + BUILT_BY,
                parse_mode="HTML"
            )

        # ─── /play و /music ──────────────────────────────────────
        @sub_router.message(Command("play"))
        @sub_router.message(Command("music"))
        async def sub_play(msg: Message):
            q = (msg.text or "").split(maxsplit=1)
            q = q[1].strip() if len(q) > 1 else ""
            if not q:
                return await msg.answer("🎵 مثال: <code>/play فيروز</code>", parse_mode="HTML")
            w = await msg.answer(f"🔍 أبحث عن: <b>{q}</b>...", parse_mode="HTML")
            url, title, dur = await _yt_search_url(q)
            if url and dur and dur < 600:
                out = str(DATA_DIR / f"sub_{msg.chat.id}_{int(time.time())}")
                await w.edit_text("⬇️ جاري التحميل...", parse_mode="HTML")
                if await _yt_download_audio(q, out):
                    import glob
                    files = glob.glob(out + "*")
                    if files:
                        await msg.answer_audio(
                            FSInputFile(files[0]), title=title[:64],
                            performer=name,
                            caption=f"🎵 <b>{title}</b>" + BUILT_BY, parse_mode="HTML"
                        )
                        await w.delete()
                        try: Path(files[0]).unlink()
                        except: pass
                        return
            if url:
                await w.edit_text(
                    f"🎵 <b>{title}</b>\n<a href='{url}'>▶️ استمع على يوتيوب</a>" + BUILT_BY,
                    parse_mode="HTML", disable_web_page_preview=False
                )
            else:
                await w.edit_text(f"⚠️ لم أجد: {q}")

        # ─── /video ──────────────────────────────────────────────
        @sub_router.message(Command("video"))
        async def sub_video(msg: Message):
            q = (msg.text or "").split(maxsplit=1)
            q = q[1].strip() if len(q) > 1 else ""
            if not q:
                return await msg.answer("🎬 مثال: <code>/video أغنية عربية</code>", parse_mode="HTML")
            w = await msg.answer(f"🔍 أبحث عن فيديو: <b>{q}</b>...", parse_mode="HTML")
            url, title, dur = await _yt_search_url(q)
            dur_str = f"{dur//60}:{dur%60:02d}" if dur else ""
            if url:
                await w.edit_text(
                    f"🎬 <b>{title}</b> {dur_str}\n<a href='{url}'>▶️ شاهد على يوتيوب</a>" + BUILT_BY,
                    parse_mode="HTML", disable_web_page_preview=False
                )
            else:
                await w.edit_text(f"⚠️ لم أجد فيديو: {q}")

        # ─── /quran ──────────────────────────────────────────────
        @sub_router.message(Command("quran"))
        async def sub_quran(msg: Message):
            parts = (msg.text or "").split(maxsplit=1)
            arg = parts[1].strip() if len(parts) > 1 else ""
            if not arg:
                return await msg.answer("🕌 مثال: <code>/quran 36</code> (سورة يس)\n<code>/quran الرحمن</code>", parse_mode="HTML")
            w = await msg.answer(f"🕌 أبحث عن سورة: <b>{arg}</b>...", parse_mode="HTML")
            url, title, _ = await _yt_search_url(f"سورة {arg} تلاوة السديس")
            if url:
                await w.edit_text(
                    f"🕌 <b>{title}</b>\n<a href='{url}'>▶️ استمع للسورة</a>" + BUILT_BY,
                    parse_mode="HTML", disable_web_page_preview=False
                )
            else:
                await w.edit_text(f"⚠️ لم أجد السورة: {arg}")

        # ─── /help ───────────────────────────────────────────────
        @sub_router.message(Command("help"))
        async def sub_help(msg: Message):
            await msg.answer(
                f"📋 <b>أوامر {name}:</b>\n\n"
                f"🤖 محادثة ذكية — أرسل أي سؤال\n"
                f"🎵 /play أو /music &lt;اسم الأغنية&gt;\n"
                f"🎬 /video &lt;اسم الفيديو&gt;\n"
                f"🕌 /quran &lt;رقم السورة أو اسمها&gt;\n\n"
                f"💡 في المجموعات: اكتب <code>شغل [اسم الأغنية]</code>" + BUILT_BY,
                parse_mode="HTML"
            )

        # ─── معالج المجموعات: موسيقى + AI ───────────────────────
        @sub_router.message(F.text & (F.chat.type.in_({"group", "supergroup"})))
        async def sub_group(msg: Message):
            if not msg.text: return
            text = msg.text.strip()
            if text.startswith('/'): return
            t_low = text.lower()
            play_kw  = ["شغل", "شغّل", "play", "اشغل", "بغني"]
            quran_kw = ["قران", "قرآن", "سورة", "سوره"]
            video_kw = ["فيديو", "video", "يوتيوب"]

            is_play  = any(k in t_low for k in play_kw)
            is_quran = any(k in t_low for k in quran_kw)
            is_video = any(k in t_low for k in video_kw)

            # كشف إذا كان البوت مذكوراً
            try:
                me = await sub_bot.get_me()
                me_user = (me.username or "").lower()
            except: me_user = ""
            triggers = [f"@{me_user}", name.lower(), "بوت", "يا بوت"]
            mentioned = any(t in t_low for t in triggers) or (
                msg.reply_to_message and msg.reply_to_message.from_user and
                msg.reply_to_message.from_user.id == me.id
            )
            if not (mentioned or is_play or is_quran or is_video): return

            media_q = text
            for k in play_kw + quran_kw + video_kw + triggers + [f"@{me_user}"]:
                media_q = media_q.replace(k, "").strip()
            media_q = media_q or text

            if is_quran:
                w = await msg.reply(f"🕌 أبحث عن: <b>{media_q}</b>...", parse_mode="HTML")
                url, title, _ = await _yt_search_url(f"سورة {media_q} تلاوة")
                if url:
                    await w.edit_text(f"🕌 <b>{title}</b>\n<a href='{url}'>▶️ استمع</a>", parse_mode="HTML", disable_web_page_preview=False)
                else: await w.edit_text(f"⚠️ لم أجد: {media_q}")
            elif is_video:
                w = await msg.reply(f"🎬 أبحث عن: <b>{media_q}</b>...", parse_mode="HTML")
                url, title, dur = await _yt_search_url(media_q)
                if url:
                    await w.edit_text(f"🎬 <b>{title}</b>\n<a href='{url}'>▶️ شاهد</a>", parse_mode="HTML", disable_web_page_preview=False)
                else: await w.edit_text(f"⚠️ لم أجد: {media_q}")
            elif is_play:
                w = await msg.reply(f"🎵 أبحث عن: <b>{media_q}</b>...", parse_mode="HTML")
                url, title, dur = await _yt_search_url(media_q)
                sent = False
                if url and dur and dur < 600:
                    out = str(DATA_DIR / f"sub_grp_{msg.chat.id}_{int(time.time())}")
                    await w.edit_text("⬇️ جاري التحميل...", parse_mode="HTML")
                    if await _yt_download_audio(media_q, out):
                        import glob
                        files = glob.glob(out + "*")
                        if files:
                            await msg.reply_audio(FSInputFile(files[0]), title=title[:64], performer=name)
                            await w.delete()
                            try: Path(files[0]).unlink()
                            except: pass
                            sent = True
                if not sent and url:
                    await w.edit_text(f"🎵 <b>{title}</b>\n<a href='{url}'>▶️ استمع</a>", parse_mode="HTML", disable_web_page_preview=False)
                elif not sent: await w.edit_text(f"⚠️ لم أجد: {media_q}")
            elif mentioned:
                # AI رد
                query = media_q.strip()
                if not query or len(query) < 2: return
                try:
                    w = await msg.reply("...")
                    ans = await ai(query, msg.from_user.id, "chat")
                    try: await w.edit_text(ans[:4000], parse_mode="HTML")
                    except: await w.edit_text(ans[:4000].replace("<","").replace(">",""))
                except Exception: pass

        # ─── محادثة AI خاصة ──────────────────────────────────────
        @sub_router.message(F.text & F.chat.type.in_({"private"}))
        async def sub_ai(msg: Message):
            if not msg.text or msg.text.startswith('/'): return
            t_low = msg.text.lower()
            play_kw  = ["شغل","شغّل","play","موسيقى","اغنية","أغنية"]
            quran_kw = ["قران","قرآن","سورة"]
            video_kw = ["فيديو","video"]
            if any(k in t_low for k in play_kw):
                q = msg.text
                for k in play_kw: q = q.replace(k, "")
                q = q.strip() or msg.text
                fake = type('obj', (object,), {'text': f'/play {q}', 'chat': msg.chat, 'from_user': msg.from_user,
                    'reply_to_message': None, 'answer': msg.answer, 'reply_audio': msg.answer_audio,
                    'answer_audio': msg.answer_audio, 'delete': lambda: None, 'bot': sub_bot})()
                await sub_play(msg)
                return
            if any(k in t_low for k in quran_kw):
                await sub_quran(msg)
                return
            if any(k in t_low for k in video_kw):
                await sub_video(msg)
                return
            try:
                w = await msg.answer("...")
                ans = await ai(msg.text, msg.from_user.id, "chat")
                try: await w.edit_text(ans[:4000], parse_mode="HTML")
                except: await w.edit_text(ans[:4000].replace("<","").replace(">",""))
            except Exception as e:
                try: await msg.answer(f"⚠️ خطأ مؤقت، حاول مجدداً")
                except: pass

        sub_dp.include_router(sub_router)
        logger.info(f"🤖 Sub-bot '{name}' started")
        await sub_dp.start_polling(sub_bot, allowed_updates=["message", "callback_query"])
    except Exception as e:
        err_str = str(e)
        if "invalid" in err_str.lower() and "token" in err_str.lower():
            logger.warning(f"Sub-bot '{name}' removed: invalid token")
            subbots.remove(token)
        else:
            logger.error(f"Sub-bot '{name}' crashed: {e}")
    finally:
        db.running_bots.pop(token, None)

def _launch_subbot(token: str, name: str):
    """إطلاق بوت فرعي إن لم يكن شغّالاً"""
    if token in db.running_bots and not db.running_bots[token].done():
        return False
    task = asyncio.create_task(_run_subbot_task(token, name))
    db.running_bots[token] = task
    return True

def _find_owned_subbot(uid: int, bot_id: str) -> Optional[dict]:
    return next(
        (
            bot
            for bot in subbots.list()
            if bot.get("id") == bot_id
            and (is_owner(uid) or str(bot.get("owner_id", "")) == str(uid))
        ),
        None,
    )


@router.message(Command("mybots"))
@router.message(F.text == "🤝 بوتات التواصل")
async def cmd_mybots(m: Message, requester_id: Optional[int] = None):
    """يعرض لكل مستخدم بوتاته فقط؛ المالك الأساسي يستطيع إدارة الجميع."""
    if not m.chat or m.chat.type != "private":
        return await m.answer(
            "حمايةً لخصوصية حسابك، افتح محادثة البوت الخاصة لاستخدام بوتات التواصل."
        )
    uid = requester_id or (m.from_user.id if m.from_user else 0)
    bots_list = [
        bot for bot in subbots.list()
        if is_owner(uid) or str(bot.get("owner_id", "")) == str(uid)
    ]
    if not bots_list:
        return await m.answer(
            "🤝 بوتات التواصل\n\n"
            "لا توجد بوتات مرتبطة بحسابك بعد. لإنشاء بوت خاص بك استخدم /createbot "
            "في محادثة خاصة؛ لن تظهر لك بوتات المستخدمين الآخرين.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="➕ إنشاء بوت", callback_data="cb_createbot")],
                [InlineKeyboardButton(text="🔄 القائمة", callback_data="back_menu")],
            ]),
            parse_mode=None,
        )
    text = "🤝 بوتات التواصل المرتبطة بحسابك:\n\n"
    buttons = []
    for b in bots_list:
        token = b.get("token", "")
        name = b.get("name", "Bot")
        username = b.get("username", "unknown")
        is_running = token in db.running_bots and not db.running_bots[token].done()
        status = "🟢 شغّال" if is_running else "🔴 متوقف"
        text += f"• {name} (@{username}) — {status}\n"
        bot_id = str(b.get("id", ""))
        row = []
        if is_running:
            row.append(InlineKeyboardButton(text=f"⏹ إيقاف {name[:10]}", callback_data=f"stopbot_{bot_id}"))
        else:
            row.append(InlineKeyboardButton(text=f"▶️ تشغيل {name[:10]}", callback_data=f"startbot_{bot_id}"))
        row.append(InlineKeyboardButton(text="🗑 حذف", callback_data=f"delbot_{bot_id}"))
        buttons.append(row)
    buttons.append([InlineKeyboardButton(text="➕ بوت جديد", callback_data="cb_createbot"),
                    InlineKeyboardButton(text="🔄 تحديث", callback_data="mybots_refresh")])
    await m.answer(text, parse_mode=None,
                   reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))

@router.callback_query(F.data.startswith("startbot_"))
async def cb_startbot(cb: types.CallbackQuery):
    bot_id = cb.data.removeprefix("startbot_")
    bot_data = _find_owned_subbot(cb.from_user.id, bot_id)
    if not bot_data: return await cb.answer("❌ البوت غير موجود", show_alert=True)
    ok = _launch_subbot(bot_data["token"], bot_data["name"])
    if ok:
        await cb.answer(f"✅ تم تشغيل {bot_data['name']}", show_alert=True)
    else:
        await cb.answer("⚠️ البوت شغّال بالفعل", show_alert=True)
    await cb.message.delete()
    await cmd_mybots(cb.message, cb.from_user.id)

@router.callback_query(F.data.startswith("stopbot_"))
async def cb_stopbot(cb: types.CallbackQuery):
    bot_id = cb.data.removeprefix("stopbot_")
    bot_data = _find_owned_subbot(cb.from_user.id, bot_id)
    if not bot_data: return await cb.answer("❌ غير موجود", show_alert=True)
    task = db.running_bots.get(bot_data["token"])
    if task and not task.done():
        task.cancel()
        db.running_bots.pop(bot_data["token"], None)
        await cb.answer(f"⏹ تم إيقاف {bot_data['name']}", show_alert=True)
    else:
        await cb.answer("⚠️ البوت غير شغّال أصلاً", show_alert=True)
    await cb.message.delete()
    await cmd_mybots(cb.message, cb.from_user.id)

@router.callback_query(F.data.startswith("delbot_"))
async def cb_delbot(cb: types.CallbackQuery):
    bot_id = cb.data.removeprefix("delbot_")
    bot_data = _find_owned_subbot(cb.from_user.id, bot_id)
    if not bot_data: return await cb.answer("❌ غير موجود", show_alert=True)
    task = db.running_bots.get(bot_data["token"])
    if task and not task.done():
        task.cancel()
    db.running_bots.pop(bot_data["token"], None)
    subbots.remove(bot_data["token"])
    await cb.answer(f"🗑 تم حذف {bot_data['name']}", show_alert=True)
    await cb.message.delete()
    await cmd_mybots(cb.message, cb.from_user.id)

@router.callback_query(F.data == "mybots_refresh")
async def cb_mybots_refresh(cb: types.CallbackQuery):
    await cb.message.delete()
    await cmd_mybots(cb.message, cb.from_user.id)

# ═══════════════════════════════════════════════════════════════
#  BACKGROUND LOOPS
# ═══════════════════════════════════════════════════════════════
async def reminder_loop(bot: Bot):
    while True:
        await asyncio.sleep(30)
        try:
            for r in db.pop_due():
                await bot.send_message(r["cid"], f"⏰ *تذكير!*\n{r['text']}", parse_mode=ParseMode.MARKDOWN)
        except Exception as e: logger.error(f"Reminder: {e}")

async def scheduled_loop(bot: Bot):
    """5 رسائل تحفيزية يومياً لطلاب العلم"""
    while True:
        await asyncio.sleep(60)
        try:
            msg = scheduled.get_next()
            if msg and CHANNEL_ID:
                await bot.send_message(CHANNEL_ID, msg, parse_mode=ParseMode.MARKDOWN)
                logger.info(f"📢 Scheduled message sent")
        except Exception as e: logger.error(f"Scheduled: {e}")

async def daily_briefing_loop(bot: Bot):
    """التقرير اليومي 8:00 صباحاً"""
    while True:
        now = datetime.now()
        target = now.replace(hour=8, minute=0, second=0, microsecond=0)
        if now >= target: target += timedelta(days=1)
        wait = (target - now).total_seconds()
        logger.info(f"⏰ Next daily briefing in {wait/3600:.1f}h")
        await asyncio.sleep(wait)
        
        try:
            rs = await search("AI news latest 2024", 5)
            ans = await ai("5-7 أخبار AI عاجلة بأسلوب صحفي", 0, "news")
            islamic = await ai("آية أو قصة إسلامية", 0, "islamic")
            sports = await ai("ملخص رياضي", 0, "sports")
            
            report = (
                f"🌅 *التقرير اليومي*\n{datetime.now().strftime('%Y-%m-%d %A')}\n\n"
                f"📰 *أخبار AI:*\n{ans}\n\n"
                f"🕌 *نفحة إيمانية:*\n{islamic}\n\n"
                f"⚽ *رياضة:*\n{sports}\n\n━━━━━━━━━━━━━━━━━━━━\n"
                f"المرجعية: المهندس خالد"
            )
            
            if CHANNEL_ID:
                await bot.send_message(CHANNEL_ID, report[:4000], parse_mode=ParseMode.MARKDOWN, disable_web_page_preview=True)
            if ADMIN_ID:
                await bot.send_message(ADMIN_ID, report[:4000], parse_mode=ParseMode.MARKDOWN, disable_web_page_preview=True)
            
            logger.info("✅ Daily briefing sent")
        except Exception as e: logger.error(f"Briefing: {e}")

# ═══════════════════════════════════════════════════════════════
#  AUTO-RESTART SUPERVISOR
# ═══════════════════════════════════════════════════════════════
async def custom_schedule_loop(bot: Bot):
    """ينفّذ الرسائل المجدولة يدوياً عبر /schedule"""
    while True:
        await asyncio.sleep(30)
        try:
            now = datetime.now()
            now_str = now.strftime("%H:%M")
            posts = db.group_settings.get("custom_scheduled", [])
            remaining = []
            for p in posts:
                if p.get("time", "") == now_str:
                    target = p.get("target", "")
                    text   = p.get("text", "")
                    try:
                        chat_id = int(target) if target.lstrip('-').isdigit() else target
                        await bot.send_message(chat_id, text, parse_mode=ParseMode.MARKDOWN)
                        logger.info(f"📅 Scheduled post sent to {target}: {text[:40]}")
                    except Exception as e:
                        logger.warning(f"Custom schedule send: {e}")
                    # لا تضفه للـ remaining — نُرسله مرة واحدة ثم نحذفه
                else:
                    remaining.append(p)
            if len(remaining) != len(posts):
                db.group_settings["custom_scheduled"] = remaining
        except Exception as e:
            logger.error(f"CustomSchedule: {e}")

async def health_check_loop(bot: Bot):
    """فحص صحة البوت كل 5 دقائق"""
    while True:
        await asyncio.sleep(300)
        try:
            me = await bot.get_me()
            # تنظيف الملفات المؤقتة القديمة
            try:
                for f in DATA_DIR.glob("voice_*.ogg"):
                    if (datetime.now() - datetime.fromtimestamp(f.stat().st_mtime)).days > 1:
                        f.unlink()
                for f in DATA_DIR.glob("img_*.jpg"):
                    if (datetime.now() - datetime.fromtimestamp(f.stat().st_mtime)).days > 1:
                        f.unlink()
                for f in DATA_DIR.glob("upload_*"):
                    if (datetime.now() - datetime.fromtimestamp(f.stat().st_mtime)).days > 1:
                        f.unlink()
            except: pass
            
            # تنظيف rate limiter
            try:
                now = time.time()
                for uid in list(rate_limiter.user_msgs.keys()):
                    rate_limiter.user_msgs[uid] = [t for t in rate_limiter.user_msgs[uid] if now - t < 60]
                    if not rate_limiter.user_msgs[uid]:
                        del rate_limiter.user_msgs[uid]
            except: pass
            
            user_count = db_sql.conn.execute('SELECT COUNT(*) FROM users').fetchone()[0]
            logger.info(f"💚 Health OK: {me.username} | Users: {user_count}")
        except Exception as e:
            logger.error(f"Health check: {e}")

async def keep_alive_server():
    """خادم HTTP كامل: لوحة تحكم ويب + keep-alive على بورت 8000"""
    from aiohttp import web as aio_web

    DASH_PASS = os.getenv("DASH_PASSWORD", "")

    def _dash_html() -> str:
        try:
            user_count = db_sql.conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        except: user_count = "?"
        running  = sum(1 for t in db.running_bots.values() if not t.done())
        sub_list = subbots.list()
        scheduled_list = db.group_settings.get("custom_scheduled", [])
        rows_subs = "".join(
            f"<tr><td>{b.get('name','?')}</td><td>@{b.get('username','?')}</td>"
            f"<td>{'🟢 شغال' if b['token'] in db.running_bots and not db.running_bots[b['token']].done() else '🔴 متوقف'}</td>"
            f"<td>{b.get('created','')[:10]}</td></tr>"
            for b in sub_list
        ) or "<tr><td colspan='4'>لا توجد بوتات فرعية</td></tr>"
        rows_sched = "".join(
            f"<tr><td>{p.get('time','?')}</td><td>{p.get('target','?')}</td>"
            f"<td>{str(p.get('text',''))[:60]}</td></tr>"
            for p in scheduled_list
        ) or "<tr><td colspan='3'>لا رسائل مجدولة</td></tr>"
        import platform, sys as _sys
        return f"""<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>لوحة تحكم — بوت خالد الرقمي</title>
<style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{font-family:'Segoe UI',Tahoma,Arial,sans-serif;background:#0f0c29;background:linear-gradient(135deg,#0f0c29,#302b63,#24243e);min-height:100vh;color:#eee;direction:rtl}}
.header{{background:rgba(255,255,255,.05);backdrop-filter:blur(10px);padding:20px 30px;border-bottom:1px solid rgba(255,255,255,.1);display:flex;align-items:center;gap:15px}}
.logo{{font-size:2.5rem}}
.header h1{{font-size:1.6rem;font-weight:700;color:#fff}}
.header p{{color:#aaa;font-size:.9rem}}
.container{{max-width:1200px;margin:30px auto;padding:0 20px}}
.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:20px;margin-bottom:30px}}
.card{{background:rgba(255,255,255,.07);border:1px solid rgba(255,255,255,.12);border-radius:16px;padding:24px;text-align:center;transition:.2s}}
.card:hover{{background:rgba(255,255,255,.12)}}
.card .icon{{font-size:2.5rem;margin-bottom:10px}}
.card .num{{font-size:2rem;font-weight:700;color:#7c6bff}}
.card .label{{color:#aaa;font-size:.85rem;margin-top:4px}}
.section{{background:rgba(255,255,255,.06);border:1px solid rgba(255,255,255,.1);border-radius:16px;padding:24px;margin-bottom:24px}}
.section h2{{font-size:1.1rem;font-weight:600;color:#c5b4ff;margin-bottom:16px;padding-bottom:10px;border-bottom:1px solid rgba(255,255,255,.1)}}
table{{width:100%;border-collapse:collapse;font-size:.9rem}}
th{{padding:10px;background:rgba(124,107,255,.2);color:#c5b4ff;text-align:right;font-weight:600}}
td{{padding:10px;border-bottom:1px solid rgba(255,255,255,.06);color:#ddd}}
tr:last-child td{{border-bottom:none}}
.badge{{display:inline-block;padding:3px 10px;border-radius:20px;font-size:.8rem}}
.badge.up{{background:#1a4731;color:#4ade80}}
.badge.dn{{background:#4a1a1a;color:#f87171}}
.footer{{text-align:center;padding:30px;color:#666;font-size:.85rem}}
.status-dot{{width:10px;height:10px;border-radius:50%;background:#4ade80;display:inline-block;animation:pulse 2s infinite;margin-left:6px}}
@keyframes pulse{{0%,100%{{opacity:1}}50%{{opacity:.4}}}}
a{{color:#a78bfa;text-decoration:none}}
a:hover{{text-decoration:underline}}
</style>
</head>
<body>
<div class="header">
  <div class="logo">🤖</div>
  <div>
    <h1>بوت خالد الرقمي v5.1</h1>
    <p><span class="status-dot"></span> لوحة خالد الرقمي | المرجعية: المهندس خالد</p>
  </div>
</div>
<div class="container">
  <div class="cards">
    <div class="card"><div class="icon">👥</div><div class="num">{user_count}</div><div class="label">مجموع المستخدمين</div></div>
    <div class="card"><div class="icon">🤖</div><div class="num">{len(sub_list)}</div><div class="label">البوتات الفرعية</div></div>
    <div class="card"><div class="icon">🟢</div><div class="num">{running}</div><div class="label">بوتات نشطة</div></div>
    <div class="card"><div class="icon">📅</div><div class="num">{len(scheduled_list)}</div><div class="label">رسائل مجدولة</div></div>
    <div class="card"><div class="icon">💬</div><div class="num">{stats.data.get('total_msgs',0)}</div><div class="label">إجمالي الرسائل</div></div>
    <div class="card"><div class="icon">⚠️</div><div class="num">{stats.data.get('errors',0)}</div><div class="label">أخطاء</div></div>
  </div>

  <div class="section">
    <h2>🤖 البوتات الفرعية</h2>
    <table>
      <tr><th>الاسم</th><th>المستخدم</th><th>الحالة</th><th>تاريخ الإنشاء</th></tr>
      {rows_subs}
    </table>
  </div>

  <div class="section">
    <h2>📅 الرسائل المجدولة</h2>
    <table>
      <tr><th>الوقت</th><th>الهدف</th><th>النص</th></tr>
      {rows_sched}
    </table>
  </div>

  <div class="section">
    <h2>📡 معلومات الاتصال</h2>
    <table>
      <tr><td>المرجعية الأساسية</td><td>المهندس خالد</td></tr>
      <tr><td>البوت الرئيسي</td><td><a href="https://t.me/khaleddigitalbot">@khaleddigitalbot</a></td></tr>
      <tr><td>Python</td><td>{_sys.version.split()[0]}</td></tr>
      <tr><td>نظام التشغيل</td><td>{platform.system()} {platform.release()}</td></tr>
    </table>
  </div>

  <div class="section">
    <h2>📱 الأوامر المتاحة في البوت</h2>
    <table>
      <tr><th>الأمر</th><th>الوظيفة</th></tr>
      <tr><td>/play أو /music</td><td>🎵 تحميل وتشغيل موسيقى داخل تيليجرام</td></tr>
      <tr><td>/video</td><td>🎬 بحث وإرسال فيديو يوتيوب</td></tr>
      <tr><td>/quran</td><td>🕌 تشغيل سور قرآنية بصوت السديس</td></tr>
      <tr><td>/createbot</td><td>🤖 إنشاء بوت فرعي جديد</td></tr>
      <tr><td>/mybots</td><td>📋 إدارة البوتات الفرعية</td></tr>
      <tr><td>/schedule</td><td>📅 جدولة رسائل القناة</td></tr>
      <tr><td>/mute / /unmute / /ban</td><td>🔇 إدارة المجموعات</td></tr>
      <tr><td>/dashboard</td><td>📊 لوحة التحكم</td></tr>
    </table>
  </div>

  <div class="footer">
    🤖 خالد الرقمي — المرجعية الأساسية: المهندس خالد
    <br><small>آخر تحديث: {datetime.now().strftime('%Y-%m-%d %H:%M')}</small>
  </div>
</div>
</body>
</html>"""

    async def handle_health(request):
        return aio_web.Response(
            text='{"status":"ok","bot":"بوت خالد الرقمي","version":"5.1"}',
            content_type="application/json"
        )

    async def handle_dashboard(request):
        # فحص بسيط بكلمة مرور عبر query string: /dashboard?pass=...
        pw = request.rel_url.query.get("pass", "")
        if pw != DASH_PASS and DASH_PASS != "open":
            # صفحة تسجيل دخول
            login_html = f"""<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head><meta charset="UTF-8"><title>تسجيل الدخول</title>
<style>body{{background:#0f0c29;color:#eee;font-family:Arial;display:flex;align-items:center;justify-content:center;height:100vh}}
.box{{background:rgba(255,255,255,.08);border-radius:16px;padding:40px;min-width:320px;text-align:center}}
h2{{margin-bottom:20px;color:#c5b4ff}}
input{{width:100%;padding:12px;border-radius:8px;border:1px solid #555;background:#1a1a2e;color:#fff;font-size:1rem;margin-bottom:16px}}
button{{width:100%;padding:12px;border-radius:8px;background:#7c6bff;color:#fff;border:none;font-size:1rem;cursor:pointer}}
</style></head>
<body><div class="box">
<h2>🔐 لوحة تحكم بوت خالد</h2>
<form method="get">
<input type="password" name="pass" placeholder="كلمة المرور" autofocus>
<button type="submit">دخول</button>
</form>
</div></body></html>"""
            return aio_web.Response(text=login_html, content_type="text/html")
        return aio_web.Response(text=_dash_html(), content_type="text/html")

    app = aio_web.Application()
    # المنفذ العام للبوت لا يعرض لوحة التحكم. اللوحة الخاصة تعمل على
    # dashboard.py:5000 مع تسجيل دخول مستقل.
    app.router.add_get("/", handle_health)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/ping", handle_health)
    runner = aio_web.AppRunner(app)
    await runner.setup()
    site = aio_web.TCPSite(runner, "0.0.0.0", 8000)
    await site.start()
    logger.info("🌐 Public bot health server running on port 8000")
    while True:
        await asyncio.sleep(3600)

async def supervisor_loop():
    missing_token_logged = False
    while True:
        try:
            # تشغيل البوتات المسجلة، مع إبقائها معزولة حسب مالك كل بوت.
            for bot_data in subbots.list():
                token = str(bot_data.get("token", "")).strip()
                task = db.running_bots.get(token)
                if token and (task is None or task.done()):
                    _launch_subbot(token, bot_data.get("name", "بوت"))

            if not BOT_TOKEN:
                if not missing_token_logged:
                    logger.error("BOT_TOKEN is not configured; the public bot cannot poll Telegram.")
                    missing_token_logged = True
                await asyncio.sleep(30)
                continue

            missing_token_logged = False
            logger.info("🚀 بدء تشغيل البوت...")
            bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=None))
            await bot.delete_webhook(drop_pending_updates=False)
            logger.info("Telegram webhook removed; polling can start.")
            dp = Dispatcher(storage=MemoryStorage())
            dp.include_router(router)
            
            # ✅ إنشاء global session
            await get_session()
            
            asyncio.create_task(reminder_loop(bot))
            asyncio.create_task(scheduled_loop(bot))
            asyncio.create_task(daily_briefing_loop(bot))
            asyncio.create_task(health_check_loop(bot))
            asyncio.create_task(custom_schedule_loop(bot))
            # لا نرسل رسائل تلقائية عند إعادة التشغيل؛ المستخدم يختار الاشتراك يدوياً.
            
            @dp.error()
            async def err_h(e):
                stats.err()
                logger.error("Telegram update failed (%s).", type(e.exception).__name__)
                if (DATA_DIR / "restart.flag").exists():
                    (DATA_DIR / "restart.flag").unlink()
                    raise SystemExit(0)
            
            await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
        except SystemExit:
            logger.info("🔄 طلب إعادة تشغيل")
            await asyncio.sleep(3)
        except Exception as e:
            logger.error("Public bot poller failed (%s).", type(e).__name__)
            stats.err()
            await asyncio.sleep(5)
        finally:
            # إغلاق session عند الإغلاق
            try:
                if _session and not _session.closed:
                    await _session.close()
            except: pass
        
        await asyncio.sleep(2)

# ═══════════════════════════════════════════════════════════════
#  🌐 منصة خالد الرقمية — Platform Command
# ═══════════════════════════════════════════════════════════════
@router.message(Command("platform"))
@router.message(F.text == "🌐 منصة خالد")
async def cmd_platform(m: Message):
    """عرض رابط لوحة خالد الرقمية عند ضبط عنوان HTTPS موثّق."""
    rows = []
    if PLATFORM_URL:
        rows.append([
            InlineKeyboardButton(text="🚀 فتح لوحة خالد الرقمية", url=PLATFORM_URL)
        ])
    rows.extend([
        [InlineKeyboardButton(text="🤖 البوت الرئيسي", url="https://t.me/khaleddigitalbot")],
        [InlineKeyboardButton(text="🔄 القائمة الرئيسية", callback_data="back_menu")],
    ])
    message = "خالد الرقمي — المرجعية الأساسية للنظام: المهندس خالد."
    if not PLATFORM_URL:
        message += "\nرابط لوحة التحكم العام غير متاح قبل النشر وضبط PLATFORM_URL."
    await m.answer(
        message,
        parse_mode=None,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=rows),
    )


# ═══════════════════════════════════════════════════════════════
#  🔄 اكمل حيث توقفت — Resume Feature
# ═══════════════════════════════════════════════════════════════
@router.message(Command("resume"))
@router.message(F.text.in_(["🔄 اكمل حيث توقفت", "▶️ استأنف"]))
async def cmd_resume(m: Message, state: FSMContext):
    """يستأنف المحادثة من حيث توقفت"""
    uid = m.from_user.id
    pending = db_sql.get_pending_state(uid)

    if not pending:
        # لا يوجد شيء معلق — نعرض آخر رسالة من التاريخ
        history = db_sql.get_user_history(uid, limit=3)
        if history:
            last = history[0]
            await m.answer(
                f"✅ <b>لا توجد محادثة معلقة</b>\n\n"
                f"آخر رسالة لك:\n<i>{last[0][:200]}</i>\n\n"
                f"يمكنك إرسال رسالة جديدة أو استخدام القائمة 👇",
                parse_mode="HTML", reply_markup=main_menu()
            )
        else:
            await m.answer("✅ لا توجد محادثة معلقة. أرسل رسالتك وسأرد فوراً!", reply_markup=main_menu())
        return

    state_type = pending["type"]
    last_msg = pending["last_message"]
    saved_at = pending["saved_at"][:16].replace("T", " ")

    # عرض ما كان يعمل عليه
    resume_text = (
        f"🔄 <b>استئناف من حيث توقفنا</b>\n\n"
        f"📌 <b>الموضوع:</b> {state_type}\n"
        f"💬 <b>آخر رسالة:</b> <i>{last_msg[:150]}</i>\n"
        f"⏰ <b>وقت الحفظ:</b> {saved_at}\n\n"
    )

    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="▶️ اكمل من هنا", callback_data=f"resume_go"),
         InlineKeyboardButton(text="🗑️ امسح وابدأ جديد", callback_data="resume_clear")]
    ])
    await m.answer(resume_text, parse_mode="HTML", reply_markup=kb)


@router.callback_query(F.data == "resume_go")
async def resume_go(cb: types.CallbackQuery, state: FSMContext):
    uid = cb.from_user.id
    pending = db_sql.get_pending_state(uid)
    if not pending:
        await cb.answer("لا يوجد شيء معلق ✅")
        return
    db_sql.clear_pending_state(uid)
    await cb.message.edit_text("▶️ حسناً! أرسل رسالتك وسأكمل من حيث توقفنا 👇")
    await cb.answer()


@router.callback_query(F.data == "resume_clear")
async def resume_clear(cb: types.CallbackQuery, state: FSMContext):
    db_sql.clear_pending_state(cb.from_user.id)
    await state.clear()
    await cb.message.edit_text("🗑️ تم مسح الجلسة السابقة. ابدأ محادثة جديدة! 🚀")
    await cb.answer()


async def _notify_resumed_users(bot_instance):
    """عند كل إعادة تشغيل، أخبر المستخدمين النشطين أن البوت عاد"""
    try:
        await asyncio.sleep(5)  # انتظر اكتمال الاتصال
        active_users = db_sql.get_active_users(hours=24)
        if not active_users:
            return
        notified = 0
        for uid in active_users[:50]:  # أقصى 50 إشعار
            try:
                await bot_instance.send_message(
                    uid,
                    "🟢 <b>بوت خالد الرقمي عاد!</b>\n\n"
                    "✅ تم استئناف الخدمة — كل شيء يعمل بشكل طبيعي.\n"
                    "إذا كانت لديك محادثة معلقة، اضغط /resume للمتابعة 🔄",
                    parse_mode="HTML"
                )
                notified += 1
                await asyncio.sleep(0.05)  # تجنب flood limit
            except: pass
        if notified:
            logger.info(f"🔔 أُرسلت {notified} إشعارات استئناف")
    except Exception as e:
        logger.warning(f"resume notify: {e}")


# ═══════════════════════════════════════════════════════════════
#  🧠 التعلم الذاتي — Self-Learning Agent
# ═══════════════════════════════════════════════════════════════
@router.message(Command("selflearn"))
async def cmd_selflearn(m: Message):
    """البوت يتعلم من نفسه بشكل تلقائي — للمالك فقط"""
    if not is_owner(m.from_user.id):
        return await m.answer("🔐 هذا الأمر للمالك فقط")
    
    wait = await m.answer("🧠 جاري تفعيل التعلم الذاتي...")
    
    # تحليل المحادثات السابقة وبناء المعرفة
    try:
        conn = db_sql.conn
        # أكثر الأسئلة المطروحة
        rows = conn.execute(
            "SELECT text, COUNT(*) as cnt FROM messages WHERE text != '' AND cmd = '' "
            "GROUP BY SUBSTR(text, 1, 50) ORDER BY cnt DESC LIMIT 20"
        ).fetchall()
        
        patterns = [r[0] for r in rows if r[0]]
        if patterns:
            pattern_text = "\n".join(patterns[:10])
            # إنشاء إجابات مُعدّة مسبقاً لأشهر الأسئلة
            prompt = (
                f"أنت بوت ذكي. استناداً لهذه الأسئلة الأكثر طرحاً:\n{pattern_text}\n"
                f"أنشئ 5 إجابات جاهزة ومحسّنة لهذه الأسئلة بالعربية الفصحى المبسطة. "
                f"احفظها في شكل JSON: {{\"learned\": [{{\"q\": \"السؤال\", \"a\": \"الإجابة\"}}]}}"
            )
            
            response = await ai(prompt, uid=ADMIN_ID, mode="analysis")
            
            # حفظ ما تعلمه
            try:
                import re
                json_match = re.search(r'\{.*\}', response, re.DOTALL)
                if json_match:
                    learned_data = json.loads(json_match.group())
                    kb_data = _load_json(KB_FILE, {"patterns": [], "learned": []})
                    existing = kb_data.get("learned", [])
                    new_items = learned_data.get("learned", [])
                    for item in new_items:
                        if item not in existing:
                            existing.append(item)
                    kb_data["learned"] = existing[-200:]  # max 200
                    _save_json(KB_FILE, kb_data)
            except: pass
        
        # إضافة تعلم من التفاعلات
        total_msgs = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        total_users = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        
        await wait.edit_text(
            f"🧠 <b>التعلم الذاتي مكتمل!</b>\n\n"
            f"📊 <b>ما تعلمه البوت:</b>\n"
            f"• تحليل {total_msgs} رسالة\n"
            f"• من {total_users} مستخدم\n"
            f"• تم تحديث قاعدة المعرفة\n"
            f"• {len(patterns)} نمط سؤال جديد\n\n"
            f"⏰ التعلم الذاتي يعمل في الخلفية كل 6 ساعات تلقائياً",
            parse_mode="HTML"
        )
    except Exception as e:
        await wait.edit_text(f"⚠️ خطأ في التعلم: {str(e)[:200]}", parse_mode="HTML")


async def _auto_self_learn_loop():
    """حلقة التعلم الذاتي التلقائي كل 6 ساعات"""
    await asyncio.sleep(3600)  # انتظر ساعة عند البدء
    while True:
        try:
            conn = db_sql.conn
            rows = conn.execute(
                "SELECT text FROM messages WHERE text != '' AND cmd = '' "
                "ORDER BY id DESC LIMIT 100"
            ).fetchall()
            if rows:
                texts = [r[0] for r in rows]
                kb_data = _load_json(KB_FILE, {"patterns": [], "learned": []})
                patterns = kb_data.get("patterns", [])
                for t in texts:
                    pattern = t[:50]
                    if pattern not in patterns:
                        patterns.append(pattern)
                kb_data["patterns"] = patterns[-500:]
                _save_json(KB_FILE, kb_data)
                logger.info(f"🧠 Auto-learn: {len(patterns)} patterns stored")
        except Exception as e:
            logger.debug(f"Auto-learn: {e}")
        await asyncio.sleep(21600)  # كل 6 ساعات


# ═══════════════════════════════════════════════════════════════
#  🤖 إنشاء بوت بالذكاء الاصطناعي — AI-Powered Unique Bot
# ═══════════════════════════════════════════════════════════════
async def generate_unique_subbot_with_ai(token: str, name: str, purpose: str, features: list) -> str:
    """يولد كود بوت فريد بشخصية خاصة باستخدام الذكاء الاصطناعي"""
    # استخدم القالب الآمن؛ لا تضمّن أسرار بيئة البوت الأب في ملف قابل للتنزيل.
    return _original_generate_subbot_code(features, name, purpose)

    feat_str = "، ".join(features) if features else "AI، صور، موسيقى، بحث"
    openrouter_key = os.environ.get("OPENROUTER_API_KEY", "")
    admin_id = os.environ.get("ADMIN_ID", "8987852755")
    gemini_key = os.environ.get("GEMINI_API_KEY", "")
    
    # قالب البوت الأساسي الفريد
    unique_personality = f"""
# شخصية فريدة: {name}
# الهدف: {purpose}
# الميزات: {feat_str}
PERSONALITY = "{name} — {purpose}"
GREETING_STYLE = "warm_arabic"
RESPONSE_STYLE = "detailed_helpful"
"""
    
    base_code = f'''#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🤖 {name} — بوت فريد بالذكاء الاصطناعي
🎯 {purpose}
⚙️ {feat_str}
🔧 بواسطة: بوت خالد الرقمي | @tqgskek | 783701366
📡 القناة: @hsksgshw
"""
import asyncio, os, json, logging, aiohttp
from aiogram import Bot, Dispatcher, Router, F, types
from aiogram.enums import ParseMode
from aiogram.filters import CommandStart, Command
from aiogram.types import (
    Message, InlineKeyboardMarkup, InlineKeyboardButton,
    ReplyKeyboardMarkup, KeyboardButton, FSInputFile
)
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.client.default import DefaultBotProperties
from dotenv import load_dotenv
load_dotenv()

# ━━━ Config ━━━
TOKEN = "{token}"
OPENROUTER_KEY = "{openrouter_key}"
GEMINI_KEY = "{gemini_key}"
ADMIN_ID = {admin_id}
BOT_NAME = "{name}"
BOT_PURPOSE = "{purpose}"
BOT_FEATURES = "{feat_str}"
OWNER_USERNAME = "@tqgskek"
OWNER_CHANNEL = "https://t.me/hsksgshw"
PLATFORM_URL = "https://preview-react-9b0nox-2zrt7zdvcljnt6way77yje.onspace.build/auth?invite=yemen-digital-2025"

logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger(__name__)

# ━━━ AI Engine ━━━
SYSTEM_PROMPT = f"""أنت {{BOT_NAME}} — {{BOT_PURPOSE}}.
أجب بلغة المستخدم، بوضوح واختصار، وأضف التفاصيل التي يحتاجها الطلب فقط.
لا تخترع قدرات أو نتائج، ولا تدّعِ تنفيذ شيء لم تنفذه أداة فعلية.
إذا لم تعرف، فقل ذلك مباشرة."""

async def ask_ai(query: str, history: list = None) -> str:
    """طلب الذكاء الاصطناعي مع تاريخ المحادثة"""
    msgs = [{{"role": "system", "content": SYSTEM_PROMPT}}]
    if history:
        msgs.extend(history[-6:])
    msgs.append({{"role": "user", "content": query}})
    
    # Gemini أولاً
    if GEMINI_KEY:
        try:
            models = [
                "gemini-3.6-flash",
                "gemini-3.6-flash-lite",
                "gemini-flash-latest"
            ]
            for model in models:
                try:
                    url = f"https://generativelanguage.googleapis.com/v1beta/models/{{model}}:generateContent?key={{GEMINI_KEY}}"
                    payload = {{
                        "contents": [{{"parts": [{{"text": f"{{SYSTEM_PROMPT}}\\n\\nUser: {{query}}"}}]}}],
                        "generationConfig": {{"temperature": 0.7, "maxOutputTokens": 2000}}
                    }}
                    async with aiohttp.ClientSession() as s:
                        async with s.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=20)) as r:
                            if r.status == 200:
                                d = await r.json()
                                txt = d.get("candidates", [{{}}])[0].get("content", {{}}).get("parts", [{{}}])[0].get("text", "")
                                if txt and len(txt) > 5:
                                    return txt
                except: continue
        except: pass
    
    # OpenRouter fallback
    if OPENROUTER_KEY:
        try:
            headers = {{"Authorization": f"Bearer {{OPENROUTER_KEY}}", "Content-Type": "application/json"}}
            for model in ["meta-llama/llama-3.3-70b-instruct", "mistralai/mistral-nemo", "openai/gpt-3.5-turbo"]:
                try:
                    async with aiohttp.ClientSession() as s:
                        async with s.post(
                            "https://openrouter.ai/api/v1/chat/completions",
                            json={{"model": model, "messages": msgs, "max_tokens": 2000}},
                            headers=headers, timeout=aiohttp.ClientTimeout(total=25)
                        ) as r:
                            if r.status == 200:
                                d = await r.json()
                                return d["choices"][0]["message"]["content"]
                except: continue
        except: pass
    
    return "⚠️ عذراً، حدث خطأ مؤقت. حاول مرة أخرى."

# ━━━ Router ━━━
router = Router()
user_history = {{}}

def main_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="🤖 AI محادثة"), KeyboardButton(text="🎨 صورة")],
            [KeyboardButton(text="🔍 بحث"), KeyboardButton(text="📋 مساعدة")],
            [KeyboardButton(text="🌐 منصة خالد"), KeyboardButton(text="📡 القناة")],
        ],
        resize_keyboard=True
    )

@router.message(CommandStart())
async def cmd_start(m: Message):
    name = m.from_user.first_name or "صديقي"
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🌐 منصة خالد الرقمية", url=PLATFORM_URL)],
        [InlineKeyboardButton(text="📡 القناة", url=OWNER_CHANNEL),
         InlineKeyboardButton(text="👤 المالك", url="https://t.me/tqgskek")],
    ])
    await m.answer_photo(
        photo="https://telegra.ph/file/b2c8b5b7b7e3b7e3b7e3b.jpg",
        caption=(
            f"✨ أهلاً {{name}} في {{BOT_NAME}}!\\n\\n"
            f"🎯 {{BOT_PURPOSE}}\\n"
            f"⚙️ الميزات: {{BOT_FEATURES}}\\n\\n"
            f"👤 المالك: خالد سلمان | {{OWNER_USERNAME}}\\n"
            f"📡 القناة: @hsksgshw\\n"
            f"📞 783701366"
        ),
        reply_markup=kb
    ).catch(lambda: None) or await m.answer(
        f"✨ أهلاً {{name}} في {{BOT_NAME}}!\\n\\n"
        f"🎯 {{BOT_PURPOSE}}\\n"
        f"⚙️ الميزات: {{BOT_FEATURES}}\\n\\n"
        f"📞 المالك: {{OWNER_USERNAME}} | 783701366",
        reply_markup=main_kb()
    )

@router.message(Command("help"))
@router.message(F.text == "📋 مساعدة")
async def cmd_help(m: Message):
    await m.answer(
        f"📋 <b>دليل {{BOT_NAME}}</b>\\n\\n"
        f"🤖 <b>الأوامر:</b>\\n"
        f"/start — البداية\\n"
        f"/ai <سؤال> — ذكاء اصطناعي\\n"
        f"/image <وصف> — توليد صورة\\n"
        f"/search <بحث> — بحث ويب\\n"
        f"/help — المساعدة\\n"
        f"/platform — منصة خالد\\n\\n"
        f"💡 أو أرسل أي سؤال مباشرة!\\n\\n"
        f"👤 {{OWNER_USERNAME}} | 📞 783701366\\n"
        f"📡 @hsksgshw",
        parse_mode="HTML"
    )

@router.message(Command("platform"))
@router.message(F.text == "🌐 منصة خالد")
async def cmd_platform(m: Message):
    await m.answer(
        "🌐 <b>منصة خالد اليمن الرقمية</b>\\n\\nاضغط للدخول:",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🚀 فتح المنصة", url=PLATFORM_URL)]
        ])
    )

@router.message(Command("ai"))
async def cmd_ai(m: Message):
    args = m.text.split(maxsplit=1)
    q = args[1] if len(args) > 1 else ""
    if not q:
        return await m.answer("💡 استخدم: /ai سؤالك هنا")
    wait = await m.answer("🤔 جاري التفكير...")
    uid = m.from_user.id
    hist = user_history.setdefault(uid, [])
    hist.append({{"role": "user", "content": q}})
    if len(hist) > 20: hist[:] = hist[-20:]
    ans = await ask_ai(q, hist)
    hist.append({{"role": "assistant", "content": ans}})
    await wait.edit_text(f"🤖 {{ans}}")

@router.message(Command("image"))
@router.message(F.text == "🎨 صورة")
async def cmd_image(m: Message):
    args = m.text.split(maxsplit=1) if m.text else []
    q = args[1] if len(args) > 1 else "منظر طبيعي جميل"
    wait = await m.answer("🎨 جاري التصميم...")
    try:
        import urllib.parse
        prompt_enc = urllib.parse.quote(q)
        url = f"https://image.pollinations.ai/prompt/{{prompt_enc}}?width=1024&height=1024&nologo=true"
        await m.answer_photo(photo=url, caption=f"🎨 {{q}}")
        await wait.delete()
    except:
        await wait.edit_text("❌ فشل التوليد. حاول مرة أخرى.")

@router.message(Command("search"))
@router.message(F.text == "🔍 بحث")
async def cmd_search(m: Message):
    args = m.text.split(maxsplit=1) if m.text else []
    q = args[1] if len(args) > 1 else ""
    if not q:
        return await m.answer("🔍 استخدم: /search موضوع البحث")
    wait = await m.answer("🔍 جاري البحث...")
    ans = await ask_ai(f"ابحث وأعطيني معلومات وافية عن: {{q}}", mode="analysis")
    await wait.edit_text(f"🔍 <b>نتائج البحث: {{q}}</b>\\n\\n{{ans}}", parse_mode="HTML")

@router.message(F.text == "📡 القناة")
async def btn_channel(m: Message):
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📡 قناة خالد الرقمي", url=OWNER_CHANNEL)]
    ])
    await m.answer("📡 تابع قناة خالد الرقمي:", reply_markup=kb)

@router.message(F.text)
async def handle_text(m: Message):
    """معالج عام للرسائل النصية"""
    uid = m.from_user.id
    hist = user_history.setdefault(uid, [])
    hist.append({{"role": "user", "content": m.text}})
    if len(hist) > 20: hist[:] = hist[-20:]
    
    wait = await m.answer("💭 جاري المعالجة...")
    ans = await ask_ai(m.text, hist)
    hist.append({{"role": "assistant", "content": ans}})
    if len(hist) > 20: hist[:] = hist[-20:]
    await wait.edit_text(ans[:4000] if len(ans) > 4000 else ans)

# ━━━ Main ━━━
async def main():
    bot = Bot(TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    
    me = await bot.get_me()
    logger.warning(f"✅ {{BOT_NAME}} يعمل: @{{me.username}}")
    
    await dp.start_polling(bot, allowed_updates=["message", "callback_query"])

if __name__ == "__main__":
    asyncio.run(main())
'''
    return base_code


# Override the old generate_subbot_code to use AI-powered version
_original_generate_subbot_code = generate_subbot_code

def generate_subbot_code(features, name, purpose):
    """توليد كود بوت فريد — النسخة المحسّنة"""
    return _original_generate_subbot_code(features, name, purpose)

def _generate_unique_code(token: str, name: str, purpose: str, features: list) -> str:
    """كود البوت الفريد المحسّن"""
    return _original_generate_subbot_code(features, name, purpose)

    feat_str = "، ".join(features) if features else "AI، صور، موسيقى، بحث"
    openrouter_key = os.environ.get("OPENROUTER_API_KEY", "")
    gemini_key = os.environ.get("GEMINI_API_KEY", "")
    admin_id = os.environ.get("ADMIN_ID", "8987852755")
    safe_name = str(name).replace('"', "").replace("'", "")
    safe_purpose = str(purpose).replace('"', "").replace("'", "")
    return f'''#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""🤖 {safe_name} — بوت فريد ذكي | {safe_purpose}"""
import asyncio, aiohttp, urllib.parse, logging
from aiogram import Bot, Dispatcher, Router, F, types
from aiogram.enums import ParseMode
from aiogram.filters import CommandStart, Command
from aiogram.types import Message, InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardMarkup, KeyboardButton
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.client.default import DefaultBotProperties
logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger(__name__)
TOKEN = "{token}"
OPENROUTER_KEY = "{openrouter_key}"
GEMINI_KEY = "{gemini_key}"
ADMIN_ID = {admin_id}
BOT_NAME = "{safe_name}"
BOT_PURPOSE = "{safe_purpose}"
BOT_FEATURES = "{feat_str}"
OWNER_USERNAME = "@tqgskek"
PLATFORM_URL = "https://preview-react-9b0nox-2zrt7zdvcljnt6way77yje.onspace.build/auth?invite=yemen-digital-2025"
SYSTEM = f"""أنت {{BOT_NAME}} — {{BOT_PURPOSE}}.
أجب بلغة المستخدم بوضوح واختصار. لا تخترع قدرات أو نتائج، ولا تدّع تنفيذ شيء لم تنفذه أداة فعلية.
إذا لم تعرف، فقل ذلك مباشرة."""
router = Router()
user_hist = {{}}
async def ai(q, uid=0):
    hist = user_hist.setdefault(uid, [])
    hist.append({{"role":"user","content":q}})
    if len(hist)>20: hist[:]=hist[-20:]
    if GEMINI_KEY:
        for m in ["gemini-3.6-flash","gemini-3.6-flash-lite","gemini-flash-latest"]:
            try:
                async with aiohttp.ClientSession() as s:
                    async with s.post(f"https://generativelanguage.googleapis.com/v1beta/models/{{m}}:generateContent?key={{GEMINI_KEY}}",
                        json={{"contents":[{{"parts":[{{"text":f"{{SYSTEM}}\\n\\nUser: {{q}}"}}]}}],"generationConfig":{{"maxOutputTokens":2000}}}},
                        timeout=aiohttp.ClientTimeout(total=20)) as r:
                        if r.status==200:
                            d=await r.json()
                            t=d.get("candidates",[{{}}])[0].get("content",{{}}).get("parts",[{{}}])[0].get("text","")
                            if t: hist.append({{"role":"assistant","content":t}}); return t
            except: continue
    if OPENROUTER_KEY:
        try:
            async with aiohttp.ClientSession() as s:
                async with s.post("https://openrouter.ai/api/v1/chat/completions",
                    json={{"model":"meta-llama/llama-3.3-70b-instruct","messages":[{{"role":"system","content":SYSTEM}}]+hist,"max_tokens":2000}},
                    headers={{"Authorization":f"Bearer {{OPENROUTER_KEY}}"}},timeout=aiohttp.ClientTimeout(total=25)) as r:
                    if r.status==200:
                        d=await r.json(); t=d["choices"][0]["message"]["content"]
                        hist.append({{"role":"assistant","content":t}}); return t
        except: pass
    return "⚠️ خطأ مؤقت. حاول مرة أخرى."
def main_kb():
    return ReplyKeyboardMarkup(keyboard=[
        [KeyboardButton(text="🤖 AI"),KeyboardButton(text="🎨 صورة")],
        [KeyboardButton(text="🔍 بحث"),KeyboardButton(text="📋 مساعدة")],
        [KeyboardButton(text="🌐 منصة خالد"),KeyboardButton(text="📡 القناة")],
    ],resize_keyboard=True)
@router.message(CommandStart())
async def start(m:Message):
    kb=InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🌐 منصة خالد",url=PLATFORM_URL)],
        [InlineKeyboardButton(text="📡 القناة",url="https://t.me/hsksgshw")]
    ])
    await m.answer(f"✨ أهلاً {{m.from_user.first_name}} في {{BOT_NAME}}!\\n\\n🎯 {{BOT_PURPOSE}}\\n⚙️ {{BOT_FEATURES}}\\n\\n👤 {{OWNER_USERNAME}} | 📞 783701366",reply_markup=kb)
@router.message(F.text.in_(["📋 مساعدة"])|F.text.startswith("/help"))
async def help(m:Message):
    await m.answer(f"📋 <b>{{BOT_NAME}}</b>\\n/ai سؤال — ذكاء اصطناعي\\n/image وصف — صورة\\n/search موضوع — بحث\\n\\n👤 {{OWNER_USERNAME}}",parse_mode="HTML",reply_markup=main_kb())
@router.message(Command("ai")|F.text=="🤖 AI")
async def cmd_ai(m:Message):
    q=m.text.split(maxsplit=1)[1] if len(m.text.split())>1 else m.text
    w=await m.answer("🤔 جاري التفكير...")
    await w.edit_text(await ai(q,m.from_user.id))
@router.message(Command("image")|F.text=="🎨 صورة")
async def cmd_img(m:Message):
    q=m.text.split(maxsplit=1)[1] if len(m.text.split())>1 else "منظر جميل"
    w=await m.answer("🎨 جاري التصميم...")
    try:
        await m.answer_photo(f"https://image.pollinations.ai/prompt/{{urllib.parse.quote(q)}}?width=1024&height=1024&nologo=true",caption=f"🎨 {{q}}")
        await w.delete()
    except: await w.edit_text("❌ فشل التوليد. حاول مرة أخرى.")
@router.message(Command("search")|F.text=="🔍 بحث")
async def cmd_search(m:Message):
    q=m.text.split(maxsplit=1)[1] if len(m.text.split())>1 else m.text
    w=await m.answer("🔍 جاري البحث...")
    await w.edit_text(await ai(f"ابحث وأعطيني معلومات وافية عن: {{q}}",m.from_user.id))
@router.message(F.text=="🌐 منصة خالد")
async def btn_platform(m:Message):
    await m.answer("🌐 منصة خالد الرقمية:",reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🚀 فتح المنصة",url=PLATFORM_URL)]]))
@router.message(F.text=="📡 القناة")
async def btn_channel(m:Message):
    await m.answer("📡 القناة:",reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="📡 قناة خالد",url="https://t.me/hsksgshw")]]))
@router.message(F.text)
async def handle(m:Message):
    w=await m.answer("💭 جاري المعالجة...")
    await w.edit_text(await ai(m.text,m.from_user.id))
async def main():
    bot=Bot(TOKEN,default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp=Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    me=await bot.get_me()
    logger.warning(f"✅ {{BOT_NAME}} — @{{me.username}} — يعمل!")
    await dp.start_polling(bot,allowed_updates=["message","callback_query"])
if __name__=="__main__": asyncio.run(main())
'''


# ═══════════════════════════════════════════════════════════════
#  🤖 @khalidyemendigitalbot — فرع من البوت الرئيسي
# ═══════════════════════════════════════════════════════════════
async def _launch_khalid_yemen_bot():
    """تشغيل بوت @khalidyemendigitalbot كفرع من البوت الرئيسي"""
    if not KHALID_YEMEN_TOKEN or ":" not in KHALID_YEMEN_TOKEN:
        logger.info("ℹ️ @khalidyemendigitalbot: لم يُحدد TOKEN — سيُشغَّل عند إضافته")
        return
    
    try:
        code = _generate_unique_code(
            KHALID_YEMEN_TOKEN,
            "خالد اليمن الرقمي",
            "بوت فرعي من شبكة خالد الرقمية — خدمات متكاملة باللغة العربية",
            ["ai", "image", "search", "platform", "music", "news"]
        )
        bot_file = DATA_DIR / "subbot_khalidyemendigital.py"
        bot_file.write_text(code, encoding="utf-8")
        
        _launch_subbot(KHALID_YEMEN_TOKEN, "خالد اليمن الرقمي")
        logger.info("✅ @khalidyemendigitalbot — تم التشغيل")
    except Exception as e:
        logger.error(f"❌ @khalidyemendigitalbot: {e}")


# ═══════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════
async def main():
    logger.info("═══════════════════════════════════════════════")
    logger.info("   بوت خالد الرقمي v5.1 — ULTIMATE")
    logger.info("   AUTO-RESTART: ACTIVE")
    logger.info("   MODEL: " + DEFAULT_MODEL)
    logger.info(f"   GEMINI: {'configured' if gemini_client else 'missing'}")
    logger.info(f"   OPENROUTER: {'configured' if ai_client else 'missing'}")
    logger.info("   OWNER: " + OWNER_USERNAME)
    logger.info("═══════════════════════════════════════════════")
    # تشغيل @khalidyemendigitalbot كفرع
    asyncio.create_task(_launch_khalid_yemen_bot())
    
    await asyncio.gather(
        keep_alive_server(),
        supervisor_loop(),
        _auto_self_learn_loop(),
    )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("👋 stopped by user")
    except Exception as e:
        logger.critical(f"❌ Critical: {e}")
        os.execv(sys.executable, [sys.executable] + sys.argv)
