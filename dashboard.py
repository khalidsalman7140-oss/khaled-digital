"""
â•”â•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•—
â•‘     ظ„ظˆط­ط© طھط­ظƒظ… ط¨ظˆطھ ط®ط§ظ„ط¯ ط§ظ„ط±ظ‚ظ…ظٹ â€” Dashboard v2.0            â•‘
â•‘   aiohttp (no Jinja2) | port 5000                          â•‘
â•ڑâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•گâ•‌
"""

import asyncio
import base64
import binascii
import io
import json
import os
import sqlite3
import time
import secrets
import logging
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp
from aiohttp import web
from dotenv import load_dotenv
from jinja2 import Template
from PIL import Image

load_dotenv()

# â”€â”€â”€ Config â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
BASE_DIR   = Path(__file__).parent
DATA_DIR   = BASE_DIR / "data"
DB_FILE    = DATA_DIR / "bot.db"
STATS_FILE = DATA_DIR / "stats.json"
SUBBOTS_FILE = DATA_DIR / "subbots.json"
SCHEDULED_FILE = DATA_DIR / "scheduled.json"
KB_FILE    = DATA_DIR / "knowledge.json"
FEATURES_FILE = DATA_DIR / "dynamic_features.json"
INSTRUCTIONS_FILE = DATA_DIR / "agent_instructions.json"

DASH_PASS  = os.getenv("DASH_PASSWORD", "")
OPENROUTER_KEY = os.getenv("OPENROUTER_API_KEY", "")
OPENROUTER_MODEL = os.getenv(
    "OPENROUTER_MODEL", "nvidia/nemotron-3-super-120b-a12b:free"
)
BOT_TOKEN  = os.getenv("BOT_TOKEN", "")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_VISION_MODEL = os.getenv("GEMINI_VISION_MODEL", "gemini-3.6-flash").strip()
VISION_CHANNEL_ID = os.getenv("VISION_CHANNEL_ID", "").strip()
VISION_SEND_ENABLED = os.getenv("VISION_SEND_ENABLED", "").strip().lower() in {"1", "true", "yes"}
ADMIN_ID   = os.getenv("ADMIN_ID", "8987852755")
_platform_config = os.getenv("PLATFORM_URL", "").strip()
try:
    _parsed_platform = urlsplit(_platform_config)
    PLATFORM_URL = (
        f"https://{_parsed_platform.netloc}"
        if _parsed_platform.scheme == "https"
        and _parsed_platform.hostname
        and not _parsed_platform.username
        and not _parsed_platform.password
        else ""
    )
except ValueError:
    PLATFORM_URL = ""
PLATFORM_NAV = (
    f'<a class="nav-a" href="{PLATFORM_URL}" target="_blank" rel="noopener">'
    '<span class="ni">ًںŒگ</span>ظ…ظ†طµط© ط®ط§ظ„ط¯</a>'
    if PLATFORM_URL
    else ""
)
logger = logging.getLogger("khaled-dashboard")

_sessions: dict = {}
_ws_clients: list = []


def _vision_channel_available() -> bool:
    if not VISION_SEND_ENABLED or not BOT_TOKEN or not VISION_CHANNEL_ID:
        return False
    try:
        return int(VISION_CHANNEL_ID) != 0
    except ValueError:
        return False


# â”€â”€â”€ Helpers â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
def _make_token():
    return secrets.token_hex(24)

def _is_auth(request: web.Request) -> bool:
    t = request.cookies.get("dash_token", "")
    if not t or t not in _sessions:
        return False
    if time.time() > _sessions[t]:
        del _sessions[t]
        return False
    _sessions[t] = time.time() + 7200
    return True

def _db():
    if not DB_FILE.exists():
        return None
    try:
        c = sqlite3.connect(str(DB_FILE), check_same_thread=False)
        c.row_factory = sqlite3.Row
        return c
    except:
        return None

def _load_json(path, default=None):
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except:
        pass
    return default if default is not None else {}

def _save_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")

def _get_stats() -> dict:
    stats  = _load_json(STATS_FILE, {})
    subs   = _load_json(SUBBOTS_FILE, {"bots": []})
    feat   = _load_json(FEATURES_FILE, {"features": []})

    user_count = 0
    msg_count  = 0
    recent_users = []
    recent_msgs  = []

    conn = _db()
    if conn:
        try:
            user_count = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            msg_count  = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
            rows = conn.execute(
                "SELECT uid, username, first_name, last_seen, msg_count FROM users ORDER BY last_seen DESC LIMIT 10"
            ).fetchall()
            recent_users = [dict(r) for r in rows]
            msgs = conn.execute(
                "SELECT uid, text, cmd, time FROM messages ORDER BY id DESC LIMIT 20"
            ).fetchall()
            recent_msgs = [dict(m) for m in msgs]
        except:
            pass
        finally:
            conn.close()

    bots = subs.get("bots", [])
    knowledge = _load_json(KB_FILE, {"patterns": [], "learned": []})

    return {
        "user_count":   user_count,
        "msg_count":    msg_count,
        "bot_count":    len(bots),
        "error_count":  stats.get("errors", 0),
        "today_visitors": stats.get("today_visitors", 0),
        "month_visitors": stats.get("month_visitors", 0),
        "voices":       stats.get("voices", 0),
        "videos":       stats.get("videos", 0),
        "songs":        stats.get("songs", 0),
        "start_time":   stats.get("start_time", ""),
        "bots":         bots,
        "recent_users": recent_users,
        "recent_msgs":  recent_msgs,
        "commands":     stats.get("commands", {}),
        "learn_count":  len(knowledge.get("learned", [])),
        "features":     feat.get("features", []),
        "feature_count": len(feat.get("features", [])),
    }

# â”€â”€â”€ AI â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
async def _ai_feature_agent(prompt: str, kind: str = "feature", public: bool = True) -> dict:
    system = """ط£ظ†طھ ظ…ط³ط§ط¹ط¯ طھظ‚ظ†ظٹ ظٹظƒطھط¨ ظ…ط³ظˆط¯ط© ظ…ظ‚طھط±ط­ ظ„ظ…ظٹط²ط© ط¨ظˆطھ Telegram ط¨ظ„ط؛ط© Python.
ظ„ط§ طھط¯ظ‘ط¹ظگ ط£ظ†ظƒ ط«ط¨ظ‘طھ ط§ظ„ظ…ظٹط²ط© ط£ظˆ ظپط¹ظ‘ظ„طھظ‡ط§. ط§ظ„ط´ظٹظپط±ط© ط§ظ„ظ†ط§طھط¬ط© ظ„ظ„ظ…ط±ط§ط¬ط¹ط© ظپظ‚ط· ظˆظ„ط§ طھظڈظ†ظپط° طھظ„ظ‚ط§ط¦ظٹط§ظ‹.
ط£ط¬ط¨ ط¨طھظ†ط³ظٹظ‚ JSON ظپظ‚ط·:
{"feature_name":"ط§ط³ظ… ط§ظ„ظ…ظٹط²ط©","description":"ظˆطµظپ","commands":["/cmd"],"code":"ظ…ط³ظˆط¯ط© ظƒظˆط¯ Python","status":"draft"}"""
    headers = {"Authorization": f"Bearer {OPENROUTER_KEY}", "Content-Type": "application/json"}
    instructions = _load_json(INSTRUCTIONS_FILE, {"instructions": []}).get("instructions", [])
    if instructions:
        system += "\nطھط¹ظ„ظٹظ…ط§طھ ط§ظ„ظ…ط§ظ„ظƒ ط§ظ„ط¥ط¶ط§ظپظٹط©:\n" + "\n".join(
            f"- {str(item.get('text', item))[:500]}" for item in instructions[-10:]
        )
    payload = {
        "model": OPENROUTER_MODEL,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": f"ط£ط¶ظپ ظ‡ط°ظ‡ ط§ظ„ظ…ظٹط²ط© ظ„ظ„ط¨ظˆطھ: {prompt}"}
        ],
        "max_tokens": 3000,
    }
    try:
        async with aiohttp.ClientSession() as sess:
            async with sess.post(
                "https://openrouter.ai/api/v1/chat/completions",
                json=payload, headers=headers,
                timeout=aiohttp.ClientTimeout(total=60)
            ) as r:
                if r.status == 200:
                    d = await r.json()
                    content = d.get("choices", [{}])[0].get("message", {}).get("content")
                    if isinstance(content, list):
                        content = "".join(
                            str(item.get("text", ""))
                            for item in content if isinstance(item, dict)
                        )
                    if not content:
                        raise ValueError("ط§ظ„ظ†ظ…ظˆط°ط¬ ط£ط¹ط§ط¯ ط§ط³طھط¬ط§ط¨ط© ظپط§ط±ط؛ط©")
                    import re
                    m = re.search(r'\{.*\}', content, re.DOTALL)
                    if m:
                        result = json.loads(m.group())
                    else:
                        result = json.loads(content)
                    feat = _load_json(FEATURES_FILE, {"features": []})
                    result["prompt"] = prompt
                    result["added_at"] = datetime.now().isoformat()
                    result["id"] = f"feat_{int(time.time())}"
                    result["active"] = False
                    result["runtime_enabled"] = False
                    result["status"] = "draft"
                    result["kind"] = kind
                    result["visibility"] = "all_users" if public else "owner"
                    feat["features"].append(result)
                    _save_json(FEATURES_FILE, feat)
                    return result
    except Exception as e:
        return {"error": str(e), "status": "failed", "feature_name": "ط®ط·ط£"}

async def _ai_chat(message: str) -> str:
    headers = {"Authorization": f"Bearer {OPENROUTER_KEY}", "Content-Type": "application/json"}
    instructions = _load_json(INSTRUCTIONS_FILE, {"instructions": []}).get("instructions", [])
    owner_rules = "\n".join(
        f"- {str(item.get('text', item))[:500]}" for item in instructions[-10:]
    )
    payload = {
        "model": OPENROUTER_MODEL,
        "messages": [
            {"role": "system", "content": (
                "ط£ظ†طھ ظ…ط³ط§ط¹ط¯ ظ„ظˆط­ط© طھط­ظƒظ… ط¨ظˆطھ ط®ط§ظ„ط¯. ط£ط¬ط¨ ط¨ط§ظ„ط¹ط±ط¨ظٹط© ط¨ظˆط¶ظˆط­ ظˆط§ط®طھطµط§ط±. "
                "ظ„ط§ طھط¯ظ‘ط¹ظگ طھظ†ظپظٹط° ط´ظٹط، ظ„ظ… ظٹط­ط¯ط« ظپط¹ظ„ظٹط§ظ‹ ظˆظ„ط§ طھط¹ط±ط¶ ط®ط·ظˆط§طھ ط§ظ„طھظپظƒظٹط±. "
                + ("\nطھط¹ظ„ظٹظ…ط§طھ ط§ظ„ظ…ط§ظ„ظƒ:\n" + owner_rules if owner_rules else "")
            )},
            {"role": "user", "content": message}
        ],
        "max_tokens": 1000
    }
    try:
        async with aiohttp.ClientSession() as sess:
            async with sess.post(
                "https://openrouter.ai/api/v1/chat/completions",
                json=payload, headers=headers,
                timeout=aiohttp.ClientTimeout(total=30)
            ) as r:
                if r.status == 200:
                    d = await r.json()
                    content = d.get("choices", [{}])[0].get("message", {}).get("content")
                    if isinstance(content, list):
                        content = "".join(
                            str(item.get("text", ""))
                            for item in content if isinstance(item, dict)
                        )
                    return content or "ظ„ظ… ظٹظڈط±ط¬ط¹ ط§ظ„ظ†ظ…ظˆط°ط¬ ظ†طµط§ظ‹."
    except:
        pass
    return "ط¹ط°ط±ط§ظ‹طŒ ط®ط·ط£ ظپظٹ ط§ظ„ط§طھطµط§ظ„."

async def _broadcast_msgs(text: str):
    sent, failed = 0, 0
    if not BOT_TOKEN:
        return sent, failed
    conn = _db()
    if conn:
        try:
            rows = conn.execute(
                "SELECT uid FROM message_consents WHERE revoked_at IS NULL"
            ).fetchall()
            async with aiohttp.ClientSession() as sess:
                for row in rows:
                    try:
                        async with sess.post(
                            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                            json={"chat_id": row["uid"], "text": text[:3500]}
                        ) as response:
                            result = await response.json(content_type=None)
                            if response.status == 200 and result.get("ok") is True:
                                sent += 1
                            else:
                                failed += 1
                        await asyncio.sleep(0.05)
                    except:
                        failed += 1
        finally:
            conn.close()
    return sent, failed

# â”€â”€â”€ HTML Pages â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
LOGIN_HTML = """<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>طھط³ط¬ظٹظ„ ط§ظ„ط¯ط®ظˆظ„ â€” ط¨ظˆطھ ط®ط§ظ„ط¯</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:'Segoe UI',sans-serif;background:linear-gradient(135deg,#0f0c29,#302b63,#24243e);min-height:100vh;display:flex;align-items:center;justify-content:center;direction:rtl}
.card{background:rgba(255,255,255,.08);backdrop-filter:blur(20px);border:1px solid rgba(255,255,255,.15);border-radius:24px;padding:48px 40px;width:100%;max-width:420px;box-shadow:0 25px 50px rgba(0,0,0,.5);animation:fadeIn .4s ease}
@keyframes fadeIn{from{opacity:0;transform:translateY(20px)}to{opacity:1;transform:translateY(0)}}
.logo{text-align:center;font-size:4rem;margin-bottom:16px}
h1{text-align:center;font-size:1.6rem;color:#fff;margin-bottom:6px}
.sub{text-align:center;color:#a0a0c0;font-size:.9rem;margin-bottom:32px}
label{display:block;color:#c5b4ff;font-size:.85rem;margin-bottom:8px;font-weight:600}
input[type=password]{width:100%;padding:14px 16px;background:rgba(255,255,255,.08);border:1px solid rgba(255,255,255,.2);border-radius:12px;color:#fff;font-size:1rem;outline:none;transition:.2s;direction:ltr;text-align:center;letter-spacing:2px}
input[type=password]:focus{border-color:#7c6bff;background:rgba(124,107,255,.1)}
.btn{width:100%;padding:14px;background:linear-gradient(135deg,#7c6bff,#a855f7);border:none;border-radius:12px;color:#fff;font-size:1rem;font-weight:700;cursor:pointer;transition:.2s;margin-top:20px}
.btn:hover{transform:translateY(-2px);box-shadow:0 8px 20px rgba(124,107,255,.4)}
.error{background:rgba(239,68,68,.15);border:1px solid rgba(239,68,68,.3);border-radius:10px;padding:12px;color:#f87171;text-align:center;font-size:.9rem;margin-bottom:16px}
.links{text-align:center;margin-top:24px}
.links a{color:#a78bfa;text-decoration:none;font-size:.85rem}
.links a:hover{text-decoration:underline}
.sep{color:#444;margin:0 8px}
</style>
</head>
<body>
<div class="card">
  <div class="logo">ًں¤–</div>
  <h1>ط¨ظˆطھ ط®ط§ظ„ط¯ ط§ظ„ط±ظ‚ظ…ظٹ</h1>
  <p class="sub">ظ„ظˆط­ط© ط§ظ„طھط­ظƒظ… ط§ظ„ظ…طھظƒط§ظ…ظ„ط©</p>
  {error_block}
  <form method="POST" action="/login">
    <label>ًں”گ ظƒظ„ظ…ط© ط§ظ„ظ…ط±ظˆط±</label>
    <input type="password" name="password" placeholder="ط£ط¯ط®ظ„ ظƒظ„ظ…ط© ط§ظ„ظ…ط±ظˆط±" required autofocus>
    <button type="submit" class="btn">ًںڑ€ ط¯ط®ظˆظ„</button>
  </form>
  <div class="links">
    <a href="https://t.me/khaleddigitalbot" target="_blank">ًں¤– ط§ظ„ط¨ظˆطھ</a>
  </div>
</div>
</body>
</html>"""

def _dashboard_html(s: dict) -> str:
    def esc(t): return str(t).replace("&","&amp;").replace("<","&lt;").replace(">","&gt;")

    bots_rows = "".join(
        f"<tr><td><b>{esc(b.get('name','?'))}</b></td>"
        f"<td><a href='https://t.me/{esc(b.get('username',''))}' target='_blank' style='color:#60a5fa'>@{esc(b.get('username','?'))}</a></td>"
        f"<td>{esc(b.get('owner','?'))}</td>"
        f"<td>{', '.join(b.get('features',[]))}</td>"
        f"<td>{str(b.get('created',''))[:10]}</td>"
        f"<td><span class='badge-green'>ًںں¢ ظ†ط´ط·</span></td></tr>"
        for b in s["bots"]
    ) or "<tr><td colspan='6' style='text-align:center;color:#666;padding:30px'>ظ„ط§ طھظˆط¬ط¯ ط¨ظˆطھط§طھ ظپط±ط¹ظٹط©</td></tr>"

    users_rows = "".join(
        f"<tr><td style='font-family:monospace;color:#888'>{esc(u.get('uid',''))}</td>"
        f"<td>{esc(u.get('first_name','') or '-')}</td>"
        f"<td style='color:#60a5fa'>{'@'+esc(u.get('username','')) if u.get('username') else '-'}</td>"
        f"<td>{str(u.get('last_seen',''))[:16]}</td>"
        f"<td><span class='badge-blue'>{esc(u.get('msg_count',0))}</span></td></tr>"
        for u in s["recent_users"]
    ) or "<tr><td colspan='5' style='text-align:center;color:#666;padding:20px'>ظ„ط§ ظٹظˆط¬ط¯ ظ…ط³طھط®ط¯ظ…ظˆظ†</td></tr>"

    msgs_html = "".join(
        f"<div class='feed-item'>"
        f"<div class='fi-icon {'fi-cmd' if m.get('cmd') else 'fi-msg'}'>"
        f"{'âڑ،' if m.get('cmd') else 'ًں’¬'}</div>"
        f"<div class='fi-text'><div class='fi-main'>{'ط±ط¯ ط§ظ„ط¨ظˆطھ: ' if m.get('cmd') == 'assistant' else ''}{esc((m.get('text') or m.get('cmd') or '---')[:80])}</div>"
        f"<div class='fi-time'>{str(m.get('time',''))[:16]} | ID: {esc(m.get('uid',''))}</div></div></div>"
        for m in s["recent_msgs"]
    )

    cmds_html = "".join(
        f"<div style='margin-bottom:10px'>"
        f"<div style='display:flex;justify-content:space-between;font-size:.85rem;margin-bottom:4px'>"
        f"<span>/{esc(cmd)}</span><span style='color:#7c6bff'>{cnt}</span></div>"
        f"<div style='height:5px;background:rgba(255,255,255,.07);border-radius:3px;overflow:hidden'>"
        f"<div style='height:100%;width:{min(cnt*2,100)}%;background:linear-gradient(90deg,#7c6bff,#a855f7);border-radius:3px'></div></div></div>"
        for cmd, cnt in s["commands"].items()
    )

    def _feat_card(f):
        fid = esc(f.get("id", ""))
        fname = esc(f.get("feature_name", "ظ…ظٹط²ط©"))
        fdesc = esc(f.get("description", ""))
        fdate = str(f.get("added_at", ""))[:10]
        status = "ظ…ط³ظˆط¯ط© ط؛ظٹط± ظ…ظپط¹ظ‘ظ„ط©" if not f.get("runtime_enabled") else "ظ…ظپط¹ظ‘ظ„ط©"
        cmds_tags = "".join("<span class='cmd-tag'>" + esc(c) + "</span>" for c in (f.get("commands") or []))
        return (
            "<div class='feat-card' id='fc-" + fid + "'>"
            "<div><b style='color:#fff'>" + fname + "</b>"
            "<p style='color:#888;font-size:.85rem;margin-top:4px'>" + fdesc + "</p>"
            "<span class='badge-blue'>" + status + "</span>"
            "<div style='margin-top:8px'>" + cmds_tags + "</div>"
            "<div style='color:#555;font-size:.75rem;margin-top:8px'>ًں“… " + fdate + "</div></div>"
            "<div style='display:flex;flex-direction:column;gap:6px'>"
            "<button class='btn-sm btn-blue' onclick='showCode(\"" + fid + "\")'>ًں“‹ ظƒظˆط¯</button>"
            "<button class='btn-sm btn-red' onclick='delFeat(\"" + fid + "\")'>ًں—‘ï¸ڈ ط­ط°ظپ</button>"
            "</div></div>"
        )
    feats_html = "".join(_feat_card(f) for f in s["features"]) if s["features"] else \
        "<div style='text-align:center;padding:40px;color:#555'><div style='font-size:3rem;margin-bottom:12px'>ًں§ </div><p>ظ„ظ… طھظڈط¶ظپ ظ…ظٹط²ط§طھ ط¨ط¹ط¯</p></div>"

    feats_json = json.dumps(s["features"], ensure_ascii=False)
    now = datetime.now().strftime("%Y/%m/%d %H:%M")

    return f"""<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>ظ„ظˆط­ط© ط§ظ„طھط­ظƒظ… â€” ط¨ظˆطھ ط®ط§ظ„ط¯</title>
<style>
:root{{--bg:#0f0c29;--bg2:#1a1740;--card:rgba(255,255,255,.06);--border:rgba(255,255,255,.1);--purple:#7c6bff;--green:#4ade80;--red:#f87171;--blue:#60a5fa;--text:#e2e0ff;--muted:#9090b0}}
*{{box-sizing:border-box;margin:0;padding:0}}
body{{font-family:'Segoe UI',sans-serif;background:var(--bg);color:var(--text);direction:rtl;display:flex;min-height:100vh}}
.sidebar{{width:260px;min-height:100vh;background:rgba(0,0,0,.35);border-left:1px solid var(--border);position:fixed;right:0;top:0;z-index:100;display:flex;flex-direction:column}}
.s-logo{{padding:24px 20px;border-bottom:1px solid var(--border);display:flex;align-items:center;gap:12px}}
.s-logo .icon{{font-size:2rem}}.s-logo h2{{font-size:.95rem;font-weight:700;color:#fff}}.s-logo small{{color:var(--muted);font-size:.75rem}}
nav{{flex:1;padding:14px 10px;overflow-y:auto}}
.nav-a{{display:flex;align-items:center;gap:10px;padding:10px 14px;border-radius:10px;cursor:pointer;margin-bottom:4px;color:var(--muted);font-size:.88rem;transition:.15s;text-decoration:none;border:none;background:none;width:100%;text-align:right}}
.nav-a:hover,.nav-a.active{{background:rgba(124,107,255,.15);color:#fff}}
.nav-a.active{{color:var(--purple)}}.nav-a .ni{{font-size:1rem;width:22px;text-align:center}}
.s-foot{{padding:14px;border-top:1px solid var(--border)}}
.dot{{width:8px;height:8px;border-radius:50%;background:var(--green);display:inline-block;animation:pulse 2s infinite;margin-left:5px}}
@keyframes pulse{{0%,100%{{opacity:1}}50%{{opacity:.3}}}}
.main{{margin-right:260px;flex:1;padding:28px;min-height:100vh}}
.topbar{{display:flex;justify-content:space-between;align-items:center;margin-bottom:28px}}
.topbar h1{{font-size:1.35rem;font-weight:700;color:#fff}}.topbar .meta{{color:var(--muted);font-size:.82rem;margin-top:4px}}
.top-actions{{display:flex;gap:10px}}
.btn{{padding:9px 18px;border-radius:10px;border:none;cursor:pointer;font-size:.85rem;font-weight:600;color:#fff;transition:.15s}}
.btn-primary{{background:linear-gradient(135deg,var(--purple),#a855f7)}}.btn-primary:hover{{opacity:.9;transform:translateY(-1px)}}
.btn-outline{{background:transparent;border:1px solid var(--border);color:var(--muted)}}.btn-outline:hover{{border-color:var(--purple);color:#fff}}
.btn-danger{{background:rgba(239,68,68,.15);border:1px solid rgba(239,68,68,.3);color:var(--red)}}
.btn-sm{{padding:5px 10px;border-radius:8px;border:none;cursor:pointer;font-size:.78rem;font-weight:600;color:#fff}}
.btn-blue{{background:rgba(96,165,250,.2);color:var(--blue);border:1px solid rgba(96,165,250,.3)}}
.btn-red{{background:rgba(248,113,113,.15);color:var(--red);border:1px solid rgba(248,113,113,.3)}}
.grid{{display:grid;gap:14px;margin-bottom:22px}}
.g4{{grid-template-columns:repeat(4,1fr)}}.g3{{grid-template-columns:repeat(3,1fr)}}.g2{{grid-template-columns:repeat(2,1fr)}}
.stat-c{{background:var(--card);border:1px solid var(--border);border-radius:14px;padding:20px;transition:.2s}}
.stat-c:hover{{background:rgba(255,255,255,.1);transform:translateY(-2px)}}
.stat-c .ic{{font-size:1.7rem;margin-bottom:10px}}.stat-c .num{{font-size:2rem;font-weight:800;color:#fff}}.stat-c .lbl{{color:var(--muted);font-size:.8rem;margin-top:4px}}
.section{{display:none;background:var(--card);border:1px solid var(--border);border-radius:14px;padding:22px;margin-bottom:18px;animation:fadeIn .3s ease}}
.section.active{{display:block}}
@keyframes fadeIn{{from{{opacity:0}}to{{opacity:1}}}}
.sec-title{{font-size:.95rem;font-weight:700;color:#c5b4ff;margin-bottom:16px;padding-bottom:10px;border-bottom:1px solid var(--border);display:flex;justify-content:space-between;align-items:center}}
table{{width:100%;border-collapse:collapse;font-size:.87rem}}
th{{padding:10px 12px;text-align:right;color:var(--purple);font-weight:600;background:rgba(124,107,255,.08);border-bottom:1px solid var(--border)}}
td{{padding:10px 12px;border-bottom:1px solid rgba(255,255,255,.04);color:var(--text)}}
tr:last-child td{{border-bottom:none}}
tr:hover td{{background:rgba(255,255,255,.03)}}
.badge-green{{background:rgba(74,222,128,.15);color:var(--green);padding:3px 10px;border-radius:20px;font-size:.75rem;font-weight:600}}
.badge-blue{{background:rgba(96,165,250,.15);color:var(--blue);padding:3px 10px;border-radius:20px;font-size:.75rem;font-weight:600}}
.feed{{max-height:340px;overflow-y:auto}}
.feed-item{{display:flex;gap:12px;padding:10px 0;border-bottom:1px solid rgba(255,255,255,.04)}}
.feed-item:last-child{{border-bottom:none}}
.fi-icon{{width:30px;height:30px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:.85rem;flex-shrink:0}}
.fi-msg{{background:rgba(96,165,250,.15)}}.fi-cmd{{background:rgba(124,107,255,.15)}}
.fi-main{{color:var(--text);font-size:.85rem}}.fi-time{{color:var(--muted);font-size:.75rem;margin-top:2px}}
.prompt-box{{background:rgba(124,107,255,.05);border:1px solid rgba(124,107,255,.2);border-radius:14px;padding:22px}}
textarea{{width:100%;background:rgba(0,0,0,.3);border:1px solid var(--border);border-radius:10px;color:#fff;padding:14px;font-size:.93rem;resize:vertical;min-height:90px;direction:rtl;font-family:inherit;outline:none;transition:.2s}}
textarea:focus{{border-color:var(--purple)}}
.prompt-result{{margin-top:14px;background:rgba(0,0,0,.3);border:1px solid var(--border);border-radius:10px;padding:16px;font-size:.85rem;line-height:1.8;display:none;max-height:380px;overflow-y:auto}}
.feat-card{{background:rgba(255,255,255,.05);border:1px solid var(--border);border-radius:12px;padding:16px;margin-bottom:12px;display:flex;justify-content:space-between;align-items:flex-start;gap:12px}}
.cmd-tag{{background:rgba(124,107,255,.15);color:var(--purple);padding:2px 8px;border-radius:6px;font-size:.75rem;font-family:monospace;margin-left:4px}}
.chat-msgs{{height:260px;overflow-y:auto;padding:12px;background:rgba(0,0,0,.2);border-radius:10px;margin-bottom:12px}}
.cmsg{{margin-bottom:12px;max-width:82%}}
.cmsg.user{{margin-right:auto}}.cmsg.bot{{margin-left:auto;text-align:right}}
.cbubble{{display:inline-block;padding:10px 14px;border-radius:12px;font-size:.87rem;line-height:1.5}}
.cmsg.user .cbubble{{background:rgba(124,107,255,.3);color:#fff}}.cmsg.bot .cbubble{{background:rgba(255,255,255,.08);color:var(--text)}}
.chat-row{{display:flex;gap:10px}}
.chat-row input{{flex:1;background:rgba(255,255,255,.07);border:1px solid var(--border);border-radius:10px;color:#fff;padding:10px 14px;font-size:.87rem;outline:none}}
.chat-row input:focus{{border-color:var(--purple)}}
#toast{{position:fixed;bottom:22px;left:22px;z-index:9999;background:#1a1740;border:1px solid var(--border);border-radius:12px;padding:12px 18px;color:#fff;font-size:.87rem;box-shadow:0 10px 30px rgba(0,0,0,.5);transform:translateY(100px);opacity:0;transition:.3s;max-width:300px}}
#toast.show{{transform:translateY(0);opacity:1}}
#toast.ok{{border-color:var(--green);background:rgba(74,222,128,.08)}}
#toast.err{{border-color:var(--red);background:rgba(248,113,113,.08)}}
.spin{{display:inline-block;width:14px;height:14px;border:2px solid rgba(255,255,255,.3);border-top-color:#fff;border-radius:50%;animation:spin .7s linear infinite;vertical-align:middle;margin-right:4px}}
@keyframes spin{{to{{transform:rotate(360deg)}}}}
#code-modal{{display:none;position:fixed;inset:0;background:rgba(0,0,0,.82);z-index:200;align-items:center;justify-content:center}}
#code-modal .modal-inner{{background:#1a1740;border:1px solid var(--border);border-radius:16px;padding:22px;max-width:780px;width:94%;max-height:78vh;overflow-y:auto}}
pre{{background:rgba(0,0,0,.5);padding:14px;border-radius:8px;font-size:.78rem;color:#a5f3fc;overflow-x:auto;white-space:pre-wrap}}
select{{background:rgba(255,255,255,.07);border:1px solid var(--border);border-radius:10px;color:var(--text);padding:8px 12px;font-size:.85rem;cursor:pointer;outline:none}}
::-webkit-scrollbar{{width:4px}}::-webkit-scrollbar-thumb{{background:rgba(124,107,255,.3);border-radius:2px}}
@media(max-width:800px){{.sidebar{{width:0;overflow:hidden}}.main{{margin-right:0}}.g4,.g3{{grid-template-columns:repeat(2,1fr)}}}}
</style>
</head>
<body>
<aside class="sidebar">
  <div class="s-logo"><div class="icon">ًں¤–</div><div><h2>ط¨ظˆطھ ط®ط§ظ„ط¯ ط§ظ„ط±ظ‚ظ…ظٹ</h2><small>ظ„ظˆط­ط© طھط­ظƒظ… ط®ط§طµط©</small></div></div>
  <nav>
    <button class="nav-a active" onclick="show('overview',this)"><span class="ni">ًں“ٹ</span>ظ„ظˆط­ط© ط§ظ„ظ…ط¹ظ„ظˆظ…ط§طھ</button>
    <button class="nav-a" onclick="show('bots',this)"><span class="ni">ًں¤–</span>ط§ظ„ط¨ظˆطھط§طھ ط§ظ„ظپط±ط¹ظٹط©</button>
    <button class="nav-a" onclick="show('users',this)"><span class="ni">ًں‘¥</span>ط§ظ„ظ…ط³طھط®ط¯ظ…ظˆظ†</button>
    <button class="nav-a" onclick="show('messages',this)"><span class="ni">ًں’¬</span>ط§ظ„ط±ط³ط§ط¦ظ„</button>
    <button class="nav-a" onclick="show('prompt',this)"><span class="ni">ًں§ </span>ظˆظƒظٹظ„ ط§ظ„ط°ظƒط§ط،</button>
    <button class="nav-a" onclick="show('features',this)"><span class="ni">âڑ،</span>ط§ظ„ظ…ظٹط²ط§طھ ط§ظ„ظ…ظڈط¶ط§ظپط©</button>
    <button class="nav-a" onclick="show('broadcast',this)"><span class="ni">ًں“¢</span>ط§ظ„ط¨ط«</button>
    <button class="nav-a" onclick="show('assistant',this)"><span class="ni">ًں’،</span>ط§ظ„ظ…ط³ط§ط¹ط¯ ط§ظ„ط°ظƒظٹ</button>
    <a class="nav-a" href="/vision"><span class="ni">ًں‘پï¸ڈ</span>ط§ظ„ط±ط¤ظٹط© ظˆط§ظ„ظƒط§ظ…ظٹط±ط§</a>
    {PLATFORM_NAV}
    <a class="nav-a" href="https://t.me/khaleddigitalbot" target="_blank"><span class="ni">ًں“¨</span>ط§ظ„ط¨ظˆطھ ط§ظ„ط±ط¦ظٹط³ظٹ</a>
  </nav>
  <div class="s-foot">
    <div style="color:var(--muted);font-size:.75rem;margin-bottom:8px">ط¢ط®ط± طھط­ط¯ظٹط«: <span id="lu">--</span></div>
    <a href="/logout" style="display:block;text-align:center;text-decoration:none;background:transparent;border:1px solid var(--border);color:var(--muted);border-radius:10px;padding:8px;font-size:.82rem">ًںڑھ ط®ط±ظˆط¬</a>
  </div>
</aside>

<main class="main">
  <div class="topbar">
    <div><h1 id="pg-title">ًں“ٹ ظ„ظˆط­ط© ط§ظ„ظ…ط¹ظ„ظˆظ…ط§طھ</h1><div class="meta">{now} | ط§ظ„ظ…ط±ط¬ط¹ظٹط© ط§ظ„ط£ط³ط§ط³ظٹط©: ط§ظ„ظ…ظ‡ظ†ط¯ط³ ط®ط§ظ„ط¯</div></div>
    <div class="top-actions">
      <button class="btn btn-outline" onclick="refresh()">ًں”„ طھط­ط¯ظٹط«</button>
      <button class="btn btn-primary" onclick="show('prompt',null)">âœ¨ ط¥ط¶ط§ظپط© ظ…ظٹط²ط©</button>
    </div>
  </div>

  <!-- Overview -->
  <div id="sec-overview" class="section active">
    <div class="grid g4" id="cards">
      <div class="stat-c"><div class="ic">ًں‘¥</div><div class="num" id="s-u">{s["user_count"]}</div><div class="lbl">ط§ظ„ظ…ط³طھط®ط¯ظ…ظˆظ†</div></div>
      <div class="stat-c"><div class="ic">ًں’¬</div><div class="num" id="s-m">{s["msg_count"]}</div><div class="lbl">ط§ظ„ط±ط³ط§ط¦ظ„</div></div>
      <div class="stat-c"><div class="ic">ًں¤–</div><div class="num" id="s-b">{s["bot_count"]}</div><div class="lbl">ط§ظ„ط¨ظˆطھط§طھ ط§ظ„ظپط±ط¹ظٹط©</div></div>
      <div class="stat-c"><div class="ic">âڑ،</div><div class="num" id="s-f">{s["feature_count"]}</div><div class="lbl">ظ…ط³ظˆط¯ط§طھ ط§ظ„ظ…ظٹط²ط§طھ</div></div>
      <div class="stat-c"><div class="ic">ًں“…</div><div class="num" id="s-tv">{s["today_visitors"]}</div><div class="lbl">ط²ظˆط§ط± ط§ظ„ظٹظˆظ…</div></div>
      <div class="stat-c"><div class="ic">ًں—“ï¸ڈ</div><div class="num" id="s-mv">{s["month_visitors"]}</div><div class="lbl">ط²ظˆط§ط± ط§ظ„ط´ظ‡ط±</div></div>
      <div class="stat-c"><div class="ic">ًں§ </div><div class="num" id="s-l">{s["learn_count"]}</div><div class="lbl">ظ…ط¹ظ„ظˆظ…ط§طھ طھط¹ظ„ظ‘ظ…ظ‡ط§</div></div>
      <div class="stat-c"><div class="ic">âڑ ï¸ڈ</div><div class="num" id="s-e">{s["error_count"]}</div><div class="lbl">ط£ط®ط·ط§ط،</div></div>
    </div>
    <div class="grid g2">
      <div>
        <div style="font-size:.95rem;font-weight:700;color:#c5b4ff;margin-bottom:12px">ًں“، ط¢ط®ط± ط§ظ„ظ†ط´ط§ط·ط§طھ</div>
        <div class="feed" id="feed">{msgs_html}</div>
      </div>
      <div>
        <div style="font-size:.95rem;font-weight:700;color:#c5b4ff;margin-bottom:12px">ًں“ٹ ط§ظ„ط£ظˆط§ظ…ط±</div>
        <div id="cmds">{cmds_html}</div>
      </div>
    </div>
  </div>

  <!-- Bots -->
  <div id="sec-bots" class="section">
    <div class="sec-title">ًں¤– ط§ظ„ط¨ظˆطھط§طھ ط§ظ„ظپط±ط¹ظٹط© <span class="badge-blue">{s["bot_count"]} ط¨ظˆطھ</span></div>
    <table><tr><th>ط§ظ„ط§ط³ظ…</th><th>ط§ظ„ظ…ط¹ط±ظپ</th><th>ط§ظ„ظ…ط§ظ„ظƒ</th><th>ط§ظ„ظ…ظٹط²ط§طھ</th><th>ط§ظ„طھط§ط±ظٹط®</th><th>ط§ظ„ط­ط§ظ„ط©</th></tr>
    {bots_rows}</table>
    <div style="margin-top:14px;padding:14px;background:rgba(124,107,255,.05);border:1px solid rgba(124,107,255,.15);border-radius:10px;font-size:.85rem;color:var(--muted)">
      ًں’، ظ„ط¥ظ†ط´ط§ط، ط¨ظˆطھ ظپط±ط¹ظٹ ط¬ط¯ظٹط¯طŒ ط§ط³طھط®ط¯ظ… <code style="color:var(--purple)">/createbot</code> ظپظٹ ط§ظ„ط¨ظˆطھطŒ ط£ظˆ ط§ط·ظ„ط¨ ظ…ظ† ظˆظƒظٹظ„ ط§ظ„ط°ظƒط§ط، ط¥ظ†ط´ط§ط،ظ‡.
    </div>
  </div>

  <!-- Users -->
  <div id="sec-users" class="section">
    <div class="sec-title">ًں‘¥ ط§ظ„ظ…ط³طھط®ط¯ظ…ظˆظ† <button class="btn btn-outline" onclick="loadUsers()" style="font-size:.8rem;padding:6px 12px">ًں”„</button></div>
    <table id="users-t"><tr><th>ط§ظ„ظ…ط¹ط±ظپ</th><th>ط§ظ„ط§ط³ظ…</th><th>ط§ظ„ظٹظˆط²ط±ظ†ظٹظ…</th><th>ط¢ط®ط± ط¸ظ‡ظˆط±</th><th>ط§ظ„ط±ط³ط§ط¦ظ„</th></tr>{users_rows}</table>
  </div>

  <!-- Messages -->
  <div id="sec-messages" class="section">
    <div class="sec-title">ًں’¬ ط¢ط®ط± ط§ظ„ط±ط³ط§ط¦ظ„ <button class="btn btn-outline" onclick="loadMsgs()" style="font-size:.8rem;padding:6px 12px">ًں”„</button></div>
    <div class="feed" id="msgs-feed" style="max-height:480px">{msgs_html}</div>
  </div>

  <!-- Prompt -->
  <div id="sec-prompt" class="section">
    <div class="sec-title">ًں§  ظˆظƒظٹظ„ ط§ظ„ط°ظƒط§ط، ط§ظ„ط§طµط·ظ†ط§ط¹ظٹ â€” ظ…ط³ظˆط¯ط§طھ ط§ظ„ظ…ظٹط²ط§طھ</div>
    <div class="prompt-box">
      <p style="color:var(--muted);font-size:.85rem;margin-bottom:12px">ظٹظˆظ„ظ‘ط¯ ط§ظ„ظˆظƒظٹظ„ ظ…ط³ظˆط¯ط© ظƒظˆط¯ ظ„ظ„ظ…ط±ط§ط¬ط¹ط©. ظ„ط§ طھظڈظپط¹ظ‘ظ„ ط§ظ„ظ…ظٹط²ط© طھظ„ظ‚ط§ط¦ظٹط§ظ‹ ط­طھظ‰ طھظڈط¯ظ…ط¬ ظˆطھظڈط®طھط¨ط± ظپظٹ ط§ظ„ط¨ظˆطھ.</p>
      <textarea id="p-input" placeholder="ظ…ط«ط§ظ„: ط£ط¶ظپ ط£ظ…ط± /jokes ظٹظڈط±ط³ظ„ ظ†ظƒطھط© ط¹ط±ط¨ظٹط©&#10;ط£ظˆ: ط§ط¬ط¹ظ„ ط§ظ„ط¨ظˆطھ ظٹط±ط³ظ„ طھظ‚ط±ظٹط± ظٹظˆظ…ظٹ ظ„ظ„ظ‚ظ†ط§ط©&#10;ط£ظˆ: ط£ط¶ظپ ط¨ظˆطھ ظ…طھط®طµطµ ظ„ظ„ط·ظ„ط§ط¨"></textarea>
      <div style="display:flex;gap:10px;margin-top:12px;flex-wrap:wrap;align-items:center">
        <button class="btn btn-primary" onclick="doPrompt()" id="p-btn">âœ¨ ط¥ظ†ط´ط§ط، ظ…ط³ظˆط¯ط©</button>
        <button class="btn btn-outline" onclick="quickFeature('service')">â‍• ط¥ط¶ط§ظپط© ط®ط¯ظ…ط©</button>
        <button class="btn btn-outline" onclick="quickFeature('feature')">ًں§© ط¥ط¶ط§ظپط© ط®ط§طµظٹط©</button>
        <button class="btn btn-outline" onclick="quickFeature('agent')">ًں¤– ط¥ط¶ط§ظپط© ظˆظƒظٹظ„</button>
        <button class="btn btn-outline" onclick="teachAgent()">ًں“ڑ طھظ„ظ‚ظٹظ† ط§ظ„ظˆظƒظٹظ„</button>
        <button class="btn btn-outline" onclick="quickFeature('public')">ًں“£ ظ…ظٹط²ط© طھط¸ظ‡ط± ظ„ظ„ط¬ظ…ظٹط¹</button>
        <button class="btn btn-outline" onclick="document.getElementById('p-input').value=''">ًں—‘ï¸ڈ ظ…ط³ط­</button>
        <select id="p-tpl" onchange="fillTpl(this)">
          <option value="">âڑ، ظ‚ظˆط§ظ„ط¨ ط³ط±ظٹط¹ط©...</option>
          <option value="ط£ط¶ظپ ط£ظ…ط± /dailytip ظٹظڈط±ط³ظ„ ظ†طµظٹط­ط© ظٹظˆظ…ظٹط© ظ…ظپظٹط¯ط© ط¨ط§ظ„ط¹ط±ط¨ظٹط©">ًں“Œ ظ†طµط§ط¦ط­ ظٹظˆظ…ظٹط©</option>
          <option value="ط£ط¶ظپ ظ…ظٹط²ط© طھط­ظ„ظٹظ„ ط§ظ„ظ†طµظˆطµ ط§ظ„ط¹ط±ط¨ظٹط©">ًں”چ طھط­ظ„ظٹظ„ ظ†طµظˆطµ</option>
          <option value="ط£ط¶ظپ ظ†ط¸ط§ظ… ظ†ظ‚ط§ط· ظˆظ…ظƒط§ظپط¢طھ ظ„ظ„ظ…ط³طھط®ط¯ظ…ظٹظ† ط§ظ„ظ†ط´ط·ظٹظ†">ًںڈ† ظ†ط¸ط§ظ… ظ†ظ‚ط§ط·</option>
          <option value="ط£ط¶ظپ ط£ظ…ط± /weather ظٹط¹ط±ط¶ ط­ط§ظ„ط© ط§ظ„ط·ظ‚ط³ ظ„ط£ظٹ ظ…ط¯ظٹظ†ط©">ًںŒ¤ï¸ڈ ط­ط§ظ„ط© ط§ظ„ط·ظ‚ط³</option>
          <option value="ط£ط¶ظپ ظ‚طµطµ ظˆط±ظˆط§ظٹط§طھ ط¹ط±ط¨ظٹط© ظٹظˆظ…ظٹط©">ًں“ڑ ظ‚طµطµ ظٹظˆظ…ظٹط©</option>
          <option value="ط£ط¶ظپ ظ…ظٹط²ط© طھظˆظ„ظٹط¯ طµظˆط± ط¨ط§ظ„ط°ظƒط§ط، ط§ظ„ط§طµط·ظ†ط§ط¹ظٹ ظ…ط¹ ظˆطµظپ ط¹ط±ط¨ظٹ">ًںژ¨ طھظˆظ„ظٹط¯ طµظˆط±</option>
        </select>
      </div>
      <p style="color:var(--muted);font-size:.78rem;margin-top:10px">
        ط§ظ„طھط¹ظ„ظٹظ…ط§طھ ط§ظ„ظ…ط­ظپظˆط¸ط© طھظڈط¶ط§ظپ ط¥ظ„ظ‰ ط³ظٹط§ظ‚ ط±ط¯ظˆط¯ ط§ظ„ظˆظƒظٹظ„. ظ…ط³ظˆط¯ط§طھ ط§ظ„ظ…ظٹط²ط§طھ ظ„ط§ طھط¹ظ…ظ„ ظƒط£ظˆط§ظ…ط± ط­طھظ‰ ظٹط¯ظ…ط¬ظ‡ط§ ط§ظ„ظ…ط§ظ„ظƒ ظˆظٹط®طھط¨ط±ظ‡ط§.
      </p>
      <div class="prompt-result" id="p-result"><div id="p-content"></div></div>
    </div>
  </div>

  <!-- Features -->
  <div id="sec-features" class="section">
    <div class="sec-title">âڑ، ط§ظ„ظ…ظٹط²ط§طھ ط§ظ„ظ…ظڈط¶ط§ظپط© <button class="btn btn-outline" onclick="loadFeats()" style="font-size:.8rem;padding:6px 12px">ًں”„</button></div>
    <div id="feats-list">{feats_html}</div>
  </div>

  <!-- Broadcast -->
  <div id="sec-broadcast" class="section">
    <div class="sec-title">ًں“¢ ط¨ط« ط±ط³ط§ظ„ط© ظ„ط¬ظ…ظٹط¹ ط§ظ„ظ…ط³طھط®ط¯ظ…ظٹظ†</div>
    <div style="padding:20px;background:rgba(255,255,255,.04);border-radius:12px">
      <p style="color:var(--muted);font-size:.85rem;margin-bottom:12px">âڑ ï¸ڈ ط³طھظڈط±ط³ظ„ ظ„ط¬ظ…ظٹط¹ ط§ظ„ظ…ط³طھط®ط¯ظ…ظٹظ†.</p>
      <textarea id="bc-text" placeholder="ظ†طµ ط±ط³ط§ظ„ط© ط§ظ„ط¨ط«..."></textarea>
      <div style="display:flex;gap:10px;margin-top:12px;align-items:center">
        <button class="btn btn-primary" onclick="doBroadcast()" id="bc-btn">ًں“¢ ط¥ط±ط³ط§ظ„</button>
        <button class="btn btn-outline" onclick="sendToMe()">ًں“¨ ط¥ط±ط³ط§ظ„ظٹظ‘ ظپظ‚ط· (ط§ط®طھط¨ط§ط±)</button>
        <span id="bc-res" style="color:var(--green);font-size:.85rem"></span>
      </div>
    </div>
  </div>

  <!-- Assistant -->
  <div id="sec-assistant" class="section">
    <div class="sec-title">ًں’، ط§ظ„ظ…ط³ط§ط¹ط¯ ط§ظ„ط°ظƒظٹ</div>
    <div class="chat-msgs" id="chat-msgs">
      <div class="cmsg bot"><div class="cbubble">ًں‘‹ ظ…ط±ط­ط¨ط§ظ‹! ط£ظ†ط§ ظ…ط³ط§ط¹ط¯ظƒ ط§ظ„ط°ظƒظٹ ظ„ظ„ظˆط­ط© ط§ظ„طھط­ظƒظ….</div></div>
    </div>
    <div class="chat-row">
      <input type="text" id="chat-in" placeholder="ط§ط³ط£ظ„ ط£ظٹ ط´ظٹط،..." onkeypress="if(event.key==='Enter')sendChat()">
      <button class="btn btn-primary" onclick="sendChat()">ط¥ط±ط³ط§ظ„</button>
    </div>
  </div>
</main>

<!-- Code Modal -->
<div id="code-modal">
  <div class="modal-inner">
    <div style="display:flex;justify-content:space-between;margin-bottom:14px">
      <strong style="color:var(--purple)">ًں“‹ ظƒظˆط¯ ط§ظ„ظ…ظٹط²ط©</strong>
      <button onclick="document.getElementById('code-modal').style.display='none'" style="background:none;border:none;color:var(--muted);cursor:pointer;font-size:1.2rem">âœ•</button>
    </div>
    <pre id="modal-code"></pre>
  </div>
</div>

<div id="toast"></div>

<script>
const featsData = {feats_json};
const sectionTitles = {{overview:'ًں“ٹ ظ„ظˆط­ط© ط§ظ„ظ…ط¹ظ„ظˆظ…ط§طھ',bots:'ًں¤– ط§ظ„ط¨ظˆطھط§طھ',users:'ًں‘¥ ط§ظ„ظ…ط³طھط®ط¯ظ…ظˆظ†',messages:'ًں’¬ ط§ظ„ط±ط³ط§ط¦ظ„',prompt:'ًں§  ظˆظƒظٹظ„ ط§ظ„ط°ظƒط§ط،',features:'âڑ، ط§ظ„ظ…ظٹط²ط§طھ',broadcast:'ًں“¢ ط§ظ„ط¨ط«',assistant:'ًں’، ط§ظ„ظ…ط³ط§ط¹ط¯'}};

// â”€â”€ Nav â”€â”€
function show(name, btn) {{
  document.querySelectorAll('.section').forEach(s => s.classList.remove('active'));
  document.getElementById('sec-'+name).classList.add('active');
  document.querySelectorAll('.nav-a').forEach(n => n.classList.remove('active'));
  if(btn) btn.classList.add('active');
  const t = sectionTitles[name];
  if(t) document.getElementById('pg-title').textContent = t;
}}

// â”€â”€ WebSocket â”€â”€
let ws, wsr = 0;
function wsConnect() {{
  const proto = location.protocol==='https:'?'wss:':'ws:';
  ws = new WebSocket(`${{proto}}//${{location.host}}/ws`);
  ws.onopen = () => {{ wsr=0; }};
  ws.onmessage = e => {{
    const msg = JSON.parse(e.data);
    if(msg.type==='stats') updateStats(msg.data);
  }};
  ws.onclose = () => {{ setTimeout(()=>{{ if(wsr<10){{ wsr++; wsConnect(); }} }},3000); }};
}}
wsConnect();
setInterval(()=>{{ if(ws&&ws.readyState===1) ws.send('ping'); }},25000);

function updateStats(d) {{
  document.getElementById('s-u').textContent  = d.user_count  ??'-';
  document.getElementById('s-m').textContent  = d.msg_count   ??'-';
  document.getElementById('s-b').textContent  = d.bot_count   ??'-';
  document.getElementById('s-f').textContent  = d.feature_count??'-';
  document.getElementById('s-tv').textContent = d.today_visitors??'-';
  document.getElementById('s-mv').textContent = d.month_visitors??'-';
  document.getElementById('s-l').textContent  = d.learn_count  ??'-';
  document.getElementById('s-e').textContent  = d.error_count  ??'-';
  document.getElementById('lu').textContent = new Date().toLocaleTimeString('ar');
  if(d.recent_msgs) {{
    document.getElementById('feed').innerHTML = d.recent_msgs.slice(0,15).map(m=>
      `<div class="feed-item"><div class="fi-icon ${{m.cmd?'fi-cmd':'fi-msg'}}">${{m.cmd?'âڑ،':'ًں’¬'}}</div><div class="fi-text"><div class="fi-main">${{m.cmd==='assistant'?'ط±ط¯ ط§ظ„ط¨ظˆطھ: ':''}}${{esc((m.text||m.cmd||'---').substring(0,70))}}</div><div class="fi-time">${{(m.time||'').substring(0,16)}} | ${{m.uid}}</div></div></div>`
    ).join('');
  }}
}}

function esc(s){{ return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;'); }}

// â”€â”€ Refresh â”€â”€
async function refresh() {{
  try {{
    const r = await fetch('/api/stats');
    updateStats(await r.json());
    toast('âœ… طھظ… ط§ظ„طھط­ط¯ظٹط«','ok');
  }} catch{{ toast('â‌Œ ظپط´ظ„ ط§ظ„طھط­ط¯ظٹط«','err'); }}
}}
setInterval(refresh, 30000);

// â”€â”€ Prompt â”€â”€
async function doPrompt() {{
  const txt = document.getElementById('p-input').value.trim();
  if(!txt){{ toast('âڑ ï¸ڈ ط£ط¯ط®ظ„ ط§ظ„ط·ظ„ط¨','err'); return; }}
  const btn = document.getElementById('p-btn');
  btn.disabled=true; btn.innerHTML='<span class="spin"></span>ط¬ط§ط±ظٹ ط§ظ„ظ…ط¹ط§ظ„ط¬ط©...';
  try {{
    const r = await fetch('/api/prompt',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{prompt:txt}})}});
    const d = await r.json();
    const res = document.getElementById('p-result');
    const ct  = document.getElementById('p-content');
    if(d.error) {{ ct.innerHTML=`<span style="color:var(--red)">â‌Œ ${{esc(d.error)}}</span>`; }}
    else {{
      ct.innerHTML = `<b style="color:#fff">ًں“Œ ${{esc(d.feature_name||'ظ…ظٹط²ط©')}}</b><p style="color:var(--muted);margin:6px 0">${{esc(d.description||'')}}</p>`
        + (d.commands||[]).map(c=>`<span class="cmd-tag">${{esc(c)}}</span>`).join('')
       + `<span class="badge-blue">ظ…ط³ظˆط¯ط© ط؛ظٹط± ظ…ظپط¹ظ‘ظ„ط©</span><details style="margin-top:10px"><summary style="cursor:pointer;color:var(--purple)">ًں‘پï¸ڈ ظ…ط³ظˆط¯ط© ط§ظ„ظƒظˆط¯</summary><pre>${{esc(d.code||'')}}</pre></details>`;
      featsData.push(d);
      toast('âœ… ط­ظڈظپط¸طھ ط§ظ„ظ…ط³ظˆط¯ط© ظ„ظ„ظ…ط±ط§ط¬ط¹ط©ط› ظ„ظ… طھظڈظپط¹ظ‘ظ„.','ok');
    }}
    res.style.display='block';
  }} catch(e){{ toast('â‌Œ ط®ط·ط£ ظپظٹ ط§ظ„ط§طھطµط§ظ„','err'); }}
  finally{{ btn.disabled=false; btn.innerHTML='âœ¨ طھظ†ظپظٹط° ط§ظ„ط·ظ„ط¨'; }}
}}
function fillTpl(s){{ if(s.value) document.getElementById('p-input').value=s.value; s.value=''; }}
async function quickFeature(kind) {{
  const input = document.getElementById('p-input');
  const txt = input.value.trim();
  if(!txt){{ toast('âڑ ï¸ڈ ط§ظƒطھط¨ ظˆطµظپ ط§ظ„ط®ط¯ظ…ط© ط£ظˆظ„ط§ظ‹','err'); input.focus(); return; }}
  const publicFeature = kind === 'public' || kind === 'service' || kind === 'feature';
  const actualKind = kind === 'public' ? 'feature' : kind;
  try {{
    const r = await fetch('/api/prompt',{{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{prompt:txt,kind:actualKind,public:publicFeature}})}});
    const d = await r.json();
    if(d.error) return toast('â‌Œ '+d.error,'err');
    featsData.push(d); loadFeats();
     toast('âœ… ط­ظڈظپط¸طھ ط§ظ„ظ…ط³ظˆط¯ط©ط› ظ„ظ… طھظڈظپط¹ظ‘ظ„ ط¨ط¹ط¯.','ok');
  }} catch(e){{ toast('â‌Œ طھط¹ط°ط± طھظ†ظپظٹط° ط§ظ„ط·ظ„ط¨','err'); }}
}}
async function teachAgent() {{
  const input = document.getElementById('p-input');
  const instruction = input.value.trim();
  if(!instruction){{ toast('âڑ ï¸ڈ ط§ظƒطھط¨ ظ…ط§ طھط±ظٹط¯ طھظ„ظ‚ظٹظ† ط§ظ„ظˆظƒظٹظ„ ط¨ظ‡','err'); input.focus(); return; }}
  try {{
    const r = await fetch('/api/instruct',{{method:'POST',headers:{{'Content-Type':'application/json'}},
      body:JSON.stringify({{instruction}})}});
    const d = await r.json();
    if(d.error) return toast('â‌Œ '+d.error,'err');
    toast('âœ… طھظ… طھظ„ظ‚ظٹظ† ط§ظ„ظˆظƒظٹظ„ ظˆط­ظپط¸ ط§ظ„ظ‚ط§ط¹ط¯ط©','ok');
    input.value='';
  }} catch(e){{ toast('â‌Œ طھط¹ط°ط± ط­ظپط¸ ط§ظ„طھظ„ظ‚ظٹظ†','err'); }}
}}

// â”€â”€ Features â”€â”€
async function loadFeats() {{
  const r = await fetch('/api/features');
  const d = await r.json();
  const fl = d.features||[];
  document.getElementById('feats-list').innerHTML = fl.length
    ? fl.map(f=>`<div class="feat-card" id="fc-${{f.id||''}}"><div><b style="color:#fff">${{esc(f.feature_name||'ظ…ظٹط²ط©')}}</b><p style="color:#888;font-size:.85rem;margin-top:4px">${{esc(f.description||'')}}</p><span class="badge-blue">${{f.runtime_enabled?'ظ…ظپط¹ظ‘ظ„ط©':'ظ…ط³ظˆط¯ط© ط؛ظٹط± ظ…ظپط¹ظ‘ظ„ط©'}}</span><div style="margin-top:8px">${{(f.commands||[]).map(c=>`<span class="cmd-tag">${{esc(c)}}</span>`).join('')}}</div></div><div style="display:flex;flex-direction:column;gap:6px"><button class="btn-sm btn-blue" onclick="showCode('${{f.id||\"\"}}')">ًں“‹ ظƒظˆط¯</button><button class="btn-sm btn-red" onclick="delFeat('${{f.id||\"\"}}')">ًں—‘ï¸ڈ ط­ط°ظپ</button></div></div>`).join('')
    : '<div style="text-align:center;padding:40px;color:#555">ظ„ط§ طھظˆط¬ط¯ ظ…ظٹط²ط§طھ ظ…ظڈط¶ط§ظپط© ط¨ط¹ط¯</div>';
}}
function showCode(id) {{
  const f = featsData.find(x=>x.id===id);
  if(!f) return;
  document.getElementById('modal-code').textContent = f.code||'ظ„ط§ ظٹظˆط¬ط¯ ظƒظˆط¯';
  document.getElementById('code-modal').style.display='flex';
}}
async function delFeat(id) {{
  if(!confirm('ط­ط°ظپطں')) return;
  await fetch(`/api/features/${{id}}`,{{method:'DELETE'}});
  document.getElementById('fc-'+id)?.remove();
  toast('âœ… ط­ظڈط°ظپ','ok');
}}

// â”€â”€ Users â”€â”€
async function loadUsers() {{
  const r = await fetch('/api/users');
  const d = await r.json();
  document.getElementById('users-t').innerHTML = '<tr><th>ط§ظ„ظ…ط¹ط±ظپ</th><th>ط§ظ„ط§ط³ظ…</th><th>ط§ظ„ظٹظˆط²ط±ظ†ظٹظ…</th><th>ط¢ط®ط± ط¸ظ‡ظˆط±</th><th>ط§ظ„ط±ط³ط§ط¦ظ„</th></tr>'
    + (d.users||[]).map(u=>`<tr><td style="font-family:monospace;color:#888">${{u.uid}}</td><td>${{esc(u.first_name||'-')}}</td><td style="color:var(--blue)">${{u.username?'@'+esc(u.username):'-'}}</td><td>${{(u.last_seen||'').substring(0,16)}}</td><td><span class="badge-blue">${{u.msg_count}}</span></td></tr>`).join('');
}}

// â”€â”€ Messages â”€â”€
async function loadMsgs() {{
  const r = await fetch('/api/messages');
  const d = await r.json();
  document.getElementById('msgs-feed').innerHTML = (d.messages||[]).map(m=>
    `<div class="feed-item"><div class="fi-icon ${{m.cmd?'fi-cmd':'fi-msg'}}">${{m.cmd?'âڑ،':'ًں’¬'}}</div><div class="fi-text"><div class="fi-main">${{esc(m.text||m.cmd||'---')}}</div><div class="fi-time">${{(m.time||'').substring(0,19)}} | ${{m.uid}}</div></div></div>`
  ).join('');
}}

// â”€â”€ Broadcast â”€â”€
async function doBroadcast() {{
  const txt = document.getElementById('bc-text').value.trim();
  if(!txt){{ toast('âڑ ï¸ڈ ط£ط¯ط®ظ„ ط§ظ„ظ†طµ','err'); return; }}
  if(!confirm('ط¥ط±ط³ط§ظ„ ظ„ط¬ظ…ظٹط¹ ط§ظ„ظ…ط³طھط®ط¯ظ…ظٹظ†طں')) return;
  const btn = document.getElementById('bc-btn');
  btn.disabled=true; btn.innerHTML='<span class="spin"></span>ط¬ط§ط±ظٹ ط§ظ„ط¥ط±ط³ط§ظ„...';
  const r = await fetch('/api/broadcast',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{text:txt}})}});
  const d = await r.json();
  document.getElementById('bc-res').textContent=`âœ… ط£ظڈط±ط³ظ„ ظ„ظ€ ${{d.sent}} ظ…ط³طھط®ط¯ظ…`;
  btn.disabled=false; btn.innerHTML='ًں“¢ ط¥ط±ط³ط§ظ„';
  toast(`âœ… ط£ظڈط±ط³ظ„ ظ„ظ€ ${{d.sent}} ظ…ط³طھط®ط¯ظ…`,'ok');
}}
async function sendToMe() {{
  const txt = document.getElementById('bc-text').value.trim();
  if(!txt){{ toast('âڑ ï¸ڈ ط£ط¯ط®ظ„ ط§ظ„ظ†طµ','err'); return; }}
  await fetch('/api/send_to_bot',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{text:txt}})}});
  toast('âœ… ط£ظڈط±ط³ظ„ ظ„ظ„ظ…ط§ظ„ظƒ (ط§ط®طھط¨ط§ط±)','ok');
}}

// â”€â”€ Chat â”€â”€
async function sendChat() {{
  const inp = document.getElementById('chat-in');
  const msg = inp.value.trim(); if(!msg) return;
  addMsg(msg,'user'); inp.value='';
  try {{
    const r = await fetch('/api/chat',{{method:'POST',headers:{{'Content-Type':'application/json'}},body:JSON.stringify({{message:msg}})}});
    const d = await r.json();
    addMsg(d.reply||'...','bot');
  }} catch{{ addMsg('â‌Œ ط®ط·ط£ ظپظٹ ط§ظ„ط§طھطµط§ظ„','bot'); }}
}}
function addMsg(text, role) {{
  const box = document.getElementById('chat-msgs');
  const div = document.createElement('div');
  div.className=`cmsg ${{role}}`;
  div.innerHTML=`<div class="cbubble">${{esc(text)}}</div>`;
  box.appendChild(div); box.scrollTop=box.scrollHeight;
}}

// â”€â”€ Toast â”€â”€
let toastT;
function toast(msg,type='') {{
  const t=document.getElementById('toast');
  t.textContent=msg; t.className=`show ${{type}}`;
  clearTimeout(toastT); toastT=setTimeout(()=>t.className='',3500);
}}
document.getElementById('lu').textContent = new Date().toLocaleTimeString('ar');
</script>
</body>
</html>"""

# â”€â”€â”€ Routes â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
routes = web.RouteTableDef()

@routes.get("/")
async def root(request: web.Request):
    if _is_auth(request):
        raise web.HTTPFound("/dashboard")
    err = (
        '<div class="error">âڑ ï¸ڈ ط£ط¶ظپ DASH_PASSWORD ط¥ظ„ظ‰ ط£ط³ط±ط§ط± ط§ظ„ظ…ط´ط±ظˆط¹ ظ„طھظپط¹ظٹظ„ ط§ظ„ط¯ط®ظˆظ„.</div>'
        if not DASH_PASS else ""
    )
    return web.Response(
        text=LOGIN_HTML.replace("{error_block}", err),
        content_type="text/html", charset="utf-8"
    )

@routes.get("/health")
async def health(request: web.Request):
    return web.json_response({"status": "ok", "service": "khaled-dashboard"})

@routes.post("/login")
async def login(request: web.Request):
    data = await request.post()
    pw = data.get("password", "")
    if DASH_PASS and secrets.compare_digest(pw, DASH_PASS):
        token = _make_token()
        _sessions[token] = time.time() + 7200
        resp = web.HTTPFound("/dashboard")
        secure = (
            request.url.scheme == "https"
            or request.headers.get("X-Forwarded-Proto", "").lower() == "https"
            or request.remote in {"127.0.0.1", "::1"}
        )
        resp.set_cookie(
            "dash_token", token, max_age=7200, httponly=True,
            secure=secure, samesite="Strict", path="/"
        )
        raise resp
    err = (
        '<div class="error">âڑ ï¸ڈ ط£ط¶ظپ DASH_PASSWORD ط¥ظ„ظ‰ ط£ط³ط±ط§ط± ط§ظ„ظ…ط´ط±ظˆط¹ ظ„طھظپط¹ظٹظ„ ط§ظ„ط¯ط®ظˆظ„.</div>'
        if not DASH_PASS else
        '<div class="error">âڑ ï¸ڈ ظƒظ„ظ…ط© ط§ظ„ظ…ط±ظˆط± ط؛ظٹط± طµط­ظٹط­ط©</div>'
    )
    return web.Response(
        text=LOGIN_HTML.replace("{error_block}", err),
        content_type="text/html", charset="utf-8"
    )

@routes.get("/logout")
async def logout(request: web.Request):
    t = request.cookies.get("dash_token", "")
    if t and t in _sessions:
        del _sessions[t]
    resp = web.HTTPFound("/")
    resp.del_cookie("dash_token")
    raise resp

@routes.get("/dashboard")
async def dashboard(request: web.Request):
    if not _is_auth(request):
        raise web.HTTPFound("/")
    s = _get_stats()
    return web.Response(
        text=_dashboard_html(s),
        content_type="text/html", charset="utf-8"
    )

@routes.get("/api/stats")
async def api_stats(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    return web.json_response(_get_stats())

@routes.post("/api/prompt")
async def api_prompt(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    body = await request.json()
    prompt = body.get("prompt", "").strip()
    if not prompt:
        return web.json_response({"error": "empty"}, status=400)
    result = await _ai_feature_agent(
        prompt,
        kind=body.get("kind", "feature"),
        public=bool(body.get("public", True)),
    )
    for ws in list(_ws_clients):
        try:
            await ws.send_str(json.dumps({"type": "feature_added", "data": result}))
        except:
            pass
    return web.json_response(result)

@routes.post("/api/instruct")
async def api_instruct(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    body = await request.json()
    instruction = str(body.get("instruction", "")).strip()
    if not instruction:
        return web.json_response({"error": "empty"}, status=400)
    data = _load_json(INSTRUCTIONS_FILE, {"instructions": []})
    data.setdefault("instructions", []).append({
        "text": instruction[:2000],
        "added_at": datetime.now().isoformat(),
    })
    data["instructions"] = data["instructions"][-100:]
    _save_json(INSTRUCTIONS_FILE, data)
    return web.json_response({"ok": True, "count": len(data["instructions"])})

@routes.post("/api/chat")
async def api_chat(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    body = await request.json()
    reply = await _ai_chat(body.get("message", ""))
    return web.json_response({"reply": reply})

@routes.post("/api/broadcast")
async def api_broadcast(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    body = await request.json()
    sent, failed = await _broadcast_msgs(body.get("text", ""))
    return web.json_response({"sent": sent, "failed": failed})

@routes.post("/api/send_to_bot")
async def api_send_to_bot(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    if not BOT_TOKEN:
        return web.json_response(
            {"ok": False, "error": "ط±ظ…ط² ط§ظ„ط¨ظˆطھ ط§ظ„ط¹ط§ظ… ط؛ظٹط± ظ…ط¶ط¨ظˆط·."},
            status=503,
        )
    body = await request.json()
    text = body.get("text", "")
    try:
        async with aiohttp.ClientSession() as sess:
            async with sess.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                json={"chat_id": int(ADMIN_ID), "text": f"ًں“ٹ ظ…ظ† ظ„ظˆط­ط© ط§ظ„طھط­ظƒظ…:\n\n{text}"}
            ) as response:
                result = await response.json(content_type=None)
                if response.status != 200 or result.get("ok") is not True:
                    return web.json_response(
                        {"ok": False, "error": "ط±ظپط¶ Telegram ط¥ط±ط³ط§ظ„ ط§ظ„ط±ط³ط§ظ„ط©."},
                        status=502,
                    )
        return web.json_response({"ok": True})
    except Exception:
        logger.exception("Dashboard message delivery failed.")
        return web.json_response(
            {"ok": False, "error": "طھط¹ط°ط± ط¥ط±ط³ط§ظ„ ط§ظ„ط±ط³ط§ظ„ط© ط¥ظ„ظ‰ Telegram."},
            status=502,
        )

@routes.get("/api/features")
async def api_features(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    feat = _load_json(FEATURES_FILE, {"features": []})
    return web.json_response(feat)

@routes.delete("/api/features/{feature_id}")
async def api_delete_feature(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    fid = request.match_info["feature_id"]
    feat = _load_json(FEATURES_FILE, {"features": []})
    feat["features"] = [f for f in feat["features"] if f.get("id") != fid]
    _save_json(FEATURES_FILE, feat)
    return web.json_response({"ok": True})

@routes.get("/api/users")
async def api_users(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    conn = _db()
    if not conn:
        return web.json_response({"users": []})
    try:
        rows = conn.execute(
            "SELECT uid, username, first_name, last_seen, msg_count FROM users ORDER BY last_seen DESC LIMIT 50"
        ).fetchall()
        return web.json_response({"users": [dict(r) for r in rows]})
    finally:
        conn.close()

@routes.get("/api/messages")
async def api_messages(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "unauthorized"}, status=403)
    conn = _db()
    if not conn:
        return web.json_response({"messages": []})
    try:
        rows = conn.execute(
            "SELECT uid, text, cmd, time FROM messages ORDER BY id DESC LIMIT 30"
        ).fetchall()
        return web.json_response({"messages": [dict(m) for m in rows]})
    finally:
        conn.close()


@routes.get("/vision")
async def vision_page(request: web.Request):
    if not _is_auth(request):
        raise web.HTTPFound("/")
    try:
        template_text = (BASE_DIR / "templates" / "index.html").read_text(encoding="utf-8")
        page = Template(template_text).render(
            title="ط§ظ„ط±ط¤ظٹط© ظˆط§ظ„ظƒط§ظ…ظٹط±ط§ â€” ط®ط§ظ„ط¯ ط§ظ„ط±ظ‚ظ…ظٹ",
            owner="ط§ظ„ظ…ظ‡ظ†ط¯ط³ ط®ط§ظ„ط¯",
            can_send_to_channel=_vision_channel_available(),
        )
        return web.Response(text=page, content_type="text/html", charset="utf-8")
    except Exception:
        logger.exception("Could not render the private vision page.")
        return web.Response(text="طھط¹ط°ط± ظپطھط­ ط®ط¯ظ…ط© ط§ظ„ط±ط¤ظٹط©.", status=500)


@routes.post("/api/vision/capture")
async def api_vision_capture(request: web.Request):
    if not _is_auth(request):
        return web.json_response({"error": "ظٹظ„ط²ظ… طھط³ط¬ظٹظ„ ط§ظ„ط¯ط®ظˆظ„."}, status=403)
    if not GEMINI_API_KEY:
        return web.json_response(
            {"error": "طھط­ظ„ظٹظ„ ط§ظ„طµظˆط± ط؛ظٹط± ظ…ظ‡ظٹط£ط› ظ…ظپطھط§ط­ Gemini ط؛ظٹط± ظ…ط¶ط¨ظˆط·."},
            status=503,
        )

    try:
        body = await request.json()
        encoded = str(body.get("image", ""))
        if "," in encoded and encoded.startswith("data:"):
            header, encoded = encoded.split(",", 1)
            mime_type = header[5:].split(";", 1)[0].lower()
        else:
            mime_type = "image/jpeg"
        if mime_type not in {"image/jpeg", "image/png", "image/webp"}:
            return web.json_response({"error": "ظ†ظˆط¹ ط§ظ„طµظˆط±ط© ط؛ظٹط± ظ…ط¯ط¹ظˆظ…."}, status=415)
        image_bytes = base64.b64decode(encoded, validate=True)
        if not image_bytes or len(image_bytes) > 8 * 1024 * 1024:
            return web.json_response({"error": "ط­ط¬ظ… ط§ظ„طµظˆط±ط© ط؛ظٹط± طµط§ظ„ط­."}, status=413)
        Image.MAX_IMAGE_PIXELS = 20_000_000
        with Image.open(io.BytesIO(image_bytes)) as image:
            image.verify()
    except (ValueError, TypeError, binascii.Error):
        return web.json_response({"error": "طھط¹ط°ط± ظ‚ط±ط§ط،ط© ط§ظ„طµظˆط±ط© ط§ظ„ظ…ط±ط³ظ„ط©."}, status=400)
    except Exception:
        return web.json_response({"error": "ظ…ظ„ظپ ط§ظ„طµظˆط±ط© ط؛ظٹط± طµط§ظ„ط­."}, status=400)

    prompt = (
        "ط­ظ„ظ„ ط§ظ„طµظˆط±ط© ط§ظ„ظ…ط±ط¦ظٹط© ظپط¹ظ„ظٹط§ظ‹ ط¨ط§ظ„ط¹ط±ط¨ظٹط©طŒ ط¨ط§ط®طھطµط§ط± ظˆظˆط¶ظˆط­طŒ ط¨ط§ظ„ط¹ظ†ط§ظˆظٹظ† ط§ظ„طھط§ظ„ظٹط©: "
        "ظ…ط§ط°ط§ طھط¸ظ‡ط± ط§ظ„طµظˆط±ط©طŒ ط£ظ‡ظ… ط§ظ„ط¹ظ†ط§طµط±طŒ ط§ظ„ظ†طµظˆطµ ط§ظ„ط¸ط§ظ‡ط±ط© (ط£ظˆ ظ„ط§ ظٹظˆط¬ط¯ ظ†طµ ظˆط§ط¶ط­)طŒ "
        "ظ…ظ„ط§ط­ط¸ط§طھ ظ…ظ‡ظ…ط©طŒ ط§ظ„ط§ط³طھظ†طھط§ط¬. ظ„ط§ طھط®ظ…ظ‘ظ† ط§ظ„ظ‡ظˆظٹط© ط£ظˆ ط§ظ„ط¹ظ…ط± ط£ظˆ ط§ظ„ظ…ظˆظ‚ط¹. "
        "ظ„ط§ طھط¹ط±ط¶ JSON ط£ظˆ طھظپط§طµظٹظ„ طھظ‚ظ†ظٹط©."
    )
    model_url = (
        "https://generativelanguage.googleapis.com/v1beta/models/"
        f"{GEMINI_VISION_MODEL}:generateContent"
    )
    payload = {
        "contents": [{
            "parts": [
                {
                    "inline_data": {
                        "mime_type": mime_type,
                        "data": base64.b64encode(image_bytes).decode("ascii"),
                    }
                },
                {"text": prompt},
            ]
        }],
        "generationConfig": {"temperature": 0.2, "maxOutputTokens": 900},
    }
    try:
        timeout = aiohttp.ClientTimeout(total=50, connect=12)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(
                model_url,
                headers={"x-goog-api-key": GEMINI_API_KEY},
                json=payload,
            ) as response:
                if response.status != 200:
                    logger.warning("Gemini vision request failed with HTTP %s.", response.status)
                    if response.status in {401, 403}:
                        message = "ظ…ظپطھط§ط­ Gemini ط؛ظٹط± طµط§ظ„ط­ ط£ظˆ ظ„ط§ ظٹظ…ظ„ظƒ طµظ„ط§ط­ظٹط© طھط­ظ„ظٹظ„ ط§ظ„طµظˆط±."
                    elif response.status == 429:
                        message = "طھط¬ط§ظˆط²طھ ط®ط¯ظ…ط© Gemini ط­ط¯ظ‘ ط§ظ„ط·ظ„ط¨ط§طھ ط§ظ„ظ…طھط§ط­ ط­ط§ظ„ظٹط§ظ‹."
                    else:
                        message = "طھط¹ط°ط± طھط­ظ„ظٹظ„ ط§ظ„طµظˆط±ط© ط¹ط¨ط± Gemini ط­ط§ظ„ظٹط§ظ‹."
                    return web.json_response({"error": message}, status=502)
                result = await response.json(content_type=None)
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return web.json_response({"error": "ط§ظ†طھظ‡طھ ظ…ظ‡ظ„ط© ط§ظ„ط§طھطµط§ظ„ ط¨ط®ط¯ظ…ط© طھط­ظ„ظٹظ„ ط§ظ„طµظˆط±."}, status=504)
    except Exception:
        logger.exception("Gemini vision response parsing failed.")
        return web.json_response({"error": "ط£ط¹ط§ط¯طھ ط®ط¯ظ…ط© ط§ظ„طھط­ظ„ظٹظ„ ط§ط³طھط¬ط§ط¨ط© ط؛ظٹط± طµط§ظ„ط­ط©."}, status=502)

    candidates = result.get("candidates") or []
    parts = candidates[0].get("content", {}).get("parts", []) if candidates else []
    analysis = "\n".join(
        str(part.get("text", "")).strip()
        for part in parts
        if isinstance(part, dict) and part.get("text")
    ).strip()
    if not analysis:
        return web.json_response(
            {"error": "ظ„ظ… طھظڈط±ط¬ط¹ ط®ط¯ظ…ط© ط§ظ„ط±ط¤ظٹط© ظ†طھظٹط¬ط© ظ†طµظٹط©ط› ظ„ظ… ظٹطھظ… ط§ط®طھظ„ط§ظ‚ طھط­ظ„ظٹظ„."},
            status=502,
        )

    send_requested = body.get("send_to_channel") is True
    telegram_status = "not_requested"
    telegram_sent = False
    if send_requested:
        if not VISION_SEND_ENABLED:
            telegram_status = "disabled"
        elif not _vision_channel_available():
            telegram_status = "not_configured"
        else:
            try:
                int(VISION_CHANNEL_ID)
                form = aiohttp.FormData()
                form.add_field("chat_id", VISION_CHANNEL_ID)
                form.add_field(
                    "caption",
                    f"ظ†طھظٹط¬ط© طھط­ظ„ظٹظ„ ط§ظ„ط±ط¤ظٹط©\n\n{analysis[:850]}",
                )
                form.add_field(
                    "photo",
                    image_bytes,
                    filename="vision-capture.jpg",
                    content_type=mime_type,
                )
                timeout = aiohttp.ClientTimeout(total=30, connect=10)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.post(
                        f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto",
                        data=form,
                    ) as response:
                        telegram_result = await response.json(content_type=None)
                        telegram_sent = response.status == 200 and telegram_result.get("ok") is True
                telegram_status = "sent" if telegram_sent else "failed"
                if not telegram_sent:
                    logger.warning("Telegram vision delivery was rejected (HTTP response received).")
            except (ValueError, aiohttp.ClientError, asyncio.TimeoutError):
                telegram_status = "failed"
                logger.warning("Telegram vision delivery failed.")

    # ظ„ط§ طھظڈط­ظپط¸ ط§ظ„طµظˆط±ط© ط¹ظ„ظ‰ ط§ظ„ط®ط§ط¯ظ…ط› طھط¹ط§ط¯ ظ„ظ„ظ…طھطµظپط­ ظپظ‚ط· ط¹ط¨ط± ط¨ظٹط§ظ†ط§طھ ط§ظ„ط§ظ„طھظ‚ط§ط· ط§ظ„ظ…ظˆط¬ظˆط¯ط© ظ„ط¯ظٹظ‡.
    filename = f"vision_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jpg"
    return web.json_response({
        "success": True,
        "analysis": analysis[:3500],
        "filename": filename,
        "size": len(image_bytes),
        "telegram_sent": telegram_sent,
        "telegram_status": telegram_status,
    })


@routes.get("/ws")
async def websocket_handler(request: web.Request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    _ws_clients.append(ws)
    try:
        await ws.send_str(json.dumps({"type": "stats", "data": _get_stats()}))
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                if msg.data == "ping":
                    await ws.send_str(json.dumps({"type": "pong"}))
            elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE):
                break
    finally:
        if ws in _ws_clients:
            _ws_clients.remove(ws)
    return ws

# â”€â”€â”€ Background stats pusher â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
async def _stats_pusher():
    while True:
        await asyncio.sleep(6)
        if _ws_clients:
            try:
                data = json.dumps({"type": "stats", "data": _get_stats()})
                for ws in list(_ws_clients):
                    try:
                        await ws.send_str(data)
                    except:
                        pass
            except:
                pass

# â”€â”€â”€ Run â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
async def main():
    app = web.Application(client_max_size=12 * 1024 * 1024)
    app.add_routes(routes)
    app.router.add_static("/static", str(BASE_DIR / "static"), name="static")
    asyncio.create_task(_stats_pusher())
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", int(os.environ.get("PORT", 10000)))
    await site.start()
    print(f"ًں“ٹ ظ„ظˆط­ط© ط§ظ„طھط­ظƒظ… طھط¹ظ…ظ„ ط¹ظ„ظ‰ http://0.0.0.0:5000")
    while True:
        await asyncio.sleep(3600)

if __name__ == "__main__":
    asyncio.run(main())

