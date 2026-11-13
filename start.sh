#!/bin/bash
# ╔══════════════════════════════════════════════════════════════╗
# ║   بوت خالد الرقمي — مشغّل موحّد (Bot + Dashboard)         ║
# ╚══════════════════════════════════════════════════════════════╝

echo "🚀 بدء تشغيل بوت خالد الرقمي..."
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$BASE_DIR"

# تشغيل لوحة التحكم على port 5000
echo "📊 تشغيل لوحة التحكم على port 5000..."
python dashboard.py &
DASH_PID=$!

# قراءة وجود السر فقط من البيئة أو .env؛ لا نطبع أي قيمة.
has_configured_secret() {
  python - "$1" <<'PY'
import os
import sys
from dotenv import load_dotenv
from pathlib import Path
load_dotenv(dotenv_path=Path.cwd() / ".env")
raise SystemExit(0 if os.getenv(sys.argv[1], "").strip() else 1)
PY
}

# انتظار ثانية ثم تشغيل البوت
sleep 2
echo "🤖 تشغيل البوت الرئيسي..."
python bot.py &
BOT_PID=$!

OWNER_PID=""
if has_configured_secret "OWNER_BOT_TOKEN"; then
  echo "🔐 تشغيل بوت الإدارة الخاص..."
  python owner_bot.py &
  OWNER_PID=$!
else
  echo "⚠️ بوت الإدارة الخاص متوقف: OWNER_BOT_TOKEN غير مضبوط."
fi

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
if has_configured_secret "BOT_TOKEN"; then
  echo "   🤖 عملية البوت العام بدأت (PID: $BOT_PID؛ راجع سجل التحقق)."
else
  echo "⚠️ البوت العام لا يستطيع استقبال الرسائل حتى ضبط BOT_TOKEN."
fi
echo "   📊 عملية لوحة التحكم بدأت (PID: $DASH_PID) — port 5000"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

cleanup() {
  echo "🛑 إيقاف الخدمات التابعة..."
  [ -n "${BOT_PID:-}" ] && kill "$BOT_PID" 2>/dev/null || true
  [ -n "${DASH_PID:-}" ] && kill "$DASH_PID" 2>/dev/null || true
  [ -n "${OWNER_PID:-}" ] && kill "$OWNER_PID" 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup EXIT TERM INT

# إعادة التشغيل التلقائي
restart_bot() {
  echo "🔄 [$(date)] إعادة تشغيل البوت..."
  python bot.py &
  BOT_PID=$!
}

restart_dash() {
  echo "🔄 [$(date)] إعادة تشغيل لوحة التحكم..."
  python dashboard.py &
  DASH_PID=$!
}

restart_owner() {
  if has_configured_secret "OWNER_BOT_TOKEN"; then
    echo "🔄 [$(date)] إعادة تشغيل بوت الإدارة الخاص..."
    python owner_bot.py &
    OWNER_PID=$!
  fi
}

# مراقبة العمليات
while true; do
  sleep 15
  if ! kill -0 $BOT_PID 2>/dev/null; then
    echo "⚠️ [$(date)] البوت توقف — إعادة التشغيل..."
    restart_bot
  fi
  if ! kill -0 $DASH_PID 2>/dev/null; then
    echo "⚠️ [$(date)] لوحة التحكم توقفت — إعادة التشغيل..."
    restart_dash
  fi
  if [ -n "${OWNER_PID:-}" ] && ! kill -0 "$OWNER_PID" 2>/dev/null; then
    echo "⚠️ [$(date)] بوت الإدارة الخاص توقف — إعادة التشغيل..."
    restart_owner
  fi
done
