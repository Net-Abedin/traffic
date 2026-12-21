import asyncio
import html
import json
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse
from pymongo import MongoClient

IRST = timezone(timedelta(hours=3, minutes=30))
GIB = 1024 ** 3
LRM = "\u200e"

DIGIT_MAP = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩٫،", "01234567890123456789.,")

MONGO_URI = os.environ.get("MONGO_URI", "")
MONGO_DB = os.environ.get("MONGO_DB", "mikrotik_traffic")
INGEST_SECRET = os.environ.get("INGEST_SECRET", "")
DASH_SECRET = os.environ.get("DASH_SECRET", "") or INGEST_SECRET
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
ADMIN_CHAT_ID = str(os.environ.get("ADMIN_CHAT_ID", "")).strip()
CRON_SECRET = os.environ.get("CRON_SECRET", "")
TG_WEBHOOK_SECRET = os.environ.get("TG_WEBHOOK_SECRET", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")
OFFLINE_TIMEOUT_SEC = int(os.environ.get("OFFLINE_TIMEOUT_SEC", "780"))
WATCHDOG_INTERVAL_SEC = 60

_client: Optional[MongoClient] = None


def get_db():
    global _client
    if _client is None:
        if not MONGO_URI:
            raise RuntimeError("MONGO_URI is not set")
        _client = MongoClient(
            MONGO_URI,
            tz_aware=True,
            connectTimeoutMS=5000,
            serverSelectionTimeoutMS=5000,
        )
    return _client[MONGO_DB]


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def now_irst_time() -> str:
    return datetime.now(IRST).strftime("%H:%M:%S")


def today_irst() -> str:
    return datetime.now(IRST).strftime("%Y-%m-%d")


def yesterday_irst() -> str:
    return (datetime.now(IRST) - timedelta(days=1)).strftime("%Y-%m-%d")


def ltr(val: str) -> str:
    return f"{LRM}{val}{LRM}"


def fmt_duration(seconds: float) -> str:
    sec = max(0, int(seconds))
    if sec < 60:
        return f"{sec} ثانیه"
    mins, rem_s = divmod(sec, 60)
    if mins < 60:
        return f"{mins} دقیقه و {rem_s} ثانیه" if rem_s else f"{mins} دقیقه"
    hrs, rem_m = divmod(mins, 60)
    if hrs < 24:
        return f"{hrs} ساعت و {rem_m} دقیقه" if rem_m else f"{hrs} ساعت"
    days, rem_h = divmod(hrs, 24)
    return f"{days} روز و {rem_h} ساعت" if rem_h else f"{days} روز"


def parse_uptime(raw: str) -> Optional[int]:
    if not raw:
        return None
    m = re.search(r"(?:(\d+)w)?\s*(?:(\d+)d)?\s*(\d+):(\d+):(\d+)", raw)
    if not m:
        return None
    w = int(m.group(1) or 0)
    d = int(m.group(2) or 0)
    h = int(m.group(3))
    mi = int(m.group(4))
    s = int(m.group(5))
    return w * 604800 + d * 86400 + h * 3600 + mi * 60 + s


def parse_gb_input(raw: str) -> Optional[float]:
    cleaned = raw.translate(DIGIT_MAP).lower()
    cleaned = cleaned.replace("گیگابایت", "").replace("گیگ", "").replace("gb", "")
    cleaned = cleaned.replace(",", "").replace(" ", "").strip()
    if not cleaned:
        return None
    try:
        val = float(cleaned)
    except ValueError:
        return None
    if val < 0:
        return None
    return val


def fmt_gb(b: float) -> str:
    return f"{b / GIB:,.2f} GB"


def fmt_quota(q_gb: float) -> str:
    if q_gb == int(q_gb):
        return f"{int(q_gb):,} GB"
    return f"{q_gb:,.1f} GB"


def make_bar(pct: float, width: int = 10) -> str:
    filled = max(0, min(width, round((pct / 100.0) * width)))
    return "▓" * filled + "░" * (width - filled)


def fmt_est_days(est_days: Optional[float], rem_b: int) -> str:
    if rem_b <= 0:
        return "اتمام حجم"
    if est_days is None:
        return "نامشخص"
    if est_days < 1:
        return "کمتر از ۱ روز"
    if est_days < 10:
        return f"حدود {est_days:.1f} روز"
    return f"حدود {round(est_days)} روز"


def calc_used_bytes(rx: int, tx: int, mode: str) -> int:
    if mode == "tx":
        return tx
    if mode == "rx":
        return rx
    if mode == "max":
        return max(rx, tx)
    return rx + tx


def mode_label(mode: str) -> str:
    return {
        "both": "مجموع (RX + TX)",
        "tx": "فقط آپلود (TX)",
        "rx": "فقط دانلود (RX)",
        "max": "جهت بزرگ‌تر (Max)",
    }.get(mode, "مجموع (RX + TX)")


def status_info(
    online: bool,
    mins_ago: Optional[int],
    alert_down: bool = False,
    alert_source: str = "",
) -> tuple[str, str]:
    if alert_down and alert_source == "netwatch":
        return ("🔴", "قطع شده (تشخیص ردیوس)")
    if mins_ago is None:
        return ("⚪", "در انتظار اولین گزارش")
    if online:
        return ("🟢", f"آنلاین • {mins_ago} دقیقه پیش")
    return ("🔴", f"تاخیر/آفلاین • {mins_ago} دقیقه پیش")


def recalc_alerted(used_b: int, quota_gb: float) -> list:
    if quota_gb <= 0:
        return []
    pct = used_b / (quota_gb * GIB) * 100.0
    return [th for th in [75, 90, 95, 100] if pct >= th]


# ---------------- Telegram API Helpers ----------------

def tg_api(method: str, payload: dict, timeout: int = 10) -> dict:
    if not BOT_TOKEN:
        return {}
    try:
        r = httpx.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
            json=payload,
            timeout=timeout,
        )
        return r.json()
    except Exception:
        return {}


def send_tg(chat_id: str, text: str, reply_markup: Optional[dict] = None):
    if not chat_id:
        return
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    tg_api("sendMessage", payload, timeout=10)


def edit_tg(
    chat_id: str,
    message_id: Optional[int],
    text: str,
    reply_markup: Optional[dict] = None,
):
    if not chat_id:
        return
    if not message_id:
        send_tg(chat_id, text, reply_markup)
        return
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    res = tg_api("editMessageText", payload, timeout=10)
    if res.get("ok"):
        return
    desc = str(res.get("description", "")).lower()
    if "message is not modified" in desc:
        return
    send_tg(chat_id, text, reply_markup)


def answer_cb(cb_id: str, text: str = "", show_alert: bool = False):
    if not cb_id:
        return
    payload = {"callback_query_id": cb_id, "show_alert": show_alert}
    if text:
        payload["text"] = text[:190]
    tg_api("answerCallbackQuery", payload, timeout=5)


# ---------------- Pending Input State (MongoDB) ----------------

def set_pending(db, chat_id: str, action: dict):
    db.bot_state.update_one(
        {"_id": chat_id},
        {"$set": {"pending": action, "updated_at": now_utc()}},
        upsert=True,
    )


def get_pending(db, chat_id: str) -> Optional[dict]:
    doc = db.bot_state.find_one({"_id": chat_id})
    return doc.get("pending") if doc else None


def clear_pending(db, chat_id: str):
    db.bot_state.update_one({"_id": chat_id}, {"$unset": {"pending": ""}})


# ---------------- Stats Calculation ----------------

def build_server_stats(db, srv: dict) -> dict:
    sid = srv["_id"]
    today_str = today_irst()
    today_doc = db.daily_usage.find_one({"server_id": sid, "date": today_str}) or {}
    t_rx = int(today_doc.get("rx", 0))
    t_tx = int(today_doc.get("tx", 0))
    t_reboots = int(today_doc.get("reboots", 0))

    c_rx = int(srv.get("cycle_rx", 0))
    c_tx = int(srv.get("cycle_tx", 0))
    offset_b = int(srv.get("cycle_offset_bytes", 0))
    mode = srv.get("billing_mode", "both")
    used_b = calc_used_bytes(c_rx, c_tx, mode) + offset_b
    quota_gb = float(srv.get("quota_gb", 0))
    quota_b = int(quota_gb * GIB)
    pct = (used_b / quota_b * 100.0) if quota_b > 0 else 0.0
    rem_b = max(0, quota_b - used_b) if quota_b > 0 else 0

    start_str = srv.get("cycle_start", today_str)
    try:
        start_d = datetime.strptime(start_str, "%Y-%m-%d").date()
        curr_d = datetime.strptime(today_str, "%Y-%m-%d").date()
        days_elapsed = max(1, (curr_d - start_d).days + 1)
    except ValueError:
        days_elapsed = 1

    avg_daily_b = used_b / days_elapsed
    est_days = (rem_b / avg_daily_b) if (quota_b > 0 and avg_daily_b > 0) else None

    alert_down = bool(srv.get("alert_down", False))
    alert_source = str(srv.get("alert_down_source", ""))

    last_seen = srv.get("last_seen")
    online = False
    mins_ago = None
    if isinstance(last_seen, datetime):
        diff = (now_utc() - last_seen).total_seconds()
        mins_ago = max(0, int(diff // 60))
        online = (diff < 900) and (not alert_down)

    start_14 = (datetime.now(IRST) - timedelta(days=13)).strftime("%Y-%m-%d")
    daily_docs = list(
        db.daily_usage.find({"server_id": sid, "date": {"$gte": start_14}}).sort("date", 1)
    )
    by_date = {d["date"]: d for d in daily_docs}
    series = []
    for i in range(13, -1, -1):
        d_str = (datetime.now(IRST) - timedelta(days=i)).strftime("%Y-%m-%d")
        doc = by_date.get(d_str, {})
        drx = int(doc.get("rx", 0))
        dtx = int(doc.get("tx", 0))
        series.append(
            {
                "date": d_str,
                "rx": drx,
                "tx": dtx,
                "total": drx + dtx,
                "reboots": int(doc.get("reboots", 0)),
            }
        )

    return {
        "id": sid,
        "name": srv.get("name", sid),
        "mode": mode,
        "online": online,
        "mins_ago": mins_ago,
        "alert_down": alert_down,
        "alert_source": alert_source,
        "today_rx": t_rx,
        "today_tx": t_tx,
        "today_total": t_rx + t_tx,
        "today_reboots": t_reboots,
        "cycle_start": start_str,
        "cycle_rx": c_rx,
        "cycle_tx": c_tx,
        "cycle_total": c_rx + c_tx,
        "offset_bytes": offset_b,
        "used_bytes": used_b,
        "quota_gb": quota_gb,
        "pct": pct,
        "rem_bytes": rem_b,
        "days_elapsed": days_elapsed,
        "avg_daily_bytes": avg_daily_b,
        "est_days": est_days,
        "series": series,
    }


# ---------------- Clean Message Formatters ----------------

def format_server_card(db, srv: dict, notice: str = "") -> str:
    st = build_server_stats(db, srv)
    dot, seen_txt = status_info(
        st["online"], st["mins_ago"], st["alert_down"], st["alert_source"]
    )
    safe_name = html.escape(st["name"])

    lines = []
    if notice:
        lines.append(notice)
        lines.append("")

    lines.append(f"{dot} <b>{safe_name}</b>")
    lines.append(f"وضعیت: {seen_txt}")
    lines.append("")

    if st["quota_gb"] > 0:
        bar = make_bar(st["pct"], 10)
        pct_txt = f"{min(st['pct'], 999.9):.1f}%"
        est_txt = fmt_est_days(st["est_days"], st["rem_bytes"])
        lines.append("📦 <b>مصرف دوره جاری</b>")
        lines.append(f"<code>{bar}</code>  <b>{ltr(pct_txt)}</b>")
        lines.append(
            f"• مصرف‌شده: <b>{ltr(fmt_gb(st['used_bytes']))}</b> از <b>{ltr(fmt_quota(st['quota_gb']))}</b>"
        )
        lines.append(f"• باقی‌مانده: <b>{ltr(fmt_gb(st['rem_bytes']))}</b>")
        lines.append(f"• میانگین روزانه: <b>{ltr(fmt_gb(st['avg_daily_bytes']))}</b>")
        lines.append(f"• تخمین اتمام: <b>{est_txt}</b>")
    else:
        lines.append("📦 <b>مصرف دوره جاری</b>")
        lines.append(f"• مصرف کل: <b>{ltr(fmt_gb(st['used_bytes']))}</b>")
        lines.append(f"• میانگین روزانه: <b>{ltr(fmt_gb(st['avg_daily_bytes']))}</b>")
        lines.append("• سقف حجم: <i>تنظیم نشده (از «⚙️ تنظیمات و شارژ» ست کن)</i>")

    today_block = [
        "📅 <b>مصرف امروز</b>",
        f"• کل: <b>{ltr(fmt_gb(st['today_total']))}</b>",
        f"• دانلود (RX): <b>{ltr(fmt_gb(st['today_rx']))}</b>",
        f"• آپلود (TX): <b>{ltr(fmt_gb(st['today_tx']))}</b>",
    ]
    if st["today_reboots"] > 0:
        today_block.append(f"• ریبوت امروز: <b>{st['today_reboots']} بار</b>")

    raw_block = [
        f"🔎 <b>جزئیات خام دوره</b> (از <code>{st['cycle_start']}</code> • {st['days_elapsed']} روز)",
        f"• معیار محاسبه: <b>{mode_label(st['mode'])}</b>",
        f"• دانلود خام (RX): <b>{ltr(fmt_gb(st['cycle_rx']))}</b>",
        f"• آپلود خام (TX): <b>{ltr(fmt_gb(st['cycle_tx']))}</b>",
    ]
    if st["offset_bytes"] > 0:
        raw_block.append(f"• مصرف قبلی (Offset): <b>{ltr(fmt_gb(st['offset_bytes']))}</b>")

    lines.append("")
    lines.append("<blockquote>" + "\n".join(today_block) + "</blockquote>")
    lines.append("")
    lines.append("<blockquote>" + "\n".join(raw_block) + "</blockquote>")
    return "\n".join(lines)


def format_home_view(db, notice: str = "") -> str:
    srvs = list(db.servers.find().sort("_id", 1))
    if not srvs:
        return (
            "📊 <b>مانیتورینگ ترافیک سرورها</b>\n\n"
            "هنوز دیتایی از میکروتیک دریافت نشده است.\n"
            "به‌محض اجرای اسکریپت روی روتر، سرورها این‌جا نمایش داده می‌شوند."
        )
    if len(srvs) == 1:
        return format_server_card(db, srvs[0], notice=notice)

    lines = []
    if notice:
        lines.append(notice)
        lines.append("")
    lines.append("📊 <b>وضعیت کلی سرورها</b>")
    lines.append("برای مشاهده جزئیات و تنظیمات، روی نام هر سرور بزن.")

    for srv in srvs:
        st = build_server_stats(db, srv)
        dot, seen_txt = status_info(
            st["online"], st["mins_ago"], st["alert_down"], st["alert_source"]
        )
        block = [f"{dot} <b>{html.escape(st['name'])}</b>  <i>({seen_txt})</i>"]
        if st["quota_gb"] > 0:
            pct_txt = f"{min(st['pct'], 999.9):.0f}%"
            block.append(f"<code>{make_bar(st['pct'], 10)}</code>  <b>{ltr(pct_txt)}</b>")
            block.append(
                f"• مصرف: <b>{ltr(fmt_gb(st['used_bytes']))}</b> از <b>{ltr(fmt_quota(st['quota_gb']))}</b>"
            )
            block.append(f"• باقی‌مانده: <b>{ltr(fmt_gb(st['rem_bytes']))}</b>")
        else:
            block.append(f"• مصرف دوره: <b>{ltr(fmt_gb(st['used_bytes']))}</b> (بدون سقف)")
        block.append(f"• امروز: <b>{ltr(fmt_gb(st['today_total']))}</b>")
        lines.append("")
        lines.append("<blockquote>" + "\n".join(block) + "</blockquote>")
    return "\n".join(lines)


def format_cron_report(db) -> str:
    srvs = list(db.servers.find().sort("_id", 1))
    if not srvs:
        return "🌙 گزارش شبانه: هنوز دیتایی از میکروتیک دریافت نشده است."
    cards = [format_server_card(db, s) for s in srvs]
    header = f"🌙 <b>گزارش شبانه ترافیک</b>  •  <code>{today_irst()}</code>"
    sep = "\n\n━━━━━━━━━━━━━━━\n\n"
    return f"{header}\n\n" + sep.join(cards)


def format_7days(db, sid: str) -> str:
    srv = db.servers.find_one({"_id": sid})
    if not srv:
        return "این سرور پیدا نشد."
    st = build_server_stats(db, srv)
    last7 = list(reversed(st["series"][-7:]))
    max_total = max((d["total"] for d in last7), default=0)
    today_str = today_irst()
    yest_str = yesterday_irst()

    lines = [f"📅 <b>مصرف ۷ روز اخیر — {html.escape(st['name'])}</b>"]
    for item in last7:
        tag = ""
        if item["date"] == today_str:
            tag = " (امروز)"
        elif item["date"] == yest_str:
            tag = " (دیروز)"
        rb = f"  •  🔁 {item['reboots']} ریبوت" if item["reboots"] > 0 else ""
        ratio = (item["total"] / max_total * 100.0) if max_total > 0 else 0.0
        bar = make_bar(ratio, 8)
        lines.append("")
        lines.append(f"<b><code>{item['date']}</code></b>{tag}{rb}")
        lines.append(f"<code>{bar}</code>  <b>{ltr(fmt_gb(item['total']))}</b>")
        lines.append(
            f"• دانلود: {ltr(fmt_gb(item['rx']))}  |  آپلود: {ltr(fmt_gb(item['tx']))}"
        )
    return "\n".join(lines)


def format_cycles(db, sid: str) -> str:
    srv = db.servers.find_one({"_id": sid})
    name = html.escape(srv.get("name", sid)) if srv else html.escape(sid)
    docs = list(db.cycles.find({"server_id": sid}).sort("ended_at", -1).limit(8))
    if not docs:
        return (
            f"🗓 <b>تاریخچه دوره‌های {name}</b>\n\n"
            "هنوز دوره آرشیوشده‌ای ثبت نشده است.\n"
            "وقتی از منوی تنظیمات روی «شروع دوره جدید» بزنی، آمار دوره قبلی این‌جا ذخیره می‌شود."
        )
    lines = [f"🗓 <b>تاریخچه دوره‌های {name}</b>"]
    for c in docs:
        q_gb = float(c.get("quota_gb", 0))
        q_txt = ltr(fmt_quota(q_gb)) if q_gb > 0 else "تنظیم‌نشده"
        block = [
            f"<code>{c['cycle_start']}</code> تا <code>{c['cycle_end']}</code>",
            f"• محاسبه‌شده ({mode_label(c.get('mode', 'both'))}): <b>{ltr(fmt_gb(c['used_bytes']))}</b>",
            f"• سقف دوره: <b>{q_txt}</b>",
            f"• دانلود خام: {ltr(fmt_gb(c['rx']))}  |  آپلود خام: {ltr(fmt_gb(c['tx']))}",
        ]
        lines.append("")
        lines.append("<blockquote>" + "\n".join(block) + "</blockquote>")
    return "\n".join(lines)


# ---------------- Inline Keyboards ----------------

def kb_dashboard_row() -> list:
    if PUBLIC_URL and DASH_SECRET:
        return [{"text": "📈 باز کردن داشبورد وب", "url": f"{PUBLIC_URL}/?key={DASH_SECRET}"}]
    return []


def kb_server_detail(sid: str, single: bool = False) -> dict:
    rows = [
        [{"text": "🔄 بروزرسانی آمار", "callback_data": f"srv:{sid}"}],
        [
            {"text": "📅 ۷ روز اخیر", "callback_data": f"7d:{sid}"},
            {"text": "🗓 تاریخچه دوره‌ها", "callback_data": f"cyc:{sid}"},
        ],
        [{"text": "⚙️ تنظیمات و شارژ", "callback_data": f"cfg:{sid}"}],
    ]
    dash_row = kb_dashboard_row()
    if dash_row:
        rows.append(dash_row)
    if not single:
        rows.append([{"text": "🔙 بازگشت به همه سرورها", "callback_data": "home"}])
    return {"inline_keyboard": rows}


def kb_home(db) -> dict:
    srvs = list(db.servers.find().sort("_id", 1))
    if not srvs:
        rows = [[{"text": "🔄 بررسی مجدد", "callback_data": "home"}]]
        dash_row = kb_dashboard_row()
        if dash_row:
            rows.append(dash_row)
        return {"inline_keyboard": rows}
    if len(srvs) == 1:
        return kb_server_detail(srvs[0]["_id"], single=True)

    rows = []
    for srv in srvs:
        st = build_server_stats(db, srv)
        dot, _ = status_info(
            st["online"], st["mins_ago"], st["alert_down"], st["alert_source"]
        )
        pct_part = f" • {min(st['pct'], 999):.0f}%" if st["quota_gb"] > 0 else ""
        rows.append(
            [{"text": f"{dot} {st['name']}{pct_part}", "callback_data": f"srv:{st['id']}"}]
        )
    rows.append([{"text": "🔄 بروزرسانی لیست", "callback_data": "home"}])
    dash_row = kb_dashboard_row()
    if dash_row:
        rows.append(dash_row)
    return {"inline_keyboard": rows}


def kb_settings(sid: str) -> dict:
    return {
        "inline_keyboard": [
            [
                {"text": "📦 تنظیم سقف حجم", "callback_data": f"sqm:{sid}"},
                {"text": "➕ افزودن شارژ", "callback_data": f"aqm:{sid}"},
            ],
            [
                {"text": "🔄 شروع دوره جدید", "callback_data": f"ncm:{sid}"},
                {"text": "🧮 مصرف قبلی", "callback_data": f"off:{sid}"},
            ],
            [
                {"text": "⚖️ معیار محاسبه", "callback_data": f"mdm:{sid}"},
                {"text": "✏️ تغییر نام", "callback_data": f"nm:{sid}"},
            ],
            [{"text": "🔙 بازگشت به گزارش سرور", "callback_data": f"srv:{sid}"}],
        ]
    }


def kb_setquota(sid: str) -> dict:
    return {
        "inline_keyboard": [
            [
                {"text": "500 GB", "callback_data": f"sq:500:{sid}"},
                {"text": "1,000 GB", "callback_data": f"sq:1000:{sid}"},
                {"text": "1,500 GB", "callback_data": f"sq:1500:{sid}"},
            ],
            [
                {"text": "2,000 GB", "callback_data": f"sq:2000:{sid}"},
                {"text": "3,000 GB", "callback_data": f"sq:3000:{sid}"},
                {"text": "5,000 GB", "callback_data": f"sq:5000:{sid}"},
            ],
            [{"text": "✍️ وارد کردن عدد دلخواه", "callback_data": f"sqc:{sid}"}],
            [{"text": "🔙 بازگشت", "callback_data": f"cfg:{sid}"}],
        ]
    }


def kb_addquota(sid: str) -> dict:
    return {
        "inline_keyboard": [
            [
                {"text": "+100 GB", "callback_data": f"aq:100:{sid}"},
                {"text": "+250 GB", "callback_data": f"aq:250:{sid}"},
                {"text": "+500 GB", "callback_data": f"aq:500:{sid}"},
            ],
            [
                {"text": "+1,000 GB", "callback_data": f"aq:1000:{sid}"},
                {"text": "+2,000 GB", "callback_data": f"aq:2000:{sid}"},
            ],
            [{"text": "✍️ وارد کردن عدد دلخواه", "callback_data": f"aqc:{sid}"}],
            [{"text": "🔙 بازگشت", "callback_data": f"cfg:{sid}"}],
        ]
    }


def kb_mode(sid: str, current_mode: str) -> dict:
    def label(m: str, txt: str) -> str:
        return f"✅ {txt}" if current_mode == m else txt

    return {
        "inline_keyboard": [
            [{"text": label("both", "مجموع ورودی + خروجی (RX + TX)"), "callback_data": f"md:both:{sid}"}],
            [
                {"text": label("tx", "فقط آپلود (TX)"), "callback_data": f"md:tx:{sid}"},
                {"text": label("rx", "فقط دانلود (RX)"), "callback_data": f"md:rx:{sid}"},
            ],
            [{"text": label("max", "جهت بزرگ‌تر (Max)"), "callback_data": f"md:max:{sid}"}],
            [{"text": "🔙 بازگشت", "callback_data": f"cfg:{sid}"}],
        ]
    }


def kb_newcycle(sid: str, quota_gb: float) -> dict:
    rows = []
    if quota_gb > 0:
        rows.append(
            [
                {
                    "text": f"✅ تایید و شروع با سقف {fmt_quota(quota_gb)}",
                    "callback_data": f"ncok:{sid}",
                }
            ]
        )
    rows.append([{"text": "✍️ تایید و شروع با سقف جدید", "callback_data": f"ncc:{sid}"}])
    rows.append([{"text": "❌ انصراف", "callback_data": f"cfg:{sid}"}])
    return {"inline_keyboard": rows}


def kb_offset(sid: str) -> dict:
    return {
        "inline_keyboard": [
            [{"text": "۰ گیگابایت (صفر کردن Offset)", "callback_data": f"off0:{sid}"}],
            [{"text": "❌ انصراف", "callback_data": f"cfg:{sid}"}],
        ]
    }


def kb_cancel(sid: str) -> dict:
    return {
        "inline_keyboard": [
            [{"text": "❌ انصراف", "callback_data": f"cfg:{sid}"}],
        ]
    }


def kb_back_from_sub(sid: str, refresh_cb: str) -> dict:
    return {
        "inline_keyboard": [
            [{"text": "🔄 بروزرسانی", "callback_data": refresh_cb}],
            [{"text": "🔙 بازگشت به گزارش سرور", "callback_data": f"srv:{sid}"}],
        ]
    }


def kb_alert(sid: str) -> dict:
    return {
        "inline_keyboard": [
            [
                {"text": "📊 جزئیات سرور", "callback_data": f"srv:{sid}"},
                {"text": "➕ افزودن شارژ", "callback_data": f"aqm:{sid}"},
            ]
        ]
    }


def kb_down_alert(sid: str) -> dict:
    return {
        "inline_keyboard": [
            [{"text": "📊 بررسی وضعیت سرور", "callback_data": f"srv:{sid}"}]
        ]
    }


# ---------------- Alerts & Watchdog ----------------

def check_and_send_alerts(db, srv: dict):
    quota_gb = float(srv.get("quota_gb", 0))
    if quota_gb <= 0:
        return
    used_b = calc_used_bytes(
        int(srv.get("cycle_rx", 0)),
        int(srv.get("cycle_tx", 0)),
        srv.get("billing_mode", "both"),
    ) + int(srv.get("cycle_offset_bytes", 0))
    pct = used_b / (quota_gb * GIB) * 100.0
    alerted = set(srv.get("alerted_pct", []))
    for th in [75, 90, 95, 100]:
        if pct >= th and th not in alerted:
            db.servers.update_one({"_id": srv["_id"]}, {"$addToSet": {"alerted_pct": th}})
            rem = max(0, int(quota_gb * GIB) - used_b)
            bar = make_bar(pct, 10)
            pct_txt = f"{min(pct, 999.9):.1f}%"
            send_tg(
                ADMIN_CHAT_ID,
                f"⚠️ <b>هشدار مصرف حجم — {html.escape(srv.get('name', srv['_id']))}</b>\n\n"
                f"<code>{bar}</code>  <b>{ltr(pct_txt)}</b>\n"
                f"• مصرف‌شده: <b>{ltr(fmt_gb(used_b))}</b> از <b>{ltr(fmt_quota(quota_gb))}</b>\n"
                f"• باقی‌مانده: <b>{ltr(fmt_gb(rem))}</b>\n"
                f"• معیار: {mode_label(srv.get('billing_mode', 'both'))}",
                kb_alert(srv["_id"]),
            )


def watchdog_check_once():
    if not MONGO_URI or not BOT_TOKEN or not ADMIN_CHAT_ID:
        return
    db = get_db()
    now = now_utc()
    for srv in db.servers.find():
        last_seen = srv.get("last_seen")
        if not isinstance(last_seen, datetime):
            continue
        diff = (now - last_seen).total_seconds()
        if diff >= OFFLINE_TIMEOUT_SEC and not srv.get("alert_down", False):
            res = db.servers.update_one(
                {"_id": srv["_id"], "alert_down": {"$ne": True}},
                {
                    "$set": {
                        "alert_down": True,
                        "alert_down_since": last_seen,
                        "alert_down_source": "watchdog",
                    }
                },
            )
            if res.modified_count > 0:
                mins = int(diff // 60)
                name = html.escape(srv.get("name", srv["_id"]))
                send_tg(
                    ADMIN_CHAT_ID,
                    f"🔴 <b>هشدار عدم دریافت گزارش — {name}</b>\n\n"
                    f"بیش از <b>{mins} دقیقه</b> است که آمار ترافیک از این سرور نرسیده است.\n"
                    f"• آخرین گزارش: {mins} دقیقه پیش\n"
                    f"• زمان هشدار: <code>{now_irst_time()}</code>\n"
                    f"• منبع بررسی: پایش پشتیبان (Render)",
                    kb_down_alert(srv["_id"]),
                )


async def watchdog_loop():
    await asyncio.sleep(30)
    while True:
        try:
            await asyncio.to_thread(watchdog_check_once)
        except Exception:
            pass
        await asyncio.sleep(WATCHDOG_INTERVAL_SEC)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task = asyncio.create_task(watchdog_loop())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


app = FastAPI(lifespan=lifespan)


# ---------------- Actions Helpers ----------------

def apply_set_quota(db, sid: str, q_gb: float) -> Optional[dict]:
    srv = db.servers.find_one({"_id": sid})
    if not srv:
        return None
    used_b = calc_used_bytes(
        int(srv.get("cycle_rx", 0)),
        int(srv.get("cycle_tx", 0)),
        srv.get("billing_mode", "both"),
    ) + int(srv.get("cycle_offset_bytes", 0))
    db.servers.update_one(
        {"_id": sid},
        {"$set": {"quota_gb": q_gb, "alerted_pct": recalc_alerted(used_b, q_gb)}},
    )
    return db.servers.find_one({"_id": sid})


def apply_add_quota(db, sid: str, add_gb: float) -> Optional[dict]:
    srv = db.servers.find_one({"_id": sid})
    if not srv:
        return None
    new_q = float(srv.get("quota_gb", 0)) + add_gb
    used_b = calc_used_bytes(
        int(srv.get("cycle_rx", 0)),
        int(srv.get("cycle_tx", 0)),
        srv.get("billing_mode", "both"),
    ) + int(srv.get("cycle_offset_bytes", 0))
    db.servers.update_one(
        {"_id": sid},
        {"$set": {"quota_gb": new_q, "alerted_pct": recalc_alerted(used_b, new_q)}},
    )
    return db.servers.find_one({"_id": sid})


def apply_set_offset(db, sid: str, off_gb: float) -> Optional[dict]:
    srv = db.servers.find_one({"_id": sid})
    if not srv:
        return None
    off_b = int(off_gb * GIB)
    used_b = calc_used_bytes(
        int(srv.get("cycle_rx", 0)),
        int(srv.get("cycle_tx", 0)),
        srv.get("billing_mode", "both"),
    ) + off_b
    q_gb = float(srv.get("quota_gb", 0))
    db.servers.update_one(
        {"_id": sid},
        {
            "$set": {
                "cycle_offset_bytes": off_b,
                "alerted_pct": recalc_alerted(used_b, q_gb),
            }
        },
    )
    return db.servers.find_one({"_id": sid})


def apply_new_cycle(db, sid: str, new_q: Optional[float] = None) -> tuple[Optional[dict], int]:
    srv = db.servers.find_one({"_id": sid})
    if not srv:
        return (None, 0)
    final_q = float(srv.get("quota_gb", 0)) if new_q is None else new_q
    today_str = today_irst()
    c_rx = int(srv.get("cycle_rx", 0))
    c_tx = int(srv.get("cycle_tx", 0))
    mode = srv.get("billing_mode", "both")
    used_b = calc_used_bytes(c_rx, c_tx, mode) + int(srv.get("cycle_offset_bytes", 0))
    db.cycles.insert_one(
        {
            "server_id": sid,
            "cycle_start": srv.get("cycle_start", today_str),
            "cycle_end": today_str,
            "rx": c_rx,
            "tx": c_tx,
            "offset_bytes": int(srv.get("cycle_offset_bytes", 0)),
            "used_bytes": used_b,
            "quota_gb": float(srv.get("quota_gb", 0)),
            "mode": mode,
            "ended_at": now_utc(),
        }
    )
    db.servers.update_one(
        {"_id": sid},
        {
            "$set": {
                "cycle_start": today_str,
                "cycle_rx": 0,
                "cycle_tx": 0,
                "cycle_offset_bytes": 0,
                "quota_gb": final_q,
                "alerted_pct": [],
            }
        },
    )
    return (db.servers.find_one({"_id": sid}), used_b)


# ---------------- FastAPI Routes ----------------

@app.api_route("/api/alert", methods=["GET", "POST"])
def server_alert(
    server: str,
    key: str,
    status: str,
    source: str = "netwatch",
):
    if not INGEST_SECRET or key != INGEST_SECRET:
        raise HTTPException(status_code=401, detail="unauthorized")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,32}", server):
        raise HTTPException(status_code=400, detail="invalid server id")
    st_norm = status.strip().lower()
    if st_norm not in ("down", "up"):
        raise HTTPException(status_code=400, detail="invalid status")

    db = get_db()
    ts = now_utc()
    srv = db.servers.find_one({"_id": server})
    name = html.escape(srv.get("name", server)) if srv else html.escape(server)

    if st_norm == "down":
        if srv and srv.get("alert_down", False):
            return {"ok": True, "skipped": "already_down"}
        if srv:
            db.servers.update_one(
                {"_id": server},
                {
                    "$set": {
                        "alert_down": True,
                        "alert_down_since": ts,
                        "alert_down_source": source,
                    }
                },
            )
        send_tg(
            ADMIN_CHAT_ID,
            f"🔴 <b>هشدار قطعی سرور — {name}</b>\n\n"
            f"ارتباط با سرور از سمت ردیوس قطع شد.\n"
            f"• زمان تشخیص: <code>{now_irst_time()}</code>\n"
            f"• منبع بررسی: Netwatch (ردیوس)",
            kb_down_alert(server) if srv else None,
        )
        return {"ok": True, "alert": "down_sent"}

    if srv and not srv.get("alert_down", False):
        return {"ok": True, "skipped": "already_up"}

    dur_txt = "نامشخص"
    if srv:
        down_since = srv.get("alert_down_since")
        if isinstance(down_since, datetime):
            dur_txt = fmt_duration((ts - down_since).total_seconds())
        db.servers.update_one(
            {"_id": server},
            {
                "$set": {
                    "alert_down": False,
                    "alert_down_since": None,
                    "alert_down_source": "",
                }
            },
        )
    send_tg(
        ADMIN_CHAT_ID,
        f"🟢 <b>وصل شدن مجدد سرور — {name}</b>\n\n"
        f"سرور دوباره در دسترس قرار گرفت.\n"
        f"• مدت قطعی: <b>{dur_txt}</b>\n"
        f"• زمان برگشت: <code>{now_irst_time()}</code>",
        kb_down_alert(server) if srv else None,
    )
    return {"ok": True, "alert": "up_sent", "duration": dur_txt}


@app.api_route("/api/ingest", methods=["GET", "POST"])
def ingest(
    server: str,
    key: str,
    rx: int,
    tx: int,
    uptime: str = "",
    sync: int = 0,
):
    if not INGEST_SECRET or key != INGEST_SECRET:
        raise HTTPException(status_code=401, detail="unauthorized")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,32}", server):
        raise HTTPException(status_code=400, detail="invalid server id")
    if rx < 0 or tx < 0:
        raise HTTPException(status_code=400, detail="invalid counters")

    db = get_db()
    ts = now_utc()
    today_str = today_irst()
    up_sec = parse_uptime(uptime)

    srv = db.servers.find_one({"_id": server})
    if not srv or sync == 1:
        up_val = up_sec if up_sec is not None else 0
        if not srv:
            db.servers.insert_one(
                {
                    "_id": server,
                    "name": server,
                    "last_rx": rx,
                    "last_tx": tx,
                    "last_uptime_sec": up_val,
                    "last_seen": ts,
                    "cycle_start": today_str,
                    "cycle_rx": rx,
                    "cycle_tx": tx,
                    "cycle_offset_bytes": 0,
                    "quota_gb": 0,
                    "billing_mode": "both",
                    "alerted_pct": [],
                    "alert_down": False,
                    "alert_down_since": None,
                    "alert_down_source": "",
                }
            )
        else:
            db.servers.update_one(
                {"_id": server},
                {
                    "$set": {
                        "last_rx": rx,
                        "last_tx": tx,
                        "last_uptime_sec": up_val,
                        "last_seen": ts,
                        "cycle_rx": rx,
                        "cycle_tx": tx,
                    }
                },
            )
        db.daily_usage.update_one(
            {"server_id": server, "date": today_str},
            {"$set": {"rx": rx, "tx": tx}},
            upsert=True,
        )
        updated = db.servers.find_one({"_id": server})
        if updated:
            check_and_send_alerts(db, updated)
        return {"ok": True, "status": "synced_with_current"}

    prev_rx = int(srv.get("last_rx", rx))
    prev_tx = int(srv.get("last_tx", tx))
    prev_up = int(srv.get("last_uptime_sec", 0))

    rebooted = (
        (rx < prev_rx)
        or (tx < prev_tx)
        or (up_sec is not None and up_sec < prev_up)
    )
    if rebooted:
        d_rx, d_tx = rx, tx
    else:
        d_rx, d_tx = rx - prev_rx, tx - prev_tx

    set_fields = {"last_rx": rx, "last_tx": tx, "last_seen": ts}
    if up_sec is not None:
        set_fields["last_uptime_sec"] = up_sec

    db.servers.update_one(
        {"_id": server},
        {"$set": set_fields, "$inc": {"cycle_rx": d_rx, "cycle_tx": d_tx}},
    )
    db.daily_usage.update_one(
        {"server_id": server, "date": today_str},
        {
            "$inc": {
                "rx": d_rx,
                "tx": d_tx,
                "reboots": 1 if rebooted else 0,
            }
        },
        upsert=True,
    )

    if srv.get("alert_down", False) and srv.get("alert_down_source") == "watchdog":
        down_since = srv.get("alert_down_since")
        dur_txt = (
            fmt_duration((ts - down_since).total_seconds())
            if isinstance(down_since, datetime)
            else "نامشخص"
        )
        db.servers.update_one(
            {"_id": server},
            {
                "$set": {
                    "alert_down": False,
                    "alert_down_since": None,
                    "alert_down_source": "",
                }
            },
        )
        send_tg(
            ADMIN_CHAT_ID,
            f"🟢 <b>ازسرگیری گزارش سرور — {html.escape(srv.get('name', server))}</b>\n\n"
            f"ارسال آمار ترافیک دوباره برقرار شد.\n"
            f"• مدت وقفه: <b>{dur_txt}</b>\n"
            f"• زمان برگشت: <code>{now_irst_time()}</code>",
            kb_down_alert(server),
        )

    updated = db.servers.find_one({"_id": server})
    if updated:
        check_and_send_alerts(db, updated)

    return {
        "ok": True,
        "rebooted": rebooted,
        "delta_mb": round((d_rx + d_tx) / (1024 ** 2), 2),
    }


@app.post("/api/telegram")
async def telegram_webhook(request: Request):
    if TG_WEBHOOK_SECRET:
        hdr = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
        if hdr != TG_WEBHOOK_SECRET:
            raise HTTPException(status_code=403, detail="forbidden")

    data = await request.json()
    db = get_db()

    # ---------- Button Callbacks ----------
    if "callback_query" in data:
        cb = data["callback_query"]
        cb_id = cb.get("id", "")
        msg = cb.get("message") or {}
        chat_id = str(msg.get("chat", {}).get("id", ""))
        msg_id = msg.get("message_id")

        if chat_id != ADMIN_CHAT_ID:
            answer_cb(cb_id)
            return {"ok": True}

        clear_pending(db, chat_id)
        cb_data = cb.get("data", "")
        is_single = db.servers.count_documents({}) <= 1

        if cb_data in ("home", "refresh"):
            answer_cb(cb_id, "آمار بروزرسانی شد")
            edit_tg(chat_id, msg_id, format_home_view(db), kb_home(db))
            return {"ok": True}

        if cb_data.startswith("srv:"):
            sid = cb_data[4:]
            srv = db.servers.find_one({"_id": sid})
            if not srv:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            answer_cb(cb_id, "بروزرسانی شد")
            edit_tg(chat_id, msg_id, format_server_card(db, srv), kb_server_detail(sid, single=is_single))
            return {"ok": True}

        if cb_data.startswith("7d:"):
            sid = cb_data[3:]
            answer_cb(cb_id)
            edit_tg(chat_id, msg_id, format_7days(db, sid), kb_back_from_sub(sid, f"7d:{sid}"))
            return {"ok": True}

        if cb_data.startswith("cyc:"):
            sid = cb_data[4:]
            answer_cb(cb_id)
            edit_tg(chat_id, msg_id, format_cycles(db, sid), kb_back_from_sub(sid, f"cyc:{sid}"))
            return {"ok": True}

        if cb_data.startswith("cfg:"):
            sid = cb_data[4:]
            srv = db.servers.find_one({"_id": sid})
            if not srv:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            answer_cb(cb_id)
            name = html.escape(srv.get("name", sid))
            q_gb = float(srv.get("quota_gb", 0))
            q_txt = ltr(fmt_quota(q_gb)) if q_gb > 0 else "تنظیم نشده"
            off_gb = int(srv.get("cycle_offset_bytes", 0)) / GIB
            text = (
                f"⚙️ <b>تنظیمات و شارژ — {name}</b>\n\n"
                f"<blockquote>"
                f"• سقف فعلی: <b>{q_txt}</b>\n"
                f"• معیار محاسبه: <b>{mode_label(srv.get('billing_mode', 'both'))}</b>\n"
                f"• مصرف قبلی (Offset): <b>{ltr(f'{off_gb:,.2f} GB')}</b>\n"
                f"• شروع دوره: <code>{srv.get('cycle_start', today_irst())}</code>"
                f"</blockquote>\n\n"
                "گزینه مورد نظر را انتخاب کن:"
            )
            edit_tg(chat_id, msg_id, text, kb_settings(sid))
            return {"ok": True}

        if cb_data.startswith("sqm:"):
            sid = cb_data[4:]
            srv = db.servers.find_one({"_id": sid})
            if not srv:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            answer_cb(cb_id)
            q_gb = float(srv.get("quota_gb", 0))
            q_txt = ltr(fmt_quota(q_gb)) if q_gb > 0 else "تنظیم نشده"
            edit_tg(
                chat_id,
                msg_id,
                f"📦 <b>تنظیم سقف حجم — {html.escape(srv.get('name', sid))}</b>\n\n"
                f"سقف فعلی: <b>{q_txt}</b>\n"
                "یکی از مقادیر آماده را بزن یا عدد دلخواه وارد کن:",
                kb_setquota(sid),
            )
            return {"ok": True}

        if cb_data.startswith("sq:"):
            _, val_s, sid = cb_data.split(":", 2)
            q_gb = float(val_s)
            updated = apply_set_quota(db, sid, q_gb)
            if not updated:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            answer_cb(cb_id, f"سقف روی {fmt_quota(q_gb)} تنظیم شد")
            notice = f"✅ سقف حجم روی <b>{ltr(fmt_quota(q_gb))}</b> تنظیم شد."
            edit_tg(chat_id, msg_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            return {"ok": True}

        if cb_data.startswith("sqc:"):
            sid = cb_data[4:]
            set_pending(db, chat_id, {"type": "setquota", "sid": sid})
            answer_cb(cb_id)
            edit_tg(
                chat_id,
                msg_id,
                "✍️ <b>سقف حجم دلخواه</b>\n\n"
                "عدد سقف حجم را به <b>گیگابایت</b> بفرست (مثال: <code>750</code> یا <code>1200</code>):",
                kb_cancel(sid),
            )
            return {"ok": True}

        if cb_data.startswith("aqm:"):
            sid = cb_data[4:]
            srv = db.servers.find_one({"_id": sid})
            if not srv:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            answer_cb(cb_id)
            q_gb = float(srv.get("quota_gb", 0))
            edit_tg(
                chat_id,
                msg_id,
                f"➕ <b>افزودن شارژ — {html.escape(srv.get('name', sid))}</b>\n\n"
                f"سقف فعلی: <b>{ltr(fmt_quota(q_gb))}</b>\n"
                "این مقدار به سقف فعلی اضافه می‌شود و مصرف این دوره صفر نمی‌شود:",
                kb_addquota(sid),
            )
            return {"ok": True}

        if cb_data.startswith("aq:"):
            _, val_s, sid = cb_data.split(":", 2)
            add_gb = float(val_s)
            updated = apply_add_quota(db, sid, add_gb)
            if not updated:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            new_q = float(updated.get("quota_gb", 0))
            answer_cb(cb_id, f"+{fmt_quota(add_gb)} اضافه شد")
            notice = f"✅ <b>{ltr(fmt_quota(add_gb))}</b> اضافه شد (سقف جدید: <b>{ltr(fmt_quota(new_q))}</b>)."
            edit_tg(chat_id, msg_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            return {"ok": True}

        if cb_data.startswith("aqc:"):
            sid = cb_data[4:]
            set_pending(db, chat_id, {"type": "addquota", "sid": sid})
            answer_cb(cb_id)
            edit_tg(
                chat_id,
                msg_id,
                "✍️ <b>مقدار شارژ دلخواه</b>\n\n"
                "مقدار حجمی که می‌خواهی اضافه شود را به <b>گیگابایت</b> بفرست (مثال: <code>300</code>):",
                kb_cancel(sid),
            )
            return {"ok": True}

        if cb_data.startswith("mdm:"):
            sid = cb_data[4:]
            srv = db.servers.find_one({"_id": sid})
            if not srv:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            answer_cb(cb_id)
            curr = srv.get("billing_mode", "both")
            edit_tg(
                chat_id,
                msg_id,
                f"⚖️ <b>معیار محاسبه حجم — {html.escape(srv.get('name', sid))}</b>\n\n"
                "<blockquote>"
                "• <b>مجموع (RX + TX):</b> دقیق‌ترین حالت بدبینانه برای اکثر دیتاسنترها\n"
                "• <b>فقط آپلود (TX):</b> وقتی دیتاسنتر فقط خروجی را حساب کند\n"
                "• <b>فقط دانلود (RX):</b> وقتی فقط ورودی حساب شود\n"
                "• <b>جهت بزرگ‌تر (Max):</b> فقط سمت پرمصرف‌تر حساب می‌شود"
                "</blockquote>\n\n"
                "معیار مورد نظر را انتخاب کن:",
                kb_mode(sid, curr),
            )
            return {"ok": True}

        if cb_data.startswith("md:"):
            _, mode, sid = cb_data.split(":", 2)
            if mode not in ("both", "tx", "rx", "max"):
                answer_cb(cb_id, "حالت نامعتبر", show_alert=True)
                return {"ok": True}
            srv = db.servers.find_one({"_id": sid})
            if not srv:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            used_b = calc_used_bytes(
                int(srv.get("cycle_rx", 0)), int(srv.get("cycle_tx", 0)), mode
            ) + int(srv.get("cycle_offset_bytes", 0))
            db.servers.update_one(
                {"_id": sid},
                {
                    "$set": {
                        "billing_mode": mode,
                        "alerted_pct": recalc_alerted(used_b, float(srv.get("quota_gb", 0))),
                    }
                },
            )
            updated = db.servers.find_one({"_id": sid})
            answer_cb(cb_id, f"معیار تغییر کرد: {mode_label(mode)}")
            notice = f"✅ معیار محاسبه روی <b>{mode_label(mode)}</b> قرار گرفت."
            edit_tg(chat_id, msg_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            return {"ok": True}

        if cb_data.startswith("ncm:"):
            sid = cb_data[4:]
            srv = db.servers.find_one({"_id": sid})
            if not srv:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            answer_cb(cb_id)
            st = build_server_stats(db, srv)
            q_gb = float(srv.get("quota_gb", 0))
            edit_tg(
                chat_id,
                msg_id,
                f"🔄 <b>شروع دوره جدید — {html.escape(st['name'])}</b>\n\n"
                "آمار دوره فعلی پاک نمی‌شود و در «🗓 تاریخچه دوره‌ها» آرشیو می‌شود:\n"
                "<blockquote>"
                f"• شروع دوره فعلی: <code>{st['cycle_start']}</code>\n"
                f"• مصرف فعلی: <b>{ltr(fmt_gb(st['used_bytes']))}</b>"
                "</blockquote>\n\n"
                "دوره جدید از امروز با مصرف صفر شروع شود؟",
                kb_newcycle(sid, q_gb),
            )
            return {"ok": True}

        if cb_data.startswith("ncok:"):
            sid = cb_data[5:]
            updated, archived_b = apply_new_cycle(db, sid, None)
            if not updated:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            answer_cb(cb_id, "دوره جدید شروع شد")
            notice = (
                f"✅ دوره قبلی آرشیو شد ({ltr(fmt_gb(archived_b))}).\n"
                f"دوره جدید از <code>{today_irst()}</code> شروع شد."
            )
            edit_tg(chat_id, msg_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            return {"ok": True}

        if cb_data.startswith("ncc:"):
            sid = cb_data[4:]
            set_pending(db, chat_id, {"type": "newcycle", "sid": sid})
            answer_cb(cb_id)
            edit_tg(
                chat_id,
                msg_id,
                "✍️ <b>سقف دوره جدید</b>\n\n"
                "سقف حجم دوره جدید را به <b>گیگابایت</b> بفرست (مثال: <code>1000</code>):",
                kb_cancel(sid),
            )
            return {"ok": True}

        if cb_data.startswith("off:"):
            sid = cb_data[4:]
            srv = db.servers.find_one({"_id": sid})
            if not srv:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            set_pending(db, chat_id, {"type": "setoffset", "sid": sid})
            answer_cb(cb_id)
            curr_off = int(srv.get("cycle_offset_bytes", 0)) / GIB
            edit_tg(
                chat_id,
                msg_id,
                f"🧮 <b>مصرف قبلی (Offset) — {html.escape(srv.get('name', sid))}</b>\n\n"
                f"مقدار فعلی: <b>{ltr(f'{curr_off:,.2f} GB')}</b>\n"
                "اگر قبل از نصب این ربات مقداری مصرف شده بود، عدد آن را به <b>گیگابایت</b> بفرست (مثال: <code>120</code>):",
                kb_offset(sid),
            )
            return {"ok": True}

        if cb_data.startswith("off0:"):
            sid = cb_data[5:]
            updated = apply_set_offset(db, sid, 0.0)
            if not updated:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            answer_cb(cb_id, "Offset صفر شد")
            notice = "✅ مقدار مصرف قبلی (Offset) صفر شد."
            edit_tg(chat_id, msg_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            return {"ok": True}

        if cb_data.startswith("nm:"):
            sid = cb_data[3:]
            srv = db.servers.find_one({"_id": sid})
            if not srv:
                answer_cb(cb_id, "سرور پیدا نشد", show_alert=True)
                return {"ok": True}
            set_pending(db, chat_id, {"type": "name", "sid": sid})
            answer_cb(cb_id)
            edit_tg(
                chat_id,
                msg_id,
                f"✏️ <b>تغییر نام نمایشی</b>\n\n"
                f"نام فعلی: <b>{html.escape(srv.get('name', sid))}</b>\n"
                "نام جدید را بفرست (مثال: <code>سرور ۲ ایران</code>):",
                kb_cancel(sid),
            )
            return {"ok": True}

        answer_cb(cb_id)
        return {"ok": True}

    # ---------- Text Messages ----------
    msg = data.get("message") or {}
    chat_id = str(msg.get("chat", {}).get("id", ""))
    if chat_id != ADMIN_CHAT_ID:
        return {"ok": True}

    text = (msg.get("text") or "").strip()
    if not text:
        return {"ok": True}

    is_single = db.servers.count_documents({}) <= 1

    if text.startswith("/"):
        clear_pending(db, chat_id)
        parts = text.split()
        cmd = parts[0].split("@")[0].lower()

        if cmd in ("/start", "/stats", "/help", "/menu"):
            send_tg(chat_id, format_home_view(db), kb_home(db))
        elif cmd == "/7days" and len(parts) >= 2:
            sid = parts[1]
            send_tg(chat_id, format_7days(db, sid), kb_back_from_sub(sid, f"7d:{sid}"))
        elif cmd == "/setquota" and len(parts) >= 3:
            val = parse_gb_input(parts[2])
            if val is None:
                send_tg(chat_id, "مقدار نامعتبر است. بهتر است از دکمه‌های منوی <code>/start</code> استفاده کنی.")
                return {"ok": True}
            updated = apply_set_quota(db, parts[1], val)
            if updated:
                notice = f"✅ سقف حجم روی <b>{ltr(fmt_quota(val))}</b> تنظیم شد."
                send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(parts[1], single=is_single))
            else:
                send_tg(chat_id, "سرور پیدا نشد.")
        elif cmd == "/addquota" and len(parts) >= 3:
            val = parse_gb_input(parts[2])
            if val is None or val <= 0:
                send_tg(chat_id, "مقدار نامعتبر است.")
                return {"ok": True}
            updated = apply_add_quota(db, parts[1], val)
            if updated:
                notice = f"✅ <b>{ltr(fmt_quota(val))}</b> اضافه شد."
                send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(parts[1], single=is_single))
            else:
                send_tg(chat_id, "سرور پیدا نشد.")
        elif cmd == "/newcycle" and len(parts) >= 2:
            new_q = parse_gb_input(parts[2]) if len(parts) >= 3 else None
            updated, arch_b = apply_new_cycle(db, parts[1], new_q)
            if updated:
                notice = f"✅ دوره قبلی آرشیو شد ({ltr(fmt_gb(arch_b))}). دوره جدید شروع شد."
                send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(parts[1], single=is_single))
            else:
                send_tg(chat_id, "سرور پیدا نشد.")
        elif cmd == "/setoffset" and len(parts) >= 3:
            val = parse_gb_input(parts[2])
            if val is None:
                send_tg(chat_id, "مقدار نامعتبر است.")
                return {"ok": True}
            updated = apply_set_offset(db, parts[1], val)
            if updated:
                notice = f"✅ مصرف قبلی (Offset) روی <b>{ltr(f'{val:,.2f} GB')}</b> ثبت شد."
                send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(parts[1], single=is_single))
            else:
                send_tg(chat_id, "سرور پیدا نشد.")
        elif cmd == "/mode" and len(parts) >= 3:
            mode = parts[2].lower()
            if mode not in ("both", "tx", "rx", "max"):
                send_tg(chat_id, "از دکمه «⚖️ معیار محاسبه» داخل منوی تنظیمات استفاده کن.")
                return {"ok": True}
            srv = db.servers.find_one({"_id": parts[1]})
            if not srv:
                send_tg(chat_id, "سرور پیدا نشد.")
                return {"ok": True}
            used_b = calc_used_bytes(int(srv.get("cycle_rx", 0)), int(srv.get("cycle_tx", 0)), mode) + int(srv.get("cycle_offset_bytes", 0))
            db.servers.update_one(
                {"_id": parts[1]},
                {"$set": {"billing_mode": mode, "alerted_pct": recalc_alerted(used_b, float(srv.get("quota_gb", 0)))}},
            )
            updated = db.servers.find_one({"_id": parts[1]})
            notice = f"✅ معیار محاسبه روی <b>{mode_label(mode)}</b> قرار گرفت."
            send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(parts[1], single=is_single))
        elif cmd == "/name" and len(parts) >= 3:
            new_name = " ".join(parts[2:])[:60]
            res = db.servers.update_one({"_id": parts[1]}, {"$set": {"name": new_name}})
            if res.matched_count == 0:
                send_tg(chat_id, "سرور پیدا نشد.")
            else:
                updated = db.servers.find_one({"_id": parts[1]})
                notice = f"✅ نام نمایشی به <b>{html.escape(new_name)}</b> تغییر کرد."
                send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(parts[1], single=is_single))
        else:
            send_tg(chat_id, format_home_view(db), kb_home(db))
        return {"ok": True}

    pending = get_pending(db, chat_id)
    if pending:
        ptype = pending.get("type")
        sid = pending.get("sid", "")

        if ptype == "name":
            new_name = text[:60].strip()
            if not new_name:
                send_tg(chat_id, "نام نمی‌تواند خالی باشد. دوباره بفرست یا انصراف بزن:", kb_cancel(sid))
                return {"ok": True}
            clear_pending(db, chat_id)
            res = db.servers.update_one({"_id": sid}, {"$set": {"name": new_name}})
            if res.matched_count == 0:
                send_tg(chat_id, "سرور پیدا نشد.", kb_home(db))
                return {"ok": True}
            updated = db.servers.find_one({"_id": sid})
            notice = f"✅ نام نمایشی به <b>{html.escape(new_name)}</b> تغییر کرد."
            send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            return {"ok": True}

        val = parse_gb_input(text)
        if val is None or (ptype == "addquota" and val <= 0):
            send_tg(
                chat_id,
                "مقدار نامعتبر است. فقط عدد مثبت بر حسب گیگابایت بفرست (مثال: <code>750</code>):",
                kb_cancel(sid),
            )
            return {"ok": True}

        clear_pending(db, chat_id)

        if ptype == "setquota":
            updated = apply_set_quota(db, sid, val)
            if updated:
                notice = f"✅ سقف حجم روی <b>{ltr(fmt_quota(val))}</b> تنظیم شد."
                send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            else:
                send_tg(chat_id, "سرور پیدا نشد.", kb_home(db))
        elif ptype == "addquota":
            updated = apply_add_quota(db, sid, val)
            if updated:
                new_q = float(updated.get("quota_gb", 0))
                notice = f"✅ <b>{ltr(fmt_quota(val))}</b> اضافه شد (سقف جدید: <b>{ltr(fmt_quota(new_q))}</b>)."
                send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            else:
                send_tg(chat_id, "سرور پیدا نشد.", kb_home(db))
        elif ptype == "newcycle":
            updated, arch_b = apply_new_cycle(db, sid, val)
            if updated:
                notice = (
                    f"✅ دوره قبلی آرشیو شد ({ltr(fmt_gb(arch_b))}).\n"
                    f"دوره جدید با سقف <b>{ltr(fmt_quota(val))}</b> شروع شد."
                )
                send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            else:
                send_tg(chat_id, "سرور پیدا نشد.", kb_home(db))
        elif ptype == "setoffset":
            updated = apply_set_offset(db, sid, val)
            if updated:
                notice = f"✅ مصرف قبلی (Offset) روی <b>{ltr(f'{val:,.2f} GB')}</b> ثبت شد."
                send_tg(chat_id, format_server_card(db, updated, notice=notice), kb_server_detail(sid, single=is_single))
            else:
                send_tg(chat_id, "سرور پیدا نشد.", kb_home(db))
        return {"ok": True}

    send_tg(chat_id, format_home_view(db), kb_home(db))
    return {"ok": True}


@app.get("/api/cron/daily")
def daily_cron(request: Request):
    if CRON_SECRET:
        if request.headers.get("Authorization") != f"Bearer {CRON_SECRET}":
            raise HTTPException(status_code=401, detail="unauthorized")
    db = get_db()
    send_tg(ADMIN_CHAT_ID, format_cron_report(db), kb_home(db))
    return {"ok": True}


@app.get("/", response_class=HTMLResponse)
def dashboard(key: str = ""):
    if not DASH_SECRET or key != DASH_SECRET:
        return HTMLResponse("<h3>Unauthorized — use ?key=YOUR_DASH_SECRET</h3>", status_code=401)
    db = get_db()
    srvs = list(db.servers.find().sort("_id", 1))
    stats = [build_server_stats(db, s) for s in srvs]
    payload = json.dumps(stats, ensure_ascii=False).replace("</", "<\\/")

    tpl = """<!doctype html>
<html lang="fa" dir="rtl">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>داشبورد ترافیک سرورها</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
  <style>
    body{margin:0;background:#0f172a;color:#e2e8f0;font-family:tahoma,system-ui,sans-serif;padding:20px}
    .wrap{max-width:1050px;margin:auto}
    h1{font-size:20px;margin:0 0 18px}
    .card{background:#1e293b;border:1px solid #334155;border-radius:14px;padding:18px;margin-bottom:20px}
    .row{display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px}
    .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin:14px 0}
    .kpi{background:#0f172a;border-radius:10px;padding:12px}
    .kpi small{color:#94a3b8;display:block;margin-bottom:4px}
    .kpi b{font-size:17px}
    .bar-bg{background:#0f172a;height:14px;border-radius:8px;overflow:hidden;margin:10px 0 6px}
    .bar-fg{height:100%;transition:.3s}
    .badge{padding:3px 10px;border-radius:20px;font-size:12px}
    .on{background:#064e3b;color:#6ee7b7}.off{background:#7f1d1d;color:#fca5a5}
    table{width:100%;border-collapse:collapse;margin-top:14px;font-size:13px}
    th,td{padding:8px;border-bottom:1px solid #334155;text-align:center}
    th{color:#94a3b8}
    canvas{max-height:240px;margin-top:12px}
  </style>
</head>
<body>
<div class="wrap">
  <h1>📊 مانیتورینگ تجمعی ترافیک سرورها</h1>
  <div id="root"></div>
</div>
<script>
const DATA = __PAYLOAD__;
const GIB = 1024 ** 3;
const fmt = b => (b / GIB).toFixed(2) + " GB";
const root = document.getElementById("root");
if (!DATA.length) {
  root.innerHTML = '<div class="card">هنوز هیچ دیتایی از میکروتیک ارسال نشده است.</div>';
}
DATA.forEach((s, idx) => {
  const card = document.createElement("div");
  card.className = "card";
  const color = s.pct >= 90 ? "#ef4444" : s.pct >= 75 ? "#f59e0b" : "#10b981";
  const statusCls = s.online ? "on" : "off";
  const statusTxt = (s.alert_down && s.alert_source === "netwatch")
    ? "قطع شده (ردیوس)"
    : (s.online ? `آنلاین (${s.mins_ago} دقیقه پیش)` : `آفلاین/تاخیر (${s.mins_ago ?? "-"} دقیقه پیش)`);
  const quotaBlock = s.quota_gb > 0 ? `
    <div class="bar-bg"><div class="bar-fg" style="width:${Math.min(100, s.pct).toFixed(1)}%;background:${color}"></div></div>
    <div style="font-size:13px;color:#cbd5e1">
      مصرف: ${fmt(s.used_bytes)} از ${s.quota_gb.toFixed(0)} GB (${s.pct.toFixed(1)}%) —
      باقی‌مانده: <b>${fmt(s.rem_bytes)}</b> —
      تخمین اتمام: <b>${s.est_days !== null ? s.est_days.toFixed(1) + " روز" : "نامشخص"}</b>
    </div>` : `<div style="font-size:13px;color:#94a3b8">سقف حجم تنظیم نشده</div>`;

  const rowsHtml = [...s.series].reverse().slice(0, 10).map(d =>
    `<tr><td>${d.date}</td><td>${fmt(d.rx)}</td><td>${fmt(d.tx)}</td><td><b>${fmt(d.total)}</b></td><td>${d.reboots}</td></tr>`
  ).join("");

  const header = document.createElement("div");
  header.className = "row";
  const hTitle = document.createElement("div");
  const hName = document.createElement("b");
  hName.style.fontSize = "17px";
  hName.textContent = `${s.name} (${s.id})`;
  hTitle.appendChild(hName);
  const badge = document.createElement("span");
  badge.className = `badge ${statusCls}`;
  badge.textContent = statusTxt;
  header.appendChild(hTitle);
  header.appendChild(badge);
  card.appendChild(header);

  const body = document.createElement("div");
  body.innerHTML = `
    <div class="grid">
      <div class="kpi"><small>مصرف امروز (RX + TX)</small><b>${fmt(s.today_total)}</b><small>↓ ${fmt(s.today_rx)} | ↑ ${fmt(s.today_tx)}</small></div>
      <div class="kpi"><small>کل دوره جاری (از ${s.cycle_start})</small><b>${fmt(s.used_bytes)}</b><small>حالت: ${s.mode.toUpperCase()}</small></div>
      <div class="kpi"><small>میانگین روزانه</small><b>${fmt(s.avg_daily_bytes)}</b><small>${s.days_elapsed} روز سپری‌شده</small></div>
      <div class="kpi"><small>آمار خام دوره</small><b>↓ ${fmt(s.cycle_rx)}</b><small>↑ ${fmt(s.cycle_tx)}</small></div>
    </div>
    ${quotaBlock}
    <canvas id="ch_${idx}"></canvas>
    <table><thead><tr><th>تاریخ</th><th>RX</th><th>TX</th><th>جمع</th><th>ریبوت</th></tr></thead><tbody>${rowsHtml}</tbody></table>
  `;
  card.appendChild(body);
  root.appendChild(card);

  if (window.Chart) {
    new Chart(document.getElementById(`ch_${idx}`), {
      type: "bar",
      data: {
        labels: s.series.map(d => d.date.slice(5)),
        datasets: [
          { label: "RX (GB)", data: s.series.map(d => +(d.rx / GIB).toFixed(2)), backgroundColor: "#38bdf8" },
          { label: "TX (GB)", data: s.series.map(d => +(d.tx / GIB).toFixed(2)), backgroundColor: "#a78bfa" },
        ]
      },
      options: {
        responsive: true,
        scales: {
          x: { stacked: true, ticks: { color: "#cbd5e1" } },
          y: { stacked: true, ticks: { color: "#cbd5e1" } }
        },
        plugins: { legend: { labels: { color: "#e2e8f0" } } }
      }
    });
  }
});
</script>
</body>
</html>"""
    return HTMLResponse(tpl.replace("__PAYLOAD__", payload))
