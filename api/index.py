import html
import json
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse
from pymongo import MongoClient

app = FastAPI()

IRST = timezone(timedelta(hours=3, minutes=30))
GIB = 1024 ** 3

MONGO_URI = os.environ.get("MONGO_URI", "")
MONGO_DB = os.environ.get("MONGO_DB", "mikrotik_traffic")
INGEST_SECRET = os.environ.get("INGEST_SECRET", "")
DASH_SECRET = os.environ.get("DASH_SECRET", "") or INGEST_SECRET
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
ADMIN_CHAT_ID = str(os.environ.get("ADMIN_CHAT_ID", "")).strip()
CRON_SECRET = os.environ.get("CRON_SECRET", "")
TG_WEBHOOK_SECRET = os.environ.get("TG_WEBHOOK_SECRET", "")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")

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


def today_irst() -> str:
    return datetime.now(IRST).strftime("%Y-%m-%d")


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


def fmt_gb(b: int) -> str:
    return f"{b / GIB:.2f} GB"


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
        "both": "RX + TX",
        "tx": "فقط آپلود (TX)",
        "rx": "فقط دانلود (RX)",
        "max": "جهت بزرگ‌تر (Max)",
    }.get(mode, "RX + TX")


def send_tg(chat_id: str, text: str, reply_markup: Optional[dict] = None):
    if not BOT_TOKEN or not chat_id:
        return
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    try:
        httpx.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json=payload,
            timeout=10,
        )
    except Exception:
        pass


def answer_cb(cb_id: str):
    if not BOT_TOKEN or not cb_id:
        return
    try:
        httpx.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery",
            json={"callback_query_id": cb_id},
            timeout=5,
        )
    except Exception:
        pass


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

    last_seen = srv.get("last_seen")
    online = False
    mins_ago = None
    if isinstance(last_seen, datetime):
        diff = (now_utc() - last_seen).total_seconds()
        mins_ago = max(0, int(diff // 60))
        online = diff < 1500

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


def format_stats_text(db, title: str = "گزارش ترافیک سرورها") -> str:
    srvs = list(db.servers.find().sort("_id", 1))
    if not srvs:
        return "هنوز هیچ دیتایی از میکروتیک دریافت نشده است."
    lines = [f"📊 <b>{html.escape(title)}</b>\n"]
    for srv in srvs:
        st = build_server_stats(db, srv)
        dot = "🟢" if st["online"] else "🔴"
        seen_txt = (
            f"{st['mins_ago']} دقیقه پیش" if st["mins_ago"] is not None else "نامشخص"
        )
        lines.append(
            f"{dot} <b>{html.escape(st['name'])}</b> (<code>{html.escape(st['id'])}</code>)"
        )
        lines.append(f"• آخرین گزارش: {seen_txt}")
        lines.append(
            f"• امروز: <b>{fmt_gb(st['today_total'])}</b> "
            f"(↓ {fmt_gb(st['today_rx'])} | ↑ {fmt_gb(st['today_tx'])})"
        )
        if st["today_reboots"] > 0:
            lines.append(f"• ریبوت امروز: {st['today_reboots']} بار")
        lines.append(
            f"• دوره جاری (از {st['cycle_start']} — {st['days_elapsed']} روز):"
        )
        lines.append(
            f"  ↓ RX: {fmt_gb(st['cycle_rx'])} | ↑ TX: {fmt_gb(st['cycle_tx'])} | جمع: {fmt_gb(st['cycle_total'])}"
        )
        if st["offset_bytes"] > 0:
            lines.append(f"  + مصرف قبلی ثبت‌شده: {fmt_gb(st['offset_bytes'])}")
        lines.append(f"  معیار محاسبه ({mode_label(st['mode'])}): <b>{fmt_gb(st['used_bytes'])}</b>")
        if st["quota_gb"] > 0:
            est_txt = f"{st['est_days']:.1f} روز" if st["est_days"] is not None else "نامشخص"
            lines.append(
                f"  سقف: <b>{st['quota_gb']:.0f} GB</b> ({st['pct']:.1f}%) | "
                f"باقی‌مانده: <b>{fmt_gb(st['rem_bytes'])}</b>"
            )
            lines.append(
                f"  میانگین روزانه: {fmt_gb(st['avg_daily_bytes'])} | تخمین اتمام: <b>{est_txt}</b>"
            )
        else:
            lines.append("  سقف حجم هنوز تنظیم نشده (مثال: <code>/setquota s2 1000</code>)")
        lines.append("")
    return "\n".join(lines).strip()


def build_main_keyboard(db) -> dict:
    srvs = list(db.servers.find().sort("_id", 1))
    rows = [[{"text": "🔄 بروزرسانی آمار", "callback_data": "refresh"}]]
    for srv in srvs:
        sid = srv["_id"]
        rows.append(
            [
                {"text": f"📅 ۷ روز {sid}", "callback_data": f"7d:{sid}"},
                {"text": f"🗓 دوره‌های {sid}", "callback_data": f"cyc:{sid}"},
            ]
        )
    if PUBLIC_URL and DASH_SECRET:
        rows.append(
            [
                {
                    "text": "📈 باز کردن داشبورد وب",
                    "url": f"{PUBLIC_URL}/?key={DASH_SECRET}",
                }
            ]
        )
    return {"inline_keyboard": rows}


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
            send_tg(
                ADMIN_CHAT_ID,
                f"⚠️ <b>هشدار مصرف حجم — {html.escape(srv.get('name', srv['_id']))}</b>\n\n"
                f"مصرف به <b>{pct:.1f}%</b> از سقف <b>{quota_gb:.0f} GB</b> رسید.\n"
                f"• مصرف‌شده: <b>{fmt_gb(used_b)}</b>\n"
                f"• باقی‌مانده: <b>{fmt_gb(rem)}</b>\n"
                f"• معیار: {mode_label(srv.get('billing_mode', 'both'))}",
            )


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

    updated = db.servers.find_one({"_id": server})
    if updated:
        check_and_send_alerts(db, updated)

    return {
        "ok": True,
        "rebooted": rebooted,
        "delta_mb": round((d_rx + d_tx) / (1024 ** 2), 2),
    }


def format_7days(db, sid: str) -> str:
    srv = db.servers.find_one({"_id": sid})
    if not srv:
        return f"سرور <code>{html.escape(sid)}</code> پیدا نشد."
    st = build_server_stats(db, srv)
    lines = [f"📅 <b>۷ روز اخیر — {html.escape(st['name'])}</b>\n"]
    for item in reversed(st["series"][-7:]):
        rb = f" 🔁{item['reboots']}" if item["reboots"] > 0 else ""
        lines.append(
            f"<code>{item['date']}</code> → <b>{fmt_gb(item['total'])}</b> "
            f"(↓{fmt_gb(item['rx'])} | ↑{fmt_gb(item['tx'])}){rb}"
        )
    return "\n".join(lines)


def format_cycles(db, sid: str) -> str:
    docs = list(db.cycles.find({"server_id": sid}).sort("ended_at", -1).limit(10))
    if not docs:
        return f"هنوز دوره آرشیوشده‌ای برای <code>{html.escape(sid)}</code> ثبت نشده است."
    lines = [f"🗓 <b>تاریخچه دوره‌های {html.escape(sid)}</b>\n"]
    for c in docs:
        lines.append(
            f"• <code>{c['cycle_start']}</code> تا <code>{c['cycle_end']}</code>\n"
            f"  جمع: <b>{fmt_gb(c['rx'] + c['tx'])}</b> "
            f"(↓{fmt_gb(c['rx'])} | ↑{fmt_gb(c['tx'])}) | "
            f"محاسبه‌شده ({c.get('mode','both')}): {fmt_gb(c['used_bytes'])}"
        )
    return "\n".join(lines)


def recalc_alerted(used_b: int, quota_gb: float) -> list:
    if quota_gb <= 0:
        return []
    pct = used_b / (quota_gb * GIB) * 100.0
    return [th for th in [75, 90, 95, 100] if pct >= th]


@app.post("/api/telegram")
async def telegram_webhook(request: Request):
    if TG_WEBHOOK_SECRET:
        hdr = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
        if hdr != TG_WEBHOOK_SECRET:
            raise HTTPException(status_code=403, detail="forbidden")

    data = await request.json()
    db = get_db()

    if "callback_query" in data:
        cb = data["callback_query"]
        chat_id = str(cb.get("message", {}).get("chat", {}).get("id", ""))
        answer_cb(cb.get("id", ""))
        if chat_id != ADMIN_CHAT_ID:
            return {"ok": True}
        cb_data = cb.get("data", "")
        if cb_data == "refresh":
            send_tg(chat_id, format_stats_text(db), build_main_keyboard(db))
        elif cb_data.startswith("7d:"):
            send_tg(chat_id, format_7days(db, cb_data[3:]))
        elif cb_data.startswith("cyc:"):
            send_tg(chat_id, format_cycles(db, cb_data[4:]))
        return {"ok": True}

    msg = data.get("message") or {}
    chat_id = str(msg.get("chat", {}).get("id", ""))
    if chat_id != ADMIN_CHAT_ID:
        return {"ok": True}

    text = (msg.get("text") or "").strip()
    if not text:
        return {"ok": True}
    parts = text.split()
    cmd = parts[0].split("@")[0].lower()

    if cmd in ("/start", "/stats"):
        send_tg(chat_id, format_stats_text(db), build_main_keyboard(db))
    elif cmd == "/help":
        send_tg(
            chat_id,
            "<b>راهنمای دستورات ربات ترافیک</b>\n\n"
            "• <code>/stats</code> — گزارش کامل همه سرورها\n"
            "• <code>/7days s2</code> — جدول ۷ روز اخیر\n"
            "• <code>/setquota s2 1000</code> — تنظیم سقف حجم (GB)\n"
            "• <code>/addquota s2 500</code> — اضافه کردن حجم شارژ\n"
            "• <code>/newcycle s2 1000</code> — آرشیو دوره فعلی و شروع دوره جدید\n"
            "• <code>/setoffset s2 120</code> — ثبت مصرف قبلی این ماه (GB)\n"
            "• <code>/mode s2 both</code> — معیار حجم: <code>both</code> | <code>tx</code> | <code>rx</code> | <code>max</code>\n"
            "• <code>/name s2 سرور_۲_ایران</code> — تغییر نام نمایشی سرور",
        )
    elif cmd == "/7days" and len(parts) >= 2:
        send_tg(chat_id, format_7days(db, parts[1]))
    elif cmd == "/setquota" and len(parts) >= 3:
        sid = parts[1]
        try:
            q_gb = float(parts[2])
            assert q_gb >= 0
        except (ValueError, AssertionError):
            send_tg(chat_id, "مقدار حجم نامعتبر است. مثال: <code>/setquota s2 1000</code>")
            return {"ok": True}
        srv = db.servers.find_one({"_id": sid})
        if not srv:
            send_tg(chat_id, f"سرور <code>{html.escape(sid)}</code> پیدا نشد.")
            return {"ok": True}
        used_b = calc_used_bytes(
            int(srv.get("cycle_rx", 0)),
            int(srv.get("cycle_tx", 0)),
            srv.get("billing_mode", "both"),
        ) + int(srv.get("cycle_offset_bytes", 0))
        db.servers.update_one(
            {"_id": sid},
            {"$set": {"quota_gb": q_gb, "alerted_pct": recalc_alerted(used_b, q_gb)}},
        )
        send_tg(chat_id, f"✅ سقف حجم <b>{html.escape(sid)}</b> روی <b>{q_gb:.0f} GB</b> تنظیم شد.")
    elif cmd == "/addquota" and len(parts) >= 3:
        sid = parts[1]
        try:
            add_gb = float(parts[2])
            assert add_gb > 0
        except (ValueError, AssertionError):
            send_tg(chat_id, "مقدار نامعتبر است. مثال: <code>/addquota s2 500</code>")
            return {"ok": True}
        srv = db.servers.find_one({"_id": sid})
        if not srv:
            send_tg(chat_id, f"سرور <code>{html.escape(sid)}</code> پیدا نشد.")
            return {"ok": True}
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
        send_tg(
            chat_id,
            f"✅ <b>{add_gb:.0f} GB</b> اضافه شد. سقف جدید <b>{html.escape(sid)}</b>: <b>{new_q:.0f} GB</b>",
        )
    elif cmd == "/newcycle" and len(parts) >= 2:
        sid = parts[1]
        srv = db.servers.find_one({"_id": sid})
        if not srv:
            send_tg(chat_id, f"سرور <code>{html.escape(sid)}</code> پیدا نشد.")
            return {"ok": True}
        new_q = float(srv.get("quota_gb", 0))
        if len(parts) >= 3:
            try:
                new_q = float(parts[2])
                assert new_q >= 0
            except (ValueError, AssertionError):
                send_tg(chat_id, "مقدار حجم نامعتبر است. مثال: <code>/newcycle s2 1000</code>")
                return {"ok": True}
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
                    "quota_gb": new_q,
                    "alerted_pct": [],
                }
            },
        )
        send_tg(
            chat_id,
            f"✅ دوره قبلی <b>{html.escape(sid)}</b> آرشیو شد ({fmt_gb(used_b)}).\n"
            f"دوره جدید از <code>{today_str}</code> با سقف <b>{new_q:.0f} GB</b> شروع شد.",
        )
    elif cmd == "/setoffset" and len(parts) >= 3:
        sid = parts[1]
        try:
            off_gb = float(parts[2])
            assert off_gb >= 0
        except (ValueError, AssertionError):
            send_tg(chat_id, "مقدار نامعتبر است. مثال: <code>/setoffset s2 120</code>")
            return {"ok": True}
        srv = db.servers.find_one({"_id": sid})
        if not srv:
            send_tg(chat_id, f"سرور <code>{html.escape(sid)}</code> پیدا نشد.")
            return {"ok": True}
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
        send_tg(chat_id, f"✅ مصرف قبلی دوره برای <b>{html.escape(sid)}</b> روی <b>{off_gb:.2f} GB</b> ثبت شد.")
    elif cmd == "/mode" and len(parts) >= 3:
        sid = parts[1]
        mode = parts[2].lower()
        if mode not in ("both", "tx", "rx", "max"):
            send_tg(chat_id, "حالت مجاز: <code>both</code> | <code>tx</code> | <code>rx</code> | <code>max</code>")
            return {"ok": True}
        srv = db.servers.find_one({"_id": sid})
        if not srv:
            send_tg(chat_id, f"سرور <code>{html.escape(sid)}</code> پیدا نشد.")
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
        send_tg(chat_id, f"✅ معیار محاسبه <b>{html.escape(sid)}</b> روی <b>{mode_label(mode)}</b> قرار گرفت.")
    elif cmd == "/name" and len(parts) >= 3:
        sid = parts[1]
        new_name = " ".join(parts[2:])[:60]
        res = db.servers.update_one({"_id": sid}, {"$set": {"name": new_name}})
        if res.matched_count == 0:
            send_tg(chat_id, f"سرور <code>{html.escape(sid)}</code> پیدا نشد.")
        else:
            send_tg(chat_id, f"✅ نام <code>{html.escape(sid)}</code> به <b>{html.escape(new_name)}</b> تغییر کرد.")
    else:
        send_tg(chat_id, "برای دیدن لیست دستورات <code>/help</code> را بفرست.")

    return {"ok": True}


@app.get("/api/cron/daily")
def daily_cron(request: Request):
    if CRON_SECRET:
        if request.headers.get("Authorization") != f"Bearer {CRON_SECRET}":
            raise HTTPException(status_code=401, detail="unauthorized")
    db = get_db()
    send_tg(
        ADMIN_CHAT_ID,
        format_stats_text(db, f"گزارش شبانه ({today_irst()})"),
        build_main_keyboard(db),
    )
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
  const statusTxt = s.online ? `آنلاین (${s.mins_ago} دقیقه پیش)` : `آفلاین/تاخیر (${s.mins_ago ?? "-"} دقیقه پیش)`;
  const quotaBlock = s.quota_gb > 0 ? `
    <div class="bar-bg"><div class="bar-fg" style="width:${Math.min(100, s.pct).toFixed(1)}%;background:${color}"></div></div>
    <div style="font-size:13px;color:#cbd5e1">
      مصرف: ${fmt(s.used_bytes)} از ${s.quota_gb.toFixed(0)} GB (${s.pct.toFixed(1)}%) —
      باقی‌مانده: <b>${fmt(s.rem_bytes)}</b> —
      تخمین اتمام: <b>${s.est_days !== null ? s.est_days.toFixed(1) + " روز" : "نامشخص"}</b>
    </div>` : `<div style="font-size:13px;color:#94a3b8">سقف حجم تنظیم نشده (/setquota ${s.id} 1000)</div>`;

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
