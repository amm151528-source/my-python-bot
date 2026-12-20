#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
NewsPro - ربات خبرگذار بله با Webhook
نیازمندی‌ها:
    pip install flask requests feedparser apscheduler python-dotenv

متغیرهای محیطی:
    BALE_TOKEN       توکن ربات بله
    ADMIN_ID         شناسه عددی مدیر
    WEBHOOK_URL      آدرس عمومی HTTPS وب‌هوک، مثلا https://example.com/webhook
    WEBHOOK_SECRET   رمز دلخواه برای بررسی درخواست وب‌هوک (اختیاری)
    PORT             پورت اجرا (پیش‌فرض 8080)

اجرا:
    python bot.py

نکته:
- ربات باید در کانال مقصد مدیر باشد و اجازه ارسال پیام داشته باشد.
- کاربر باید ربات را در گفت‌وگوی خصوصی Start کند.
- خرید اشتراک در این نسخه با ارسال رسید/توضیح و تایید دستی مدیر انجام می‌شود.
- هر کانال می‌تواند یک دسته خبری انتخاب کند. فاصله ارسال پیش‌فرض 5 دقیقه است.
- منابع از RSS عمومی و قابل‌دسترسی استفاده می‌شوند؛ پوشش «تمام سایت‌ها» ممکن نیست.
"""

import os
import re
import json
import time
import html
import sqlite3
import logging
import hashlib
from datetime import datetime, timedelta, timezone
from threading import Lock
from urllib.parse import urlparse

import requests
import feedparser
from flask import Flask, request, jsonify
from apscheduler.schedulers.background import BackgroundScheduler
from dotenv import load_dotenv

load_dotenv()

# ---------------------------- تنظیمات ----------------------------

BOT_TOKEN = os.getenv("BALE_TOKEN", "").strip()
ADMIN_ID_RAW = os.getenv("ADMIN_ID", "").strip()
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").strip()
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
PORT = int(os.getenv("PORT", "8080"))
DB_PATH = os.getenv("DB_PATH", "newspro.sqlite3")
BALE_API = f"https://tapi.bale.ai/bot{BOT_TOKEN}"

try:
    ADMIN_ID = int(ADMIN_ID_RAW)
except (TypeError, ValueError):
    ADMIN_ID = 0

app = Flask(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger("NewsPro")
db_lock = Lock()
http = requests.Session()
http.headers.update({"User-Agent": "NewsProBot/1.0 (+RSS reader)"})

# منابع RSS نمونه. مدیر می‌تواند در جدول feeds منبع جدید اضافه کند.
CATEGORIES = {
    "sport": "⚽ اخبار ورزشی",
    "iran": "🇮🇷 اخبار ایران",
    "world": "🌍 اخبار جهان",
    "war": "⚔️ اخبار جنگ و نظامی",
    "tech": "💻 اخبار فناوری",
    "economy": "💰 اخبار اقتصادی",
    "entertainment": "🎬 اخبار سرگرمی",
}

DEFAULT_FEEDS = [
    ("sport", "ورزش سه", "https://www.varzesh3.com/rss/all"),
    ("sport", "BBC Sport", "https://feeds.bbci.co.uk/sport/rss.xml"),
    ("world", "BBC فارسی جهان", "https://feeds.bbci.co.uk/persian/world/rss.xml"),
    ("world", "Reuters World", "https://feeds.reuters.com/Reuters/worldNews"),
    ("iran", "BBC فارسی ایران", "https://feeds.bbci.co.uk/persian/iran/rss.xml"),
    ("tech", "The Verge", "https://www.theverge.com/rss/index.xml"),
    ("economy", "Reuters Business", "https://feeds.reuters.com/reuters/businessNews"),
    ("entertainment", "BBC Entertainment", "https://feeds.bbci.co.uk/news/entertainment_and_arts/rss.xml"),
    # اخبار جنگ از منابع عمومی خبری؛ دسته‌بندی موضوعی با عنوان و توضیح RSS انجام می‌شود.
    ("war", "BBC World", "https://feeds.bbci.co.uk/news/world/rss.xml"),
]

PLAN_PRICE = 15000
PLAN_DAYS = 30
DEFAULT_INTERVAL_MINUTES = 5
MAX_POST_LENGTH = 900

# ---------------------------- دیتابیس ----------------------------

def db():
    conn = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with db_lock:
        con = db()
        cur = con.cursor()
        cur.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            first_name TEXT DEFAULT '',
            username TEXT DEFAULT '',
            created_at TEXT NOT NULL,
            state TEXT DEFAULT '',
            temp TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS channels (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            owner_id INTEGER NOT NULL,
            chat_id TEXT NOT NULL UNIQUE,
            title TEXT DEFAULT '',
            category TEXT NOT NULL,
            active INTEGER DEFAULT 0,
            interval_minutes INTEGER DEFAULT 5,
            created_at TEXT NOT NULL,
            last_sent TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS subscriptions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL,
            channel_id INTEGER,
            status TEXT NOT NULL DEFAULT 'pending',
            amount INTEGER NOT NULL DEFAULT 15000,
            days INTEGER NOT NULL DEFAULT 30,
            starts_at TEXT DEFAULT '',
            expires_at TEXT DEFAULT '',
            receipt TEXT DEFAULT '',
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS feeds (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            category TEXT NOT NULL,
            title TEXT NOT NULL,
            url TEXT NOT NULL UNIQUE,
            enabled INTEGER DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS sent_items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            channel_id INTEGER NOT NULL,
            item_hash TEXT NOT NULL,
            sent_at TEXT NOT NULL,
            UNIQUE(channel_id, item_hash)
        );
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """)
        for category, title, url in DEFAULT_FEEDS:
            cur.execute(
                "INSERT OR IGNORE INTO feeds(category,title,url,enabled) VALUES(?,?,?,1)",
                (category, title, url)
            )
        cur.execute(
            "INSERT OR IGNORE INTO settings(key,value) VALUES('interval_minutes',?)",
            (str(DEFAULT_INTERVAL_MINUTES),)
        )
        con.commit()
        con.close()

def now_iso():
    return datetime.now(timezone.utc).isoformat()

def get_user(uid):
    con = db()
    row = con.execute("SELECT * FROM users WHERE user_id=?", (uid,)).fetchone()
    con.close()
    return row

def save_user(uid, first_name="", username=""):
    con = db()
    con.execute("""
        INSERT INTO users(user_id,first_name,username,created_at)
        VALUES(?,?,?,?)
        ON CONFLICT(user_id) DO UPDATE SET
          first_name=excluded.first_name, username=excluded.username
    """, (uid, first_name or "", username or "", now_iso()))
    con.commit()
    con.close()

def set_state(uid, state="", temp=""):
    con = db()
    con.execute("UPDATE users SET state=?, temp=? WHERE user_id=?", (state, temp, uid))
    con.commit()
    con.close()

def add_channel(owner_id, chat_id, title, category):
    con = db()
    con.execute("""
        INSERT INTO channels(owner_id,chat_id,title,category,active,interval_minutes,created_at)
        VALUES(?,?,?,?,0,?,?)
        ON CONFLICT(chat_id) DO UPDATE SET
          owner_id=excluded.owner_id,title=excluded.title,category=excluded.category
    """, (owner_id, str(chat_id), title, category, DEFAULT_INTERVAL_MINUTES, now_iso()))
    con.commit()
    con.close()

def active_subscription_for_channel(channel_id):
    con = db()
    row = con.execute("""
        SELECT * FROM subscriptions
        WHERE channel_id=? AND status='active' AND expires_at>?
        ORDER BY expires_at DESC LIMIT 1
    """, (channel_id, now_iso())).fetchone()
    con.close()
    return row

def get_setting(key, default):
    con = db()
    row = con.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    con.close()
    return row["value"] if row else default

# ---------------------------- API بله ----------------------------

def bale(method, payload=None, timeout=25):
    if not BOT_TOKEN:
        raise RuntimeError("توکن BALE_TOKEN تنظیم نشده است.")
    url = f"{BALE_API}/{method}"
    response = http.post(url, json=payload or {}, timeout=timeout)
    response.raise_for_status()
    data = response.json()
    if not data.get("ok", False):
        raise RuntimeError(f"Bale API {method}: {data}")
    return data.get("result")

def send_message(chat_id, text, reply_markup=None, parse_mode="HTML"):
    payload = {"chat_id": chat_id, "text": text, "disable_web_page_preview": False}
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_markup:
        payload["reply_markup"] = reply_markup
    return bale("sendMessage", payload)

def answer_callback(callback_id, text=""):
    try:
        bale("answerCallbackQuery", {"callback_query_id": callback_id, "text": text})
    except Exception:
        log.exception("answerCallbackQuery failed")

def main_keyboard():
    return {
        "keyboard": [
            [{"text": "➕ ثبت کانال"}, {"text": "📡 کانال‌های من"}],
            [{"text": "🗂 انتخاب دسته خبر"}, {"text": "💳 خرید اشتراک"}],
            [{"text": "📊 راهنما و وضعیت"}]
        ],
        "resize_keyboard": True
    }

def inline_category_keyboard(prefix="cat"):
    rows = []
    for key, title in CATEGORIES.items():
        rows.append([{"text": title, "callback_data": f"{prefix}:{key}"}])
    return {"inline_keyboard": rows}

def admin_keyboard():
    return {"keyboard": [
        [{"text": "📈 آمار ربات"}, {"text": "🧾 خریدهای در انتظار"}],
        [{"text": "➕ افزودن منبع RSS"}, {"text": "⏱ تغییر فاصله ارسال"}],
        [{"text": "📣 خبر فوری"}, {"text": "📚 فهرست منابع"}],
        [{"text": "🏠 منوی اصلی"}]
    ], "resize_keyboard": True}

# ---------------------------- رابط کاربری ----------------------------

def is_admin(uid):
    return ADMIN_ID and int(uid) == ADMIN_ID

def start_text():
    return (
        "سلام! به <b>NewsPro</b> خوش آمدی 📰\n\n"
        "با این ربات می‌توانی برای کانالت خبرگذاری خودکار راه‌اندازی کنی.\n"
        "۱) کانال را ثبت کن.\n۲) دسته خبری را انتخاب کن.\n"
        "۳) اشتراک ۳۰ روزه را فعال کن.\n"
        "پس از تأیید مدیریت، خبرها به‌صورت خودکار ارسال می‌شوند."
    )

def handle_start(chat_id, user):
    uid = user.get("id")
    save_user(uid, user.get("first_name", ""), user.get("username", ""))
    send_message(chat_id, start_text(), main_keyboard())

def prompt_channel(chat_id, uid):
    set_state(uid, "waiting_channel")
    send_message(
        chat_id,
        "آیدی کانال را بفرست؛ مثال:\n"
        "<code>@MyChannel</code> یا شناسه عددی کانال.\n\n"
        "ابتدا ربات را در کانال مدیر کن و اجازه ارسال پیام بده.",
        main_keyboard()
    )

def show_channels(chat_id, uid):
    con = db()
    rows = con.execute(
        "SELECT * FROM channels WHERE owner_id=? ORDER BY id DESC", (uid,)
    ).fetchall()
    con.close()
    if not rows:
        send_message(chat_id, "هنوز کانالی ثبت نکرده‌ای. از «➕ ثبت کانال» شروع کن.", main_keyboard())
        return
    lines = ["<b>کانال‌های ثبت‌شده:</b>"]
    for row in rows:
        status = "فعال" if row["active"] else "در انتظار اشتراک"
        cat = CATEGORIES.get(row["category"], row["category"])
        lines.append(f"• {html.escape(row['title'] or row['chat_id'])} — {cat} — {status}")
    send_message(chat_id, "\n".join(lines), main_keyboard())

def choose_category(chat_id, uid):
    set_state(uid, "waiting_category")
    send_message(chat_id, "دسته خبری کانالت را انتخاب کن:", inline_category_keyboard())

def create_subscription_request(uid, chat_id):
    con = db()
    channels = con.execute(
        "SELECT * FROM channels WHERE owner_id=? ORDER BY id DESC", (uid,)
    ).fetchall()
    con.close()
    if not channels:
        send_message(chat_id, "اول باید کانالت را با «➕ ثبت کانال» ثبت کنی.", main_keyboard())
        return
    buttons = []
    for ch in channels:
        label = (ch["title"] or ch["chat_id"])[:45]
        buttons.append([{"text": f"📰 {label}", "callback_data": f"buy:{ch['id']}"}])
    send_message(
        chat_id,
        f"اشتراک خبرگذاری خودکار\n\n"
        f"مدت: {PLAN_DAYS} روز\n"
        f"قیمت: {PLAN_PRICE:,} تومان\n"
        "همه دسته‌های خبری با همین قیمت ارائه می‌شوند.\n\n"
        "کانالی را که می‌خواهی فعال شود انتخاب کن:",
        {"inline_keyboard": buttons}
    )

def handle_text_message(message):
    chat = message.get("chat", {})
    chat_id = chat.get("id")
    user = message.get("from", {})
    uid = user.get("id")
    text = (message.get("text") or "").strip()
    if not uid or not chat_id:
        return
    save_user(uid, user.get("first_name", ""), user.get("username", ""))

    if text.startswith("/start"):
        handle_start(chat_id, user)
        return
    if text.startswith("/admin") and is_admin(uid):
        send_message(chat_id, "پنل مدیریت NewsPro:", admin_keyboard())
        return

    if is_admin(uid) and text == "🏠 منوی اصلی":
        send_message(chat_id, "منوی اصلی:", main_keyboard())
        return

    if is_admin(uid) and text == "📈 آمار ربات":
        con = db()
        users = con.execute("SELECT COUNT(*) n FROM users").fetchone()["n"]
        channels = con.execute("SELECT COUNT(*) n FROM channels").fetchone()["n"]
        active = con.execute("SELECT COUNT(*) n FROM channels WHERE active=1").fetchone()["n"]
        pending = con.execute("SELECT COUNT(*) n FROM subscriptions WHERE status='pending'").fetchone()["n"]
        con.close()
        send_message(chat_id, f"👥 کاربران: {users}\n📡 کانال‌ها: {channels}\n✅ فعال: {active}\n🧾 خریدهای منتظر: {pending}", admin_keyboard())
        return

    if is_admin(uid) and text == "🧾 خریدهای در انتظار":
        admin_pending(chat_id)
        return
    if is_admin(uid) and text == "📚 فهرست منابع":
        admin_feeds(chat_id)
        return
    if is_admin(uid) and text == "➕ افزودن منبع RSS":
        set_state(uid, "admin_feed_category")
        send_message(chat_id, "کلید دسته را بفرست:\n" + "\n".join(f"{k} = {v}" for k, v in CATEGORIES.items()), admin_keyboard())
        return
    if is_admin(uid) and text == "⏱ تغییر فاصله ارسال":
        set_state(uid, "admin_interval")
        send_message(chat_id, "فاصله ارسال را به دقیقه بفرست (حداقل 1، حداکثر 1440).", admin_keyboard())
        return
    if is_admin(uid) and text == "📣 خبر فوری":
        set_state(uid, "admin_breaking")
        send_message(chat_id, "متن خبر فوری را بفرست. برای ارسال به تمام کانال‌های فعال و دارای اشتراک استفاده می‌شود.", admin_keyboard())
        return

    row = get_user(uid)
    state = row["state"] if row else ""

    if state == "waiting_channel":
        channel_id = text
        if not (channel_id.startswith("@") or re.fullmatch(r"-?\d+", channel_id)):
            send_message(chat_id, "فرمت آیدی درست نیست. @username یا شناسه عددی بفرست.")
            return
        # تست دسترسی با ارسال پیام انجام نمی‌شود؛ کاربر باید ربات را مدیر کرده باشد.
        set_state(uid, "waiting_channel_title", channel_id)
        send_message(chat_id, "یک نام برای این کانال بفرست (مثلاً کانال ورزشی من):")
        return

    if state == "waiting_channel_title":
        channel_id = row["temp"]
        set_state(uid, "waiting_channel_category", json.dumps({"chat_id": channel_id, "title": text}, ensure_ascii=False))
        send_message(chat_id, "حالا دسته خبری را انتخاب کن:", inline_category_keyboard("newcat"))
        return

    if state == "waiting_receipt":
        sub_id = int(row["temp"])
        con = db()
        con.execute("UPDATE subscriptions SET receipt=? WHERE id=?", (text[:1000], sub_id))
        con.commit()
        sub = con.execute("SELECT * FROM subscriptions WHERE id=?", (sub_id,)).fetchone()
        con.close()
        set_state(uid, "")
        send_message(chat_id, "درخواست خرید ثبت شد. پس از بررسی مدیر، اشتراک فعال می‌شود.", main_keyboard())
        if ADMIN_ID:
            send_message(
                ADMIN_ID,
                f"🧾 <b>درخواست اشتراک جدید</b>\nشناسه درخواست: <code>{sub_id}</code>\n"
                f"کاربر: <code>{uid}</code>\nکانال: <code>{sub['channel_id']}</code>\n"
                f"مبلغ: {sub['amount']:,} تومان\nرسید/توضیح: {html.escape(text[:700])}",
                {"inline_keyboard": [[
                    {"text": "✅ تأیید", "callback_data": f"approve:{sub_id}"},
                    {"text": "❌ رد", "callback_data": f"reject:{sub_id}"}
                ]]}
            )
        return

    if is_admin(uid) and state == "admin_feed_category":
        if text not in CATEGORIES:
            send_message(chat_id, "کلید دسته معتبر نیست؛ یکی از کلیدهای بالا را بفرست.")
            return
        set_state(uid, "admin_feed_title", text)
        send_message(chat_id, "نام منبع را بفرست:")
        return
    if is_admin(uid) and state == "admin_feed_title":
        set_state(uid, "admin_feed_url", json.dumps({"category": row["temp"], "title": text}, ensure_ascii=False))
        send_message(chat_id, "آدرس کامل RSS را بفرست (باید با https:// یا http:// شروع شود):")
        return
    if is_admin(uid) and state == "admin_feed_url":
        try:
            data = json.loads(row["temp"])
            parsed = urlparse(text)
            if parsed.scheme not in ("http", "https") or not parsed.netloc:
                raise ValueError()
            con = db()
            con.execute("INSERT INTO feeds(category,title,url,enabled) VALUES(?,?,?,1)",
                        (data["category"], data["title"], text))
            con.commit()
            con.close()
            set_state(uid, "")
            send_message(chat_id, "منبع RSS اضافه شد. ✅", admin_keyboard())
        except sqlite3.IntegrityError:
            send_message(chat_id, "این آدرس قبلاً ثبت شده است.")
        except Exception:
            send_message(chat_id, "آدرس RSS معتبر نیست.")
        return
    if is_admin(uid) and state == "admin_interval":
        try:
            minutes = int(text)
            if not 1 <= minutes <= 1440:
                raise ValueError()
            con = db()
            con.execute("UPDATE settings SET value=? WHERE key='interval_minutes'", (str(minutes),))
            con.execute("UPDATE channels SET interval_minutes=?", (minutes,))
            con.commit()
            con.close()
            set_state(uid, "")
            send_message(chat_id, f"فاصله ارسال روی {minutes} دقیقه تنظیم شد. برای اثرگذاری فوری، ربات را یک‌بار راه‌اندازی مجدد کن.", admin_keyboard())
        except ValueError:
            send_message(chat_id, "عدد باید بین 1 تا 1440 باشد.")
        return
    if is_admin(uid) and state == "admin_breaking":
        set_state(uid, "")
        con = db()
        targets = con.execute("SELECT * FROM channels WHERE active=1").fetchall()
        con.close()
        sent = 0
        for ch in targets:
            try:
                send_message(ch["chat_id"], f"🚨 <b>خبر فوری</b>\n\n{html.escape(text)}")
                sent += 1
            except Exception:
                log.exception("Breaking news failed for channel %s", ch["chat_id"])
        send_message(chat_id, f"خبر فوری برای {sent} کانال ارسال شد.", admin_keyboard())
        return

    if text == "➕ ثبت کانال":
        prompt_channel(chat_id, uid)
    elif text == "📡 کانال‌های من":
        show_channels(chat_id, uid)
    elif text == "🗂 انتخاب دسته خبر":
        choose_category(chat_id, uid)
    elif text == "💳 خرید اشتراک":
        create_subscription_request(uid, chat_id)
    elif text == "📊 راهنما و وضعیت":
        send_message(
            chat_id,
            "راهنما:\n• ربات را در کانال مدیر کن.\n• کانال را ثبت و دسته خبر را انتخاب کن.\n"
            "• اشتراک ۳۰ روزه ۱۵٬۰۰۰ تومان است.\n• پس از تأیید مدیر، انتشار خودکار شروع می‌شود.\n"
            "• هر خبر با لینک منبع منتشر می‌شود.",
            main_keyboard()
        )
    else:
        send_message(chat_id, "از دکمه‌های منو استفاده کن یا /start را بزن.", main_keyboard())

def admin_pending(chat_id):
    con = db()
    rows = con.execute("SELECT * FROM subscriptions WHERE status='pending' ORDER BY id DESC LIMIT 20").fetchall()
    con.close()
    if not rows:
        send_message(chat_id, "درخواست پرداخت در انتظار وجود ندارد.", admin_keyboard())
        return
    for sub in rows:
        send_message(chat_id,
            f"درخواست #{sub['id']}\nکاربر: <code>{sub['user_id']}</code>\n"
            f"کانال: <code>{sub['channel_id']}</code>\nمبلغ: {sub['amount']:,} تومان\n"
            f"رسید: {html.escape(sub['receipt'] or 'هنوز ارسال نشده')}",
            {"inline_keyboard": [[
                {"text": "✅ تأیید", "callback_data": f"approve:{sub['id']}"},
                {"text": "❌ رد", "callback_data": f"reject:{sub['id']}"}
            ]]})

def admin_feeds(chat_id):
    con = db()
    rows = con.execute("SELECT * FROM feeds ORDER BY category,title").fetchall()
    con.close()
    lines = ["<b>منابع RSS ثبت‌شده:</b>"]
    for f in rows:
        lines.append(f"#{f['id']} [{f['category']}] {'🟢' if f['enabled'] else '🔴'} {html.escape(f['title'])}")
    send_message(chat_id, "\n".join(lines), admin_keyboard())

def handle_callback(callback):
    data = callback.get("data", "")
    callback_id = callback.get("id")
    user = callback.get("from", {})
    uid = user.get("id")
    message = callback.get("message", {})
    chat_id = (message.get("chat") or {}).get("id")
    if not uid:
        return
    answer_callback(callback_id)

    if data.startswith("cat:"):
        category = data.split(":", 1)[1]
        con = db()
        channels = con.execute("SELECT * FROM channels WHERE owner_id=?", (uid,)).fetchall()
        con.close()
        if not channels:
            set_state(uid, "waiting_channel")
            send_message(chat_id, "ابتدا کانال را ثبت کن.")
            return
        # انتخاب دسته برای آخرین کانال کاربر
        con = db()
        latest = con.execute("SELECT * FROM channels WHERE owner_id=? ORDER BY id DESC LIMIT 1", (uid,)).fetchone()
        con.execute("UPDATE channels SET category=? WHERE id=?", (category, latest["id"]))
        con.commit()
        con.close()
        send_message(chat_id, f"دسته کانال روی {CATEGORIES[category]} تنظیم شد. حالا اشتراک را تهیه کن.", main_keyboard())
        return

    if data.startswith("newcat:"):
        category = data.split(":", 1)[1]
        row = get_user(uid)
        try:
            temp = json.loads(row["temp"])
            add_channel(uid, temp["chat_id"], temp["title"], category)
            set_state(uid, "")
            send_message(chat_id,
                "کانال ثبت شد. ⚠️ مطمئن شو ربات در کانال مدیر و مجاز به ارسال پیام است.\n"
                "برای شروع انتشار، اشتراک تهیه کن.",
                main_keyboard())
        except Exception:
            log.exception("new channel callback failed")
            send_message(chat_id, "ثبت کانال ناموفق بود؛ دوباره تلاش کن.")
        return

    if data.startswith("buy:"):
        channel_db_id = int(data.split(":")[1])
        con = db()
        ch = con.execute("SELECT * FROM channels WHERE id=? AND owner_id=?", (channel_db_id, uid)).fetchone()
        if not ch:
            con.close()
            send_message(chat_id, "کانال پیدا نشد.")
            return
        cur = con.execute("""
            INSERT INTO subscriptions(user_id,channel_id,status,amount,days,created_at)
            VALUES(?,?,'pending',?,?,?)
        """, (uid, channel_db_id, PLAN_PRICE, PLAN_DAYS, now_iso()))
        sub_id = cur.lastrowid
        con.commit()
        con.close()
        set_state(uid, "waiting_receipt", str(sub_id))
        send_message(chat_id,
            f"درخواست اشتراک ۳۰ روزه برای {html.escape(ch['title'] or ch['chat_id'])} ثبت شد.\n"
            f"مبلغ: <b>{PLAN_PRICE:,} تومان</b>\n\n"
            "پس از پرداخت، کد پیگیری یا توضیح/تصویر رسید را به‌صورت متن بفرست تا برای مدیر ارسال شود.",
            main_keyboard())
        return

    if data.startswith("approve:") and is_admin(uid):
        sub_id = int(data.split(":")[1])
        con = db()
        sub = con.execute("SELECT * FROM subscriptions WHERE id=?", (sub_id,)).fetchone()
        if not sub or sub["status"] != "pending":
            con.close()
            send_message(chat_id, "این درخواست وجود ندارد یا قبلاً بررسی شده.")
            return
        start = datetime.now(timezone.utc)
        end = start + timedelta(days=int(sub["days"]))
        con.execute("UPDATE subscriptions SET status='active',starts_at=?,expires_at=? WHERE id=?",
                    (start.isoformat(), end.isoformat(), sub_id))
        con.execute("UPDATE channels SET active=1 WHERE id=?", (sub["channel_id"],))
        con.commit()
        con.close()
        send_message(sub["user_id"], f"اشتراک شما فعال شد. ✅\nاعتبار تا: {end.strftime('%Y-%m-%d %H:%M UTC')}", main_keyboard())
        send_message(chat_id, f"درخواست #{sub_id} تأیید و اشتراک فعال شد.", admin_keyboard())
        return

    if data.startswith("reject:") and is_admin(uid):
        sub_id = int(data.split(":")[1])
        con = db()
        sub = con.execute("SELECT * FROM subscriptions WHERE id=?", (sub_id,)).fetchone()
        if sub:
            con.execute("UPDATE subscriptions SET status='rejected' WHERE id=?", (sub_id,))
            con.commit()
        con.close()
        if sub:
            send_message(sub["user_id"], "درخواست اشتراک شما رد شد. برای پیگیری با مدیریت تماس بگیر.")
        send_message(chat_id, f"درخواست #{sub_id} رد شد.", admin_keyboard())
        return

# ---------------------------- موتور خبر ----------------------------

def normalize_text(value):
    value = re.sub(r"<[^>]+>", " ", value or "")
    value = html.unescape(value)
    return re.sub(r"\s+", " ", value).strip()

def extract_item(entry):
    title = normalize_text(entry.get("title", ""))
    link = entry.get("link", "")
    summary = normalize_text(entry.get("summary", "") or entry.get("description", ""))
    if not title or not link:
        return None
    if len(summary) > 420:
        summary = summary[:417].rsplit(" ", 1)[0] + "..."
    return {"title": title, "link": link, "summary": summary}

def item_hash(item):
    return hashlib.sha256((item["link"] or item["title"]).encode("utf-8")).hexdigest()

def fetch_latest(category, channel_db_id):
    con = db()
    feeds = con.execute(
        "SELECT * FROM feeds WHERE category=? AND enabled=1 ORDER BY id", (category,)
    ).fetchall()
    con.close()
    # جدیدترین خبرِ ارسال‌نشده را پیدا می‌کنیم؛ اگر خبر اول تکراری بود
    # سراغ خبر بعدی می‌رویم تا چرخه ارسال متوقف نشود.
    for feed in feeds:
        try:
            parsed = feedparser.parse(feed["url"])
            if parsed.bozo and not parsed.entries:
                continue
            for entry in parsed.entries[:30]:
                item = extract_item(entry)
                if not item:
                    continue
                digest = item_hash(item)
                con = db()
                exists = con.execute(
                    "SELECT 1 FROM sent_items WHERE channel_id=? AND item_hash=?",
                    (channel_db_id, digest)
                ).fetchone()
                con.close()
                if exists:
                    continue
                item["source"] = feed["title"]
                return item
        except Exception:
            log.exception("RSS fetch failed: %s", feed["url"])
    return None

def format_news(item, category):
    cat = CATEGORIES.get(category, "📰 اخبار")
    summary = f"\n\n{html.escape(item['summary'])}" if item.get("summary") else ""
    return (
        f"{cat}\n\n<b>{html.escape(item['title'])}</b>"
        f"{summary}\n\n"
        f"📰 منبع: {html.escape(item.get('source', 'منبع خبری'))}\n"
        f"🔗 <a href=\"{html.escape(item['link'], quote=True)}\">مشاهده خبر اصلی</a>"
    )

def publish_cycle():
    """هر دقیقه اجرا می‌شود؛ برای هر کانال فقط در موعد مقرر خبر می‌فرستد."""
    try:
        con = db()
        channels = con.execute("SELECT * FROM channels WHERE active=1").fetchall()
        con.close()
        now = datetime.now(timezone.utc)
        for ch in channels:
            try:
                subscription = active_subscription_for_channel(ch["id"])
                if not subscription:
                    con = db()
                    con.execute("UPDATE channels SET active=0 WHERE id=?", (ch["id"],))
                    con.commit()
                    con.close()
                    continue
                last = None
                if ch["last_sent"]:
                    try:
                        last = datetime.fromisoformat(ch["last_sent"])
                    except Exception:
                        last = None
                interval = max(1, int(ch["interval_minutes"] or DEFAULT_INTERVAL_MINUTES))
                if last and (now - last).total_seconds() < interval * 60:
                    continue

                item = fetch_latest(ch["category"], ch["id"])
                if not item:
                    log.warning("No RSS item for category=%s channel=%s", ch["category"], ch["chat_id"])
                    continue
                digest = item_hash(item)
                send_message(ch["chat_id"], format_news(item, ch["category"]))
                con = db()
                con.execute(
                    "INSERT OR IGNORE INTO sent_items(channel_id,item_hash,sent_at) VALUES(?,?,?)",
                    (ch["id"], digest, now_iso())
                )
                con.execute("UPDATE channels SET last_sent=? WHERE id=?", (now_iso(), ch["id"]))
                con.commit()
                con.close()
                log.info("Published news to %s: %s", ch["chat_id"], item["title"])
            except Exception:
                log.exception("Publishing failed for channel %s", ch["chat_id"])
    except Exception:
        log.exception("publish_cycle crashed")

def expire_subscriptions():
    try:
        now = now_iso()
        con = db()
        expired = con.execute(
            "SELECT DISTINCT channel_id FROM subscriptions WHERE status='active' AND expires_at<=?",
            (now,)
        ).fetchall()
        con.execute("UPDATE subscriptions SET status='expired' WHERE status='active' AND expires_at<=?", (now,))
        for row in expired:
            if row["channel_id"]:
                still_active = con.execute(
                    "SELECT 1 FROM subscriptions WHERE channel_id=? AND status='active' AND expires_at>?",
                    (row["channel_id"], now)
                ).fetchone()
                if not still_active:
                    con.execute("UPDATE channels SET active=0 WHERE id=?", (row["channel_id"],))
        con.commit()
        con.close()
    except Exception:
        log.exception("expire_subscriptions failed")

# ---------------------------- Webhook ----------------------------

@app.get("/")
def health():
    return jsonify({"ok": True, "service": "NewsPro Bale Webhook"})

@app.post("/webhook")
def webhook():
    if WEBHOOK_SECRET:
        supplied = request.headers.get("X-Bale-Secret", "")
        if supplied != WEBHOOK_SECRET:
            return jsonify({"ok": False, "error": "unauthorized"}), 403
    update = request.get_json(silent=True) or {}
    try:
        if "message" in update:
            handle_text_message(update["message"])
        elif "callback_query" in update:
            handle_callback(update["callback_query"])
        return jsonify({"ok": True})
    except Exception:
        log.exception("Webhook update processing failed: %s", json.dumps(update, ensure_ascii=False)[:1500])
        # پاسخ 200 برای جلوگیری از تکرار بی‌پایان آپدیت خراب؛ خطا در لاگ ذخیره می‌شود.
        return jsonify({"ok": True})

@app.get("/setup-webhook")
def setup_webhook():
    # این مسیر را فقط هنگام راه‌اندازی باز کنید؛ در محیط عمومی WEBHOOK_SECRET را تنظیم کنید.
    if not WEBHOOK_URL:
        return jsonify({"ok": False, "error": "WEBHOOK_URL is not configured"}), 400
    if not WEBHOOK_URL.startswith("https://"):
        return jsonify({"ok": False, "error": "Webhook must use HTTPS"}), 400
    try:
        result = bale("setWebhook", {"url": WEBHOOK_URL})
        return jsonify({"ok": True, "result": result})
    except Exception as exc:
        log.exception("setWebhook failed")
        return jsonify({"ok": False, "error": str(exc)}), 500

@app.get("/webhook-info")
def webhook_info():
    try:
        return jsonify({"ok": True, "result": bale("getWebhookInfo", {})})
    except Exception as exc:
        return jsonify({"ok": False, "error": str(exc)}), 500

# ---------------------------- راه‌اندازی ----------------------------

def validate_config():
    missing = []
    if not BOT_TOKEN:
        missing.append("BALE_TOKEN")
    if not ADMIN_ID:
        missing.append("ADMIN_ID")
    if not WEBHOOK_URL:
        missing.append("WEBHOOK_URL")
    if missing:
        log.warning("متغیرهای تنظیم‌نشده: %s", ", ".join(missing))

def main():
    init_db()
    validate_config()
    scheduler = BackgroundScheduler(timezone="UTC")
    scheduler.add_job(publish_cycle, "interval", minutes=1, id="publisher", max_instances=1, coalesce=True)
    scheduler.add_job(expire_subscriptions, "interval", minutes=1, id="subscription_expiry", max_instances=1)
    scheduler.start()
    log.info("NewsPro starting on port %s", PORT)
    # برای اجرای واقعی، یک worker کافی است تا scheduler تکراری اجرا نشود.
    app.run(host="0.0.0.0", port=PORT, threaded=True, use_reloader=False)

if __name__ == "__main__":
    main()
