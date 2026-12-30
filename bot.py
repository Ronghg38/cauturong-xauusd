import hashlib
import logging
import math
import os
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import requests
from flask import Flask, jsonify, request


# ==================== CẤU HÌNH ====================

def load_env():
    try:
        for raw in Path(".env").read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = (part.strip() for part in line.split("=", 1))
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            if key:
                os.environ.setdefault(key, value)
    except FileNotFoundError:
        pass


load_env()


def flag(name, default="0"):
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


def env_int(name, default, minimum, maximum):
    value = int(os.getenv(name, str(default)))
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} phải nằm trong khoảng {minimum}–{maximum}.")
    return value


def env_float(name, default, minimum, maximum):
    value = float(os.getenv(name, str(default)))
    if not math.isfinite(value) or not minimum <= value <= maximum:
        raise ValueError(f"{name} phải nằm trong khoảng {minimum}–{maximum}.")
    return value


TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "9171863129:AAE7F87ZEhMs-oAOpK9FSHZ9fc7FDMt3vhU").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "5931570040").strip()
ADMIN_SEND_TOKEN = os.getenv("ADMIN_SEND_TOKEN", "").strip()
BOT_LABEL = os.getenv("BOT_LABEL", "").strip() or "CAUTURONG"
DB_PATH = os.getenv("DB_PATH", "signal_bot_v3.db")

if not TOKEN:
    raise RuntimeError("Thiếu TELEGRAM_BOT_TOKEN trong Environment Variables.")
if not CHAT_ID:
    raise RuntimeError("Thiếu TELEGRAM_CHAT_ID trong Environment Variables.")

GOLD_SYMBOL = os.getenv("GOLD_SYMBOL", "GC=F").strip()
GOLD_DISPLAY = os.getenv("DISPLAY_SYMBOL", "XAUUSD").strip() or GOLD_SYMBOL
GOLD_OFFSET = env_float("GOLD_OFFSET", "-21.5", -100000.0, 100000.0)
GOLD_PIP_SIZE = env_float("PIP_SIZE", "0.01", 1e-6, 1000.0)

ENABLE_BTC = flag("ENABLE_BTC", "1")
BTC_SYMBOL = os.getenv("BTC_SYMBOL", "BTC-USD").strip()
BTC_DISPLAY = os.getenv("BTC_DISPLAY", "BTCUSDT").strip() or BTC_SYMBOL
BTC_OFFSET = env_float("BTC_OFFSET", "0.0", -100000.0, 100000.0)
BTC_PIP_SIZE = env_float("BTC_PIP_SIZE", "1.0", 1e-6, 10000.0)

BACKGROUND = flag("RUN_BACKGROUND", "1")
COMMANDS = flag("TELEGRAM_COMMANDS", "1")
BREAKOUT = flag("ENABLE_BREAKOUT", "1")
DEFAULT_NOTIFY_M5 = flag("NOTIFY_M5", "1")
DEFAULT_NOTIFY_M15 = flag("NOTIFY_M15", "1")
DEFAULT_NOTIFY_BTC = flag("NOTIFY_BTC", "1")

RENDER_EXTERNAL_URL = os.getenv("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
SELF_PING_URL = (
    os.getenv("SELF_PING_URL", "").strip()
    or (f"{RENDER_EXTERNAL_URL}/health" if RENDER_EXTERNAL_URL else "")
)
SELF_PING_SECONDS = env_int("SELF_PING_SECONDS", 240, 30, 900)
CMD_MAX_AGE_SECONDS = env_int("CMD_MAX_AGE_SECONDS", 900, 60, 86400)

MIN_EMA_SLOPE_ATR = env_float("MIN_EMA_SLOPE_ATR", "0.045", 0.0, 2.0)
MAX_SL_ATR_M5 = env_float("MAX_SL_ATR_M5", "1.35", 0.4, 5.0)
MAX_SL_ATR_M15 = env_float("MAX_SL_ATR_M15", "1.15", 0.4, 5.0)
MAX_SL_POINTS_M5 = env_float("MAX_SL_POINTS_M5", "4.50", 0.5, 50.0)
MAX_SL_POINTS_M15 = env_float("MAX_SL_POINTS_M15", "6.50", 0.5, 80.0)

MAX_SL_ATR_BTC_M5 = env_float("MAX_SL_ATR_BTC_M5", "1.35", 0.4, 5.0)
MAX_SL_ATR_BTC_M15 = env_float("MAX_SL_ATR_BTC_M15", "1.15", 0.4, 5.0)
MAX_SL_POINTS_BTC_M5 = env_float("MAX_SL_POINTS_BTC_M5", "800.0", 1.0, 50000.0)
MAX_SL_POINTS_BTC_M15 = env_float("MAX_SL_POINTS_BTC_M15", "1500.0", 1.0, 100000.0)

POLL = env_int("POLL_SECONDS", 15, 5, 3600)
TIMEOUT = env_int("REQUEST_TIMEOUT", 8, 2, 60)
MAX_AGE = env_int("MAX_SIGNAL_AGE_MINUTES", 10, 1, 120)
SUMMARY_HOUR = env_int("DAILY_SUMMARY_HOUR", 21, 0, 23)
SUMMARY_MIN = env_int("DAILY_SUMMARY_MINUTE", 0, 0, 59)

if not GOLD_SYMBOL:
    raise ValueError("GOLD_SYMBOL không hợp lệ.")

UTC = timezone.utc
VN = timezone(timedelta(hours=7))
M5 = pd.Timedelta(minutes=5)
M15 = pd.Timedelta(minutes=15)
GRACE = pd.Timedelta(seconds=1)
FIELDS = ("Open", "High", "Low", "Close")

REVISION = (
    os.getenv("RENDER_GIT_COMMIT", "").strip()
    or os.getenv("BOT_CODE_VERSION", "").strip()
    or (hashlib.sha256(Path(__file__).read_bytes()).hexdigest() if "__file__" in globals() else "manual-paste")
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("cauturong_bot")
app = Flask(__name__)


def now_vn():
    return datetime.now(VN)


def telegram_ready():
    return bool(TOKEN and CHAT_ID)


def vn_side(side):
    return "MUA" if side == "BUY" else "BÁN"


def tf_tag(tf):
    return tf.lower()


def fmt_price(val, asset_key):
    if asset_key == "BTC":
        return f"{val:.2f}" if abs(val) < 100 else f"{val:.1f}"
    return f"{val:.2f}"


def fmt_pips(delta, pip_size):
    val = delta / pip_size
    if abs(val) < 0.05:
        return "+0.0"
    if abs(val) >= 1000:
        return f"{val:+.0f}"
    return f"{val:+.1f}"


def asset_configs():
    items = [{
        "key": "GOLD",
        "symbol": GOLD_SYMBOL,
        "display": GOLD_DISPLAY,
        "offset": GOLD_OFFSET,
        "pip_size": GOLD_PIP_SIZE,
        "max_sl_atr_m5": MAX_SL_ATR_M5,
        "max_sl_atr_m15": MAX_SL_ATR_M15,
        "max_sl_pts_m5": MAX_SL_POINTS_M5,
        "max_sl_pts_m15": MAX_SL_POINTS_M15,
    }]
    if ENABLE_BTC and BTC_SYMBOL:
        items.append({
            "key": "BTC",
            "symbol": BTC_SYMBOL,
            "display": BTC_DISPLAY,
            "offset": BTC_OFFSET,
            "pip_size": BTC_PIP_SIZE,
            "max_sl_atr_m5": MAX_SL_ATR_BTC_M5,
            "max_sl_atr_m15": MAX_SL_ATR_BTC_M15,
            "max_sl_pts_m5": MAX_SL_POINTS_BTC_M5,
            "max_sl_pts_m15": MAX_SL_POINTS_BTC_M15,
        })
    return items


# ==================== SQLITE ====================

_init_db_lock = threading.Lock()
_db_initialized = False


@contextmanager
def db(write=False):
    with closing(sqlite3.connect(DB_PATH, timeout=30)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA locking_mode=NORMAL")
        with conn:
            if write:
                for attempt in range(3):
                    try:
                        conn.execute("BEGIN IMMEDIATE")
                        break
                    except sqlite3.OperationalError as exc:
                        if "locked" not in str(exc).lower() or attempt == 2:
                            raise
                        time.sleep(0.2 * (attempt + 1))
            yield conn


def init_db():
    with db(write=False) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
    with db(write=True) as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY,
            trade_date TEXT NOT NULL,
            order_no INTEGER NOT NULL,
            tf_order_no INTEGER NOT NULL DEFAULT 1,
            asset_key TEXT NOT NULL DEFAULT 'GOLD',
            display_symbol TEXT NOT NULL DEFAULT 'XAUUSD',
            pip_size REAL NOT NULL DEFAULT 0.01,
            timeframe TEXT NOT NULL DEFAULT 'M5'
                CHECK(timeframe IN ('M5','M15')),
            symbol TEXT NOT NULL,
            price_offset REAL NOT NULL,
            side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
            status TEXT NOT NULL DEFAULT 'OPEN'
                CHECK(status IN ('OPEN','CLOSED')),
            entry REAL NOT NULL,
            initial_sl REAL NOT NULL,
            sl REAL NOT NULL,
            tp1 REAL NOT NULL,
            tp2 REAL NOT NULL,
            tp1_hit INTEGER NOT NULL DEFAULT 0,
            tp2_hit INTEGER NOT NULL DEFAULT 0,
            be_moved INTEGER NOT NULL DEFAULT 0,
            bar_time TEXT NOT NULL,
            last_checked_bar TEXT NOT NULL,
            opened_at TEXT NOT NULL,
            closed_at TEXT,
            exit_price REAL,
            outcome TEXT,
            points REAL,
            UNIQUE(trade_date, order_no)
        );
        CREATE TABLE IF NOT EXISTS meta_state (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS telegram_outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            dedup_key TEXT,
            message TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at INTEGER NOT NULL DEFAULT 0
        );
        """)

        outbox_cols = {row["name"] for row in conn.execute("PRAGMA table_info(telegram_outbox)").fetchall()}
        if "dedup_key" not in outbox_cols:
            conn.execute("ALTER TABLE telegram_outbox ADD COLUMN dedup_key TEXT")
        conn.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS telegram_outbox_dedup_uq
            ON telegram_outbox(dedup_key) WHERE dedup_key IS NOT NULL
        """)

        cols = {row["name"] for row in conn.execute("PRAGMA table_info(trades)").fetchall()}
        if "timeframe" not in cols:
            conn.execute("ALTER TABLE trades ADD COLUMN timeframe TEXT NOT NULL DEFAULT 'M5'")
        if "asset_key" not in cols:
            conn.execute("ALTER TABLE trades ADD COLUMN asset_key TEXT NOT NULL DEFAULT 'GOLD'")
        if "display_symbol" not in cols:
            conn.execute("ALTER TABLE trades ADD COLUMN display_symbol TEXT NOT NULL DEFAULT 'XAUUSD'")
        if "pip_size" not in cols:
            conn.execute("ALTER TABLE trades ADD COLUMN pip_size REAL NOT NULL DEFAULT 0.01")
        if "tf_order_no" not in cols:
            conn.execute("ALTER TABLE trades ADD COLUMN tf_order_no INTEGER NOT NULL DEFAULT 1")
            for a_key in ("GOLD", "BTC"):
                for tf in ("M5", "M15"):
                    rows = conn.execute(
                        "SELECT id FROM trades WHERE asset_key=? AND timeframe=? ORDER BY id ASC",
                        (a_key, tf),
                    ).fetchall()
                    for idx, r in enumerate(rows, start=1):
                        conn.execute("UPDATE trades SET tf_order_no=? WHERE id=?", (idx, r["id"]))

        conn.execute("DROP INDEX IF EXISTS one_open_trade")
        conn.execute("DROP INDEX IF EXISTS one_open_trade_per_tf")
        conn.execute("CREATE INDEX IF NOT EXISTS trades_closed_at ON trades(closed_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS trades_asset_tf_no ON trades(asset_key, timeframe, tf_order_no)")
        conn.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS one_open_trade_per_asset_tf
            ON trades(asset_key, timeframe) WHERE status='OPEN'
        """)

        if meta(conn, "notify_M5") == "":
            save_meta(conn, "notify_M5", "1" if DEFAULT_NOTIFY_M5 else "0")
        if meta(conn, "notify_M15") == "":
            save_meta(conn, "notify_M15", "1" if DEFAULT_NOTIFY_M15 else "0")
        if meta(conn, "notify_BTC") == "":
            save_meta(conn, "notify_BTC", "1" if DEFAULT_NOTIFY_BTC else "0")


def ensure_db_ready():
    global _db_initialized
    if _db_initialized:
        return
    with _init_db_lock:
        if _db_initialized:
            return
        init_db()
        _db_initialized = True


def meta(conn, key, default=""):
    row = conn.execute("SELECT value FROM meta_state WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def save_meta(conn, key, value):
    conn.execute("""
        INSERT INTO meta_state(key,value) VALUES (?,?)
        ON CONFLICT(key) DO UPDATE SET value=excluded.value
    """, (key, str(value)))


def notify_tf_enabled(conn, tf):
    default = "1" if (tf == "M5" and DEFAULT_NOTIFY_M5) or (tf == "M15" and DEFAULT_NOTIFY_M15) else "0"
    return meta(conn, f"notify_{tf}", default) == "1"


def notify_asset_enabled(conn, asset_key):
    if asset_key == "BTC":
        return meta(conn, "notify_BTC", "1" if DEFAULT_NOTIFY_BTC else "0") == "1"
    return True


def set_notify(conn, key_name, enabled):
    save_meta(conn, f"notify_{key_name}", "1" if enabled else "0")


def enqueue_outbox(conn, text, dedup_key=None):
    if dedup_key:
        conn.execute(
            "INSERT OR IGNORE INTO telegram_outbox(dedup_key, message) VALUES (?, ?)",
            (dedup_key, text),
        )
    else:
        conn.execute(
            "INSERT INTO telegram_outbox(message) VALUES (?)",
            (text,),
        )


def enqueue_trade_msg(conn, asset_key, tf, text, dedup_key=None):
    if notify_asset_enabled(conn, asset_key) and notify_tf_enabled(conn, tf):
        enqueue_outbox(conn, text, dedup_key=dedup_key)


def enqueue_sys(conn, text, dedup_key=None):
    enqueue_outbox(conn, text, dedup_key=dedup_key)


def active_trade(conn, asset_key, tf):
    row = conn.execute(
        "SELECT * FROM trades WHERE status='OPEN' AND asset_key=? AND timeframe=? ORDER BY id DESC LIMIT 1",
        (asset_key, tf),
    ).fetchone()
    return dict(row) if row else None


def all_open_trades(conn):
    rows = conn.execute("SELECT * FROM trades WHERE status='OPEN' ORDER BY id ASC").fetchall()
    return [dict(r) for r in rows]


def format_tf_id(trade):
    no = int(trade.get("tf_order_no") or trade.get("id") or 1)
    return f"{no:03d}"


# ==================== THỐNG KÊ NHANH ====================

def build_quick_stats(conn):
    today_str = now_vn().date().isoformat()
    today_rows = conn.execute(
        "SELECT * FROM trades WHERE trade_date=? ORDER BY id ASC",
        (today_str,),
    ).fetchall()

    def tf_summary(asset_key, tf):
        sub = [r for r in today_rows if r["asset_key"] == asset_key and r["timeframe"] == tf]
        closed = [r for r in sub if r["status"] == "CLOSED"]
        wins = sum(1 for r in closed if (r["points"] or 0.0) > 1e-9)
        losses = sum(1 for r in closed if (r["points"] or 0.0) < -1e-9)
        pts = sum(float(r["points"] or 0.0) for r in closed)
        return len(sub), wins, losses, pts

    lines = [
        f"© {BOT_LABEL} BOT",
        "📊 TỔNG KẾT NHANH",
        f"{now_vn():%d/%m/%Y}",
    ]

    for cfg in asset_configs():
        ak = cfg["key"]
        disp = cfg["display"]
        ps = cfg["pip_size"]

        c5, w5, l5, p5 = tf_summary(ak, "M5")
        c15, w15, l15, p15 = tf_summary(ak, "M15")
        tot_pts = p5 + p15

        lines.append("")
        lines.append(f"Lệnh:{disp} | m5 {c5} (Win: {w5} | Loss: {l5})")
        lines.append(f"Pips: {fmt_pips(p5, ps)}")
        lines.append("")
        lines.append(f"Lệnh:{disp} | m15 {c15} (Win: {w15} | Loss: {l15})")
        lines.append(f"Pips: {fmt_pips(p15, ps)}")
        lines.append(f"Tổng {disp}: {fmt_pips(tot_pts, ps)} Pips")

    return "\n".join(lines).strip()


# ==================== TELEGRAM ====================

_outbox_lock = threading.Lock()


def telegram(method, payload):
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{TOKEN}/{method}",
            json=payload,
            timeout=(4, TIMEOUT),
            allow_redirects=False,
        )
        code = response.status_code
        if code == 200:
            data = response.json()
            if isinstance(data, dict) and data.get("ok") is True:
                return data, 0, ""

        if code == 429:
            try:
                delay = max(1, int(response.json()["parameters"]["retry_after"]))
            except (ValueError, TypeError, KeyError, OverflowError):
                delay = 30
            return None, delay, "HTTP 429"

        delay = 60 if code == 409 else 300 if 400 <= code < 500 else 0
        return None, delay, f"HTTP {code}"
    except (requests.RequestException, ValueError) as exc:
        return None, 0, type(exc).__name__


def send_direct_message(text):
    if not telegram_ready():
        return False
    data, _, _ = telegram("sendMessage", {"chat_id": CHAT_ID, "text": text})
    return data is not None


def flush_outbox(limit=20):
    if not telegram_ready():
        return

    with _outbox_lock:
        for _ in range(limit):
            now_ts = int(time.time())
            with db(write=True) as conn:
                row = conn.execute(
                    "SELECT * FROM telegram_outbox WHERE next_attempt_at <= ? ORDER BY id LIMIT 1",
                    (now_ts,),
                ).fetchone()
                if row is None:
                    return
                conn.execute(
                    "UPDATE telegram_outbox SET next_attempt_at=? WHERE id=?",
                    (now_ts + 20, row["id"]),
                )

            data, delay, error = telegram(
                "sendMessage", {"chat_id": CHAT_ID, "text": row["message"]}
            )
            with db(write=True) as conn:
                if data is not None:
                    conn.execute("DELETE FROM telegram_outbox WHERE id=?", (row["id"],))
                else:
                    attempts = row["attempts"] + 1
                    backoff = min(900, 10 * 2 ** min(attempts - 1, 6))
                    conn.execute("""
                        UPDATE telegram_outbox SET attempts=?,next_attempt_at=? WHERE id=?
                    """, (attempts, int(time.time()) + max(delay, backoff), row["id"]))
                    log.warning("Tin Telegram #%s chưa gửi được: %s", row["id"], error)
                    return


def queue_deploy_notice():
    if not telegram_ready() or not flag("SEND_DEPLOY_NOTICE", "0"):
        return

    key = f"telegram_deploy_notice:{REVISION}"
    with db(write=True) as conn:
        if meta(conn, key):
            return
        n_m5 = "BẬT" if notify_tf_enabled(conn, "M5") else "TẮT"
        n_m15 = "BẬT" if notify_tf_enabled(conn, "M15") else "TẮT"
        n_btc = "BẬT" if notify_asset_enabled(conn, "BTC") else "TẮT"
        pairs = f"{GOLD_DISPLAY} ({GOLD_SYMBOL})" + (f" + {BTC_DISPLAY} ({BTC_SYMBOL})" if ENABLE_BTC else "")
        text = (
            f"© {BOT_LABEL} BOT\n"
            "✅ ĐÃ CẬP NHẬT LỌC EMA19/EMA59 & CHỐT TỚI TP2\n"
            f"Cặp: {pairs}\n"
            f"Tin: M5[{n_m5}] M15[{n_m15}] BTC[{n_btc}] | Nhịp: {POLL}s\n"
            f"Phiên bản: {REVISION[:12]} | Giờ VN: {now_vn():%H:%M:%S %d/%m/%Y}"
        )
        if COMMANDS and CHAT_ID.lstrip("-").isdigit():
            text += "\nLệnh: /check, /thongke, /m5 on|off, /m15 on|off, /btc on|off"
        enqueue_sys(conn, text, dedup_key=key)
        save_meta(conn, key, "queued")


def poll_commands():
    bot_prefix = TOKEN.split(":", 1)[0] if ":" in TOKEN else TOKEN
    key = f"telegram_update_offset:{bot_prefix}"
    with db() as conn:
        cursor = int(meta(conn, key, "0"))

    data, delay, error = telegram("getUpdates", {
        "offset": cursor,
        "limit": 30,
        "timeout": 0,
        "allowed_updates": ["message"],
    })

    if data is None:
        log.warning("Chưa đọc được lệnh Telegram: %s.", error)
        clear_webhook = os.getenv("CLEAR_OLD_TELEGRAM_WEBHOOK", "0").strip() == "1"
        if error == "HTTP 409" and clear_webhook:
            info, _, check_error = telegram("getWebhookInfo", {})
            if info is None:
                log.warning("Không kiểm tra được webhook: %s", check_error)
            elif (info.get("result") or {}).get("url"):
                result, _, delete_error = telegram(
                    "deleteWebhook", {"drop_pending_updates": False}
                )
                if result is not None and result.get("result") is True:
                    log.info("Đã gỡ webhook Telegram cũ.")
                    return 3
                log.warning("Không gỡ được webhook: %s", delete_error)
            else:
                log.warning("Không có webhook. Kiểm tra bot khác đang đọc lệnh Telegram.")
        return max(10, delay)

    updates = data.get("result") or []
    if not updates:
        return 3

    max_update_id = None
    replied = False
    direct_replies = []
    queued_replies = []

    with db(write=True) as conn:
        for update in updates:
            try:
                upd_id = int(update.get("update_id"))
                max_update_id = upd_id if max_update_id is None else max(max_update_id, upd_id)
            except (TypeError, ValueError):
                pass

            message = update.get("message") or {}
            msg_chat_id = str((message.get("chat") or {}).get("id"))
            if msg_chat_id != CHAT_ID:
                log.debug("Bỏ qua lệnh từ chat_id khác: %s", msg_chat_id)
                continue
            msg_age = int(time.time()) - int(message.get("date") or 0)
            if msg_age > CMD_MAX_AGE_SECONDS:
                log.info("Bỏ qua lệnh cũ (%ss > %ss).", msg_age, CMD_MAX_AGE_SECONDS)
                continue

            msg_id = message.get("message_id")
            words = (message.get("text") or "").strip().lower().split()
            command = words[0].split("@", 1)[0] if words else ""
            arg = words[1] if len(words) > 1 else ""

            if command in {"/check", "/status"}:
                text = meta(conn, "latest_scan_text", "📡 Chưa có kết quả quét.")
                stamp = int(meta(conn, "latest_scan_at", "0"))
                open_list = all_open_trades(conn)
                if open_list:
                    open_summary = ", ".join(
                        f"{t['display_symbol']} {t['timeframe']} {vn_side(t['side'])} #{format_tf_id(t)}"
                        for t in open_list
                    )
                    text += f"\n📌 Lệnh đang mở: {open_summary}"
                pending = conn.execute("SELECT COUNT(*) AS c FROM telegram_outbox").fetchone()["c"]
                if pending:
                    text += f"\n⏳ Hàng chờ gửi: {int(pending)}"
                if stamp and time.time() - stamp > max(90, 2 * POLL):
                    text += "\n⚠️ Đây là kết quả cũ; bot chưa hoàn tất lần quét mới."
                direct_replies.append((text, f"cmd:{msg_id}"))
                replied = True
            elif command in {"/thongke", "/stats", "/stat"}:
                queued_replies.append((build_quick_stats(conn), f"cmd:{msg_id}"))
                replied = True
            elif command == "/m5":
                if arg in {"on", "1", "bat", "bật", "open"}:
                    set_notify(conn, "M5", True)
                    queued_replies.append((f"✅ Đã BẬT thông báo khung M5 ({BOT_LABEL}).", f"cmd:{msg_id}"))
                elif arg in {"off", "0", "tat", "tắt", "close"}:
                    set_notify(conn, "M5", False)
                    queued_replies.append((f"🔕 Đã TẮT thông báo khung M5 ({BOT_LABEL}).", f"cmd:{msg_id}"))
                else:
                    cur = "BẬT" if notify_tf_enabled(conn, "M5") else "TẮT"
                    queued_replies.append((f"Thông báo M5 đang [{cur}]. Dùng: /m5 on hoặc /m5 off", f"cmd:{msg_id}"))
                replied = True
            elif command == "/m15":
                if arg in {"on", "1", "bat", "bật", "open"}:
                    set_notify(conn, "M15", True)
                    queued_replies.append((f"✅ Đã BẬT thông báo khung M15 ({BOT_LABEL}).", f"cmd:{msg_id}"))
                elif arg in {"off", "0", "tat", "tắt", "close"}:
                    set_notify(conn, "M15", False)
                    queued_replies.append((f"🔕 Đã TẮT thông báo khung M15 ({BOT_LABEL}).", f"cmd:{msg_id}"))
                else:
                    cur = "BẬT" if notify_tf_enabled(conn, "M15") else "TẮT"
                    queued_replies.append((f"Thông báo M15 đang [{cur}]. Dùng: /m15 on hoặc /m15 off", f"cmd:{msg_id}"))
                replied = True
            elif command == "/btc":
                if arg in {"on", "1", "bat", "bật", "open"}:
                    set_notify(conn, "BTC", True)
                    queued_replies.append((f"✅ Đã BẬT thông báo {BTC_DISPLAY} ({BOT_LABEL}).", f"cmd:{msg_id}"))
                elif arg in {"off", "0", "tat", "tắt", "close"}:
                    set_notify(conn, "BTC", False)
                    queued_replies.append((f"🔕 Đã TẮT thông báo {BTC_DISPLAY} ({BOT_LABEL}).", f"cmd:{msg_id}"))
                else:
                    cur = "BẬT" if notify_asset_enabled(conn, "BTC") else "TẮT"
                    queued_replies.append((f"Thông báo {BTC_DISPLAY} đang [{cur}]. Dùng: /btc on hoặc /btc off", f"cmd:{msg_id}"))
                replied = True
            elif command in {"/help", "/start"}:
                queued_replies.append((
                    f"© {BOT_LABEL} BOT\n"
                    "Lệnh hỗ trợ:\n"
                    "/check - Trạng thái quét & lệnh mở\n"
                    "/thongke - Thống kê Win/Loss & Pips\n"
                    "/m5 on|off - Bật/tắt khung M5\n"
                    "/m15 on|off - Bật/tắt khung M15\n"
                    f"/btc on|off - Bật/tắt {BTC_DISPLAY}",
                    f"cmd:{msg_id}",
                ))
                replied = True

        if max_update_id is not None:
            save_meta(conn, key, str(max_update_id + 1))

    # Gửi trực tiếp ngoài DB lock để tránh giữ khóa khi mạng chậm
    failed_direct = []
    for msg, dkey in direct_replies:
        if not send_direct_message(msg):
            failed_direct.append((msg, dkey))

    if failed_direct or queued_replies:
        with db(write=True) as conn:
            for msg, dkey in failed_direct + queued_replies:
                enqueue_sys(conn, msg, dedup_key=dkey)

    return 1 if replied else 3


# ==================== DỮ LIỆU NẾN & CHỈ BÁO ====================

def fetch_candles(symbol, interval, range_str, offset):
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(symbol)}"
    params = {"interval": interval, "range": range_str, "includePrePost": "false"}
    headers = {"User-Agent": "Mozilla/5.0"}
    resp = requests.get(url, params=params, headers=headers, timeout=(4, TIMEOUT))
    resp.raise_for_status()
    payload = resp.json()

    chart = (payload.get("chart") or {})
    if chart.get("error"):
        raise RuntimeError(f"Yahoo chart error: {chart['error']}")

    results = chart.get("result") or []
    if not results:
        raise RuntimeError("Không có dữ liệu chart trả về.")

    res = results[0]
    timestamps = res.get("timestamp") or []
    quote_list = ((res.get("indicators") or {}).get("quote") or [])
    if not timestamps or not quote_list:
        raise RuntimeError("Thiếu timestamps hoặc quote.")

    q = quote_list[0]
    df = pd.DataFrame({
        "Open": q.get("open"),
        "High": q.get("high"),
        "Low": q.get("low"),
        "Close": q.get("close"),
    }, index=pd.to_datetime(timestamps, unit="s", utc=True))

    for col in FIELDS:
        df[col] = pd.to_numeric(df[col], errors="coerce") + float(offset)

    df = df.dropna(subset=list(FIELDS)).sort_index()
    df = df[~df.index.duplicated(keep="last")]
    return df


def closed_bars(df, tf_delta):
    if df is None or df.empty:
        return pd.DataFrame(columns=list(FIELDS))
    now_utc = datetime.now(UTC)
    cutoff = pd.Timestamp(now_utc) - tf_delta - GRACE
    return df[df.index <= cutoff]


def attach_indicators(df):
    out = df.copy()
    out["ema19"] = out["Close"].ewm(span=19, adjust=False).mean()
    out["ema59"] = out["Close"].ewm(span=59, adjust=False).mean()

    prev_close = out["Close"].shift(1)
    tr = pd.concat([
        out["High"] - out["Low"],
        (out["High"] - prev_close).abs(),
        (out["Low"] - prev_close).abs(),
    ], axis=1).max(axis=1)
    out["atr14"] = tr.ewm(span=14, adjust=False).mean()
    out["ema19_slope_atr"] = (out["ema19"] - out["ema19"].shift(1)).abs() / out["atr14"].replace(0, float("nan"))
    return out


# ==================== TÍN HIỆU & QUẢN LÝ LỆNH ====================

def evaluate_signal(df_ind, tf, cfg):
    disp = cfg["display"]
    if len(df_ind) < 62:
        return None, f"[{tf}] Chưa đủ dữ liệu nến."

    last = df_ind.iloc[-1]
    prev = df_ind.iloc[-2]
    prev2 = df_ind.iloc[-3]

    close_val = float(last["Close"])
    ema19 = float(last["ema19"])
    ema59 = float(last["ema59"])
    atr = float(last["atr14"])
    slope_atr = float(last["ema19_slope_atr"]) if pd.notna(last["ema19_slope_atr"]) else 0.0

    if not (math.isfinite(close_val) and math.isfinite(ema19) and math.isfinite(ema59) and math.isfinite(atr) and atr > 0):
        return None, f"[{tf}] Chỉ báo chưa hợp lệ."

    max_sl_atr = cfg["max_sl_atr_m5"] if tf == "M5" else cfg["max_sl_atr_m15"]
    max_sl_pts = cfg["max_sl_pts_m5"] if tf == "M5" else cfg["max_sl_pts_m15"]

    uptrend = ema19 > ema59 and slope_atr >= MIN_EMA_SLOPE_ATR
    downtrend = ema19 < ema59 and slope_atr >= MIN_EMA_SLOPE_ATR

    if not uptrend and not downtrend:
        return None, f"[{tf}] Chưa đồng thuận cấu trúc giá và EMA19/EMA59."

    if uptrend:
        pullback_touch = float(prev["Low"]) <= float(prev["ema19"]) * 1.0005 or float(last["Low"]) <= ema19 * 1.0005
        rebound_close = close_val > ema19 and close_val > float(last["Open"])
        breakout_ok = BREAKOUT and close_val > float(prev["High"]) and close_val > ema19

        if not (rebound_close and (pullback_touch or breakout_ok)):
            if not pullback_touch:
                return None, f"[{tf}] Xu hướng TĂNG đạt, chờ hồi EMA19 xác nhận bật hoặc phá vùng."
            return None, f"[{tf}] Nến đóng chưa xác nhận hướng TĂNG."

        swing_low = min(float(prev["Low"]), float(last["Low"]), float(prev2["Low"]))
        sl_dist = max(close_val - swing_low, atr * 0.5)
        if sl_dist > atr * max_sl_atr or sl_dist > max_sl_pts:
            return None, f"[{tf}] Bỏ qua tín hiệu MUA do SL vượt giới hạn."

        entry = close_val
        sl = entry - sl_dist
        tp1 = entry + sl_dist * 1.0
        tp2 = entry + sl_dist * 2.0
        return {
            "side": "BUY",
            "entry": entry,
            "sl": sl,
            "tp1": tp1,
            "tp2": tp2,
            "bar_time": str(df_ind.index[-1]),
        }, f"[{tf}] Tín hiệu MUA {disp} ({fmt_price(entry, cfg['key'])})"

    pullback_touch = float(prev["High"]) >= float(prev["ema19"]) * 0.9995 or float(last["High"]) >= ema19 * 0.9995
    rebound_close = close_val < ema19 and close_val < float(last["Open"])
    breakout_ok = BREAKOUT and close_val < float(prev["Low"]) and close_val < ema19

    if not (rebound_close and (pullback_touch or breakout_ok)):
        if not pullback_touch:
            return None, f"[{tf}] Xu hướng GIẢM đạt, chờ hồi EMA19 xác nhận giảm hoặc phá vùng."
        return None, f"[{tf}] Nến đóng chưa xác nhận hướng GIẢM."

    swing_high = max(float(prev["High"]), float(last["High"]), float(prev2["High"]))
    sl_dist = max(swing_high - close_val, atr * 0.5)
    if sl_dist > atr * max_sl_atr or sl_dist > max_sl_pts:
        return None, f"[{tf}] Bỏ qua tín hiệu BÁN do SL vượt giới hạn."

    entry = close_val
    sl = entry + sl_dist
    tp1 = entry - sl_dist * 1.0
    tp2 = entry - sl_dist * 2.0
    return {
        "side": "SELL",
        "entry": entry,
        "sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "bar_time": str(df_ind.index[-1]),
    }, f"[{tf}] Tín hiệu BÁN {disp} ({fmt_price(entry, cfg['key'])})"


def open_new_trade(conn, cfg, tf, sig):
    today_str = now_vn().date().isoformat()
    row_no = conn.execute(
        "SELECT COALESCE(MAX(order_no), 0) + 1 AS n FROM trades WHERE trade_date=?",
        (today_str,),
    ).fetchone()
    order_no = int(row_no["n"])

    row_tf = conn.execute(
        "SELECT COALESCE(MAX(tf_order_no), 0) + 1 AS n FROM trades WHERE asset_key=? AND timeframe=?",
        (cfg["key"], tf),
    ).fetchone()
    tf_order_no = int(row_tf["n"])

    opened_str = now_vn().strftime("%H:%M:%S %d/%m/%Y")
    conn.execute("""
        INSERT INTO trades (
            trade_date, order_no, tf_order_no, asset_key, display_symbol, pip_size,
            timeframe, symbol, price_offset, side, status,
            entry, initial_sl, sl, tp1, tp2,
            bar_time, last_checked_bar, opened_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,'OPEN',?,?,?,?,?,?,?,?)
    """, (
        today_str, order_no, tf_order_no, cfg["key"], cfg["display"], cfg["pip_size"],
        tf, cfg["symbol"], cfg["offset"], sig["side"],
        sig["entry"], sig["sl"], sig["sl"], sig["tp1"], sig["tp2"],
        sig["bar_time"], sig["bar_time"], opened_str,
    ))

    trade_id_str = f"{tf_order_no:03d}"
    ak = cfg["key"]
    msg = (
        f"© {BOT_LABEL} BOT\n"
        f"🚀 MỞ LỆNH {vn_side(sig['side'])} [{tf}]\n"
        f"Cặp: {cfg['display']} | {tf_tag(tf)} ID: {trade_id_str}\n"
        f"Entry: {fmt_price(sig['entry'], ak)}\n"
        f"SL: {fmt_price(sig['sl'], ak)}\n"
        f"TP1: {fmt_price(sig['tp1'], ak)} | TP2: {fmt_price(sig['tp2'], ak)}\n"
        f"Giờ VN: {opened_str}"
    )
    enqueue_trade_msg(conn, ak, tf, msg, dedup_key=f"open:{ak}:{tf}:{sig['bar_time']}")


def manage_open_trade(conn, trade, df_done):
    if df_done is None or df_done.empty:
        return

    latest_bar = str(df_done.index[-1])
    if latest_bar == trade["last_checked_bar"]:
        return

    bar = df_done.iloc[-1]
    high = float(bar["High"])
    low = float(bar["Low"])

    ak = trade["asset_key"]
    tf = trade["timeframe"]
    ps = float(trade["pip_size"] or 0.01)
    entry = float(trade["entry"])
    sl = float(trade["sl"])
    tp1 = float(trade["tp1"])
    tp2 = float(trade["tp2"])
    tp1_hit = int(trade["tp1_hit"] or 0)
    tp2_hit = int(trade["tp2_hit"] or 0)
    be_moved = int(trade["be_moved"] or 0)
    side = trade["side"]
    tid_str = format_tf_id(trade)
    disp = trade["display_symbol"]
    closed_at_str = now_vn().strftime("%H:%M:%S %d/%m/%Y")

    def close_trade(exit_px, reason, pts):
        conn.execute("""
            UPDATE trades
            SET status='CLOSED', closed_at=?, exit_price=?, outcome=?, points=?, last_checked_bar=?
            WHERE id=?
        """, (closed_at_str, exit_px, reason, pts, latest_bar, trade["id"]))

        msg = (
            f"© {BOT_LABEL} BOT\n"
            f"🔒 ĐÓNG HOÀN TOÀN LỆNH {vn_side(side)} [{tf}]\n"
            f"Cặp: {disp} | {tf_tag(tf)} ID: {tid_str}\n"
            f"Lý do: {reason}\n"
            f"Giá đóng: {fmt_price(exit_px, ak)}\n"
            f"TỔNG LÃI/LỖ ID {tid_str}: {fmt_pips(pts, ps)} Pips"
        )
        enqueue_trade_msg(conn, ak, tf, msg, dedup_key=f"close:{trade['id']}:{latest_bar}")

    if side == "BUY":
        if tp1_hit == 0 and high >= tp1:
            tp1_hit = 1
            tp1_pts = (tp1 - entry) * 0.5
            conn.execute("UPDATE trades SET tp1_hit=1 WHERE id=?", (trade["id"],))
            enqueue_trade_msg(
                conn, ak, tf,
                f"🎯 CHỐT LÃI TP1 [{tf}]\n"
                f"Lệnh: {vn_side(side)} {disp} | {tf_tag(tf)} ID: {tid_str}\n"
                f"Giá TP1: {fmt_price(tp1, ak)}\n"
                f"Chốt 50%: {fmt_pips(tp1 - entry, ps)} Pips\n"
                f"Lãi đã ghi nhận (quy đổi toàn lệnh): {fmt_pips(tp1_pts, ps)} Pips\n"
                f"Phần còn lại 50% tiếp tục theo SL/TP2.",
                dedup_key=f"tp1:{trade['id']}:{latest_bar}",
            )
            if be_moved == 0:
                sl = entry
                be_moved = 1
                conn.execute("UPDATE trades SET sl=?, be_moved=1 WHERE id=?", (sl, trade["id"]))
                enqueue_trade_msg(
                    conn, ak, tf,
                    f"🛡️ DỜI SL HÒA VỐN [{tf}]\n"
                    f"Lệnh: {vn_side(side)} {disp} | {tf_tag(tf)} ID: {tid_str}\n"
                    f"SL mới: {fmt_price(sl, ak)}",
                    dedup_key=f"be:{trade['id']}:{latest_bar}",
                )

        if tp1_hit == 1 and tp2_hit == 0 and high >= tp2:
            rem_pts = (tp2 - entry) * 0.5
            prior_pts = (tp1 - entry) * 0.5
            close_trade(tp2, "Đạt mục tiêu TP2", prior_pts + rem_pts)
            return

        if low <= sl:
            if tp1_hit == 1:
                prior_pts = (tp1 - entry) * 0.5
                rem_pts = (sl - entry) * 0.5
                close_trade(sl, "Chạm SL sau TP1", prior_pts + rem_pts)
            else:
                close_trade(sl, "Chạm SL", sl - entry)
            return
    else:
        if tp1_hit == 0 and low <= tp1:
            tp1_hit = 1
            tp1_pts = (entry - tp1) * 0.5
            conn.execute("UPDATE trades SET tp1_hit=1 WHERE id=?", (trade["id"],))
            enqueue_trade_msg(
                conn, ak, tf,
                f"🎯 CHỐT LÃI TP1 [{tf}]\n"
                f"Lệnh: {vn_side(side)} {disp} | {tf_tag(tf)} ID: {tid_str}\n"
                f"Giá TP1: {fmt_price(tp1, ak)}\n"
                f"Chốt 50%: {fmt_pips(entry - tp1, ps)} Pips\n"
                f"Lãi đã ghi nhận (quy đổi toàn lệnh): {fmt_pips(tp1_pts, ps)} Pips\n"
                f"Phần còn lại 50% tiếp tục theo SL/TP2.",
                dedup_key=f"tp1:{trade['id']}:{latest_bar}",
            )
            if be_moved == 0:
                sl = entry
                be_moved = 1
                conn.execute("UPDATE trades SET sl=?, be_moved=1 WHERE id=?", (sl, trade["id"]))
                enqueue_trade_msg(
                    conn, ak, tf,
                    f"🛡️ DỜI SL HÒA VỐN [{tf}]\n"
                    f"Lệnh: {vn_side(side)} {disp} | {tf_tag(tf)} ID: {tid_str}\n"
                    f"SL mới: {fmt_price(sl, ak)}",
                    dedup_key=f"be:{trade['id']}:{latest_bar}",
                )

        if tp1_hit == 1 and tp2_hit == 0 and low <= tp2:
            rem_pts = (entry - tp2) * 0.5
            prior_pts = (entry - tp1) * 0.5
            close_trade(tp2, "Đạt mục tiêu TP2", prior_pts + rem_pts)
            return

        if high >= sl:
            if tp1_hit == 1:
                prior_pts = (entry - tp1) * 0.5
                rem_pts = (entry - sl) * 0.5
                close_trade(sl, "Chạm SL sau TP1", prior_pts + rem_pts)
            else:
                close_trade(sl, "Chạm SL", entry - sl)
            return

    conn.execute("UPDATE trades SET last_checked_bar=? WHERE id=?", (latest_bar, trade["id"]))


def maybe_send_daily_summary(conn):
    vn_dt = now_vn()
    if (vn_dt.hour, vn_dt.minute) < (SUMMARY_HOUR, SUMMARY_MIN):
        return
    key = f"daily_summary_sent:{vn_dt.date().isoformat()}"
    if meta(conn, key):
        return
    enqueue_sys(conn, build_quick_stats(conn), dedup_key=key)
    save_meta(conn, key, "1")


def run_cycle():
    ensure_db_ready()
    queue_deploy_notice()

    scan_parts = []
    for cfg in asset_configs():
        ak = cfg["key"]
        disp = cfg["display"]
        sym = cfg["symbol"]
        off = cfg["offset"]

        asset_lines = []
        last_px_str = ""

        for tf, interval, range_str, tf_delta in (
            ("M5", "5m", "5d", M5),
            ("M15", "15m", "10d", M15),
        ):
            try:
                raw_df = fetch_candles(sym, interval, range_str, off)
                done_df = closed_bars(raw_df, tf_delta)
                ind_df = attach_indicators(done_df)
                if not ind_df.empty:
                    last_px_str = fmt_price(float(ind_df.iloc[-1]["Close"]), ak)
            except Exception as exc:
                log.warning("Lỗi tải dữ liệu %s [%s]: %s", disp, tf, exc)
                asset_lines.append(f"[{tf}] Lỗi tải dữ liệu ({type(exc).__name__}).")
                continue

            with db(write=True) as conn:
                open_tr = active_trade(conn, ak, tf)
                if open_tr is not None:
                    manage_open_trade(conn, open_tr, ind_df)
                    open_tr = active_trade(conn, ak, tf)

                if open_tr is not None:
                    asset_lines.append(
                        f"[{tf}] Đang mở {vn_side(open_tr['side'])} ID {format_tf_id(open_tr)} "
                        f"@ {fmt_price(float(open_tr['entry']), ak)}"
                    )
                else:
                    sig, status_note = evaluate_signal(ind_df, tf, cfg)
                    if sig is not None:
                        bar_ts = pd.to_datetime(sig["bar_time"], utc=True)
                        age_mins = (datetime.now(UTC) - bar_ts.to_pydatetime()).total_seconds() / 60.0
                        if age_mins <= MAX_AGE:
                            open_new_trade(conn, cfg, tf, sig)
                            asset_lines.append(status_note)
                        else:
                            asset_lines.append(f"[{tf}] Tín hiệu cũ ({age_mins:.1f}p), bỏ qua.")
                    else:
                        asset_lines.append(status_note)

        header_px = f" ({last_px_str})" if last_px_str else ""
        scan_parts.append(f"[{disp}{header_px}] " + " | ".join(asset_lines))

    with db(write=True) as conn:
        n_m5 = "BẬT" if notify_tf_enabled(conn, "M5") else "TẮT"
        n_m15 = "BẬT" if notify_tf_enabled(conn, "M15") else "TẮT"
        n_btc = "BẬT" if notify_asset_enabled(conn, "BTC") else "TẮT"
        scan_text = (
            f"📡 QUÉT ĐA CẶP (© {BOT_LABEL})\n"
            f"Giờ VN: {now_vn():%H:%M:%S %d/%m/%Y} | Tin: M5[{n_m5}] M15[{n_m15}] BTC[{n_btc}]\n"
            + "\n".join(scan_parts)
        )
        save_meta(conn, "latest_scan_text", scan_text)
        save_meta(conn, "latest_scan_at", str(int(time.time())))
        maybe_send_daily_summary(conn)

    flush_outbox()


# ==================== VÒNG LẶP NỀN, WATCHDOG & FLASK ====================

_worker_lock = threading.Lock()
_threads: dict[str, threading.Thread] = {}


def background_loop():
    log.info("Khởi động luồng chạy nền (%s) nhịp %ss.", REVISION[:12], POLL)
    while True:
        started = time.monotonic()
        sleep_for = POLL
        try:
            run_cycle()
        except Exception as exc:
            log.exception("Lỗi trong vòng quét nền: %s", exc)
            sleep_for = min(POLL, 10)
        elapsed = time.monotonic() - started
        time.sleep(max(1.0, sleep_for - elapsed))


def command_loop():
    log.info("Khởi động luồng đọc lệnh Telegram riêng.")
    while True:
        sleep_s = 3
        try:
            if COMMANDS and telegram_ready():
                sleep_s = poll_commands()
            flush_outbox(limit=20)
        except Exception as exc:
            log.warning("Lỗi luồng lệnh Telegram: %s", exc)
            sleep_s = 8
        time.sleep(max(1, sleep_s))


def keepalive_loop():
    if not SELF_PING_URL:
        return
    log.info("Khởi động tự ping %s mỗi %ss.", SELF_PING_URL, SELF_PING_SECONDS)
    while True:
        time.sleep(SELF_PING_SECONDS)
        try:
            requests.get(SELF_PING_URL, timeout=(4, TIMEOUT), allow_redirects=False)
        except Exception as exc:
            log.debug("Self-ping bỏ qua lỗi tạm thời: %s", exc)


def _start_thread(name, target):
    cur = _threads.get(name)
    if cur is not None and cur.is_alive():
        return
    t = threading.Thread(target=target, name=name, daemon=True)
    t.start()
    _threads[name] = t


def ensure_background_worker():
    if not BACKGROUND:
        return
    with _worker_lock:
        ensure_db_ready()
        _start_thread("bot_background_loop", background_loop)
        _start_thread("bot_command_loop", command_loop)
        if SELF_PING_URL:
            _start_thread("bot_keepalive_loop", keepalive_loop)


ensure_background_worker()


@app.route("/")
@app.route("/status")
@app.route("/health")
def home():
    ensure_background_worker()
    with db() as conn:
        open_list = all_open_trades(conn)
        pending = conn.execute("SELECT COUNT(*) AS c FROM telegram_outbox").fetchone()["c"]
        latest_scan = meta(conn, "latest_scan_text", "")
        notify_map = {
            "M5": notify_tf_enabled(conn, "M5"),
            "M15": notify_tf_enabled(conn, "M15"),
            "BTC": notify_asset_enabled(conn, "BTC"),
        }

    return jsonify({
        "ok": True,
        "bot": BOT_LABEL,
        "assets": [c["display"] for c in asset_configs()],
        "has_open_trade": len(open_list) > 0,
        "open_trades": [
            {
                "id": t["id"],
                "asset": t["display_symbol"],
                "timeframe": t["timeframe"],
                "side": t["side"],
                "entry": t["entry"],
                "sl": t["sl"],
                "tp1": t["tp1"],
                "tp2": t["tp2"],
            }
            for t in open_list
        ],
        "outbox_pending": int(pending),
        "notify": notify_map,
        "latest_scan": latest_scan,
        "revision": REVISION[:12],
        "time_vn": now_vn().strftime("%H:%M:%S %d/%m/%Y"),
    })


@app.post("/send")
def send_manual():
    ensure_background_worker()
    if not ADMIN_SEND_TOKEN:
        return jsonify({"ok": False, "error": "ADMIN_SEND_TOKEN chưa cấu hình."}), 503
    auth = (request.headers.get("X-Admin-Token") or "").strip()
    if auth != ADMIN_SEND_TOKEN:
        return jsonify({"ok": False, "error": "Unauthorized"}), 401

    body = request.get_json(silent=True) or {}
    text = str(body.get("text") or "").strip()
    if not text:
        return jsonify({"ok": False, "error": "Thiếu text."}), 400

    dedup_key = str(body.get("dedup_key") or "").strip() or None
    if send_direct_message(text):
        return jsonify({"ok": True, "mode": "direct"})

    with db(write=True) as conn:
        enqueue_sys(conn, text, dedup_key=dedup_key)
    flush_outbox(limit=5)
    return jsonify({"ok": True, "mode": "queued"})


if __name__ == "__main__":
    ensure_background_worker()
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
