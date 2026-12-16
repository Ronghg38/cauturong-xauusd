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
from flask import Flask, jsonify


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
BOT_LABEL = os.getenv("BOT_LABEL", "").strip() or "CAUTURONG"
DB_PATH = os.getenv("DB_PATH", "signal_bot_v3.db")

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

@contextmanager
def db(write=False):
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn:
        conn.row_factory = sqlite3.Row
        with conn:
            if write:
                conn.execute("BEGIN IMMEDIATE")
            yield conn


def init_db():
    with db(write=True) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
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
            tp3 REAL NOT NULL,
            tp1_hit INTEGER NOT NULL DEFAULT 0,
            tp2_hit INTEGER NOT NULL DEFAULT 0,
            tp3_hit INTEGER NOT NULL DEFAULT 0,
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
            message TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at INTEGER NOT NULL DEFAULT 0
        );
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


def enqueue_trade_msg(conn, asset_key, tf, text):
    if notify_asset_enabled(conn, asset_key) and notify_tf_enabled(conn, tf):
        conn.execute("INSERT INTO telegram_outbox(message) VALUES (?)", (text,))


def enqueue_sys(conn, text):
    conn.execute("INSERT INTO telegram_outbox(message) VALUES (?)", (text,))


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


def flush_outbox(limit=20):
    if not telegram_ready():
        return

    for _ in range(limit):
        with db() as conn:
            row = conn.execute(
                "SELECT * FROM telegram_outbox ORDER BY id LIMIT 1"
            ).fetchone()

        if row is None or row["next_attempt_at"] > int(time.time()):
            return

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

        if data is None:
            log.warning("Tin Telegram #%s chưa gửi được: %s", row["id"], error)
            return


def queue_deploy_notice():
    if not telegram_ready():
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
            "✅ ĐÃ CẬP NHẬT LỌC EMA19/EMA59 & KHÔNG NGHỈ SAU SL\n"
            f"Cặp: {pairs}\n"
            f"Tin: M5[{n_m5}] M15[{n_m15}] BTC[{n_btc}] | Nhịp: {POLL}s\n"
            f"Phiên bản: {REVISION[:12]} | Giờ VN: {now_vn():%H:%M:%S %d/%m/%Y}"
        )
        if COMMANDS and CHAT_ID.lstrip("-").isdigit():
            text += "\nLệnh: /check, /thongke, /m5 on|off, /m15 on|off, /btc on|off"
        enqueue_sys(conn, text)
        save_meta(conn, key, "queued")


def poll_commands():
    key = f"telegram_update_offset:{TOKEN.split(':', 1)[0]}"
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
                    return 5
                log.warning("Không gỡ được webhook: %s", delete_error)
            else:
                log.warning("Không có webhook. Kiểm tra bot khác đang đọc lệnh Telegram.")
        return max(10, delay)

    updates = data.get("result") or []
    if not updates:
        return 5

    max_update_id = None
    replied = False
    with db(write=True) as conn:
        for update in updates:
            try:
                upd_id = int(update.get("update_id"))
                max_update_id = upd_id if max_update_id is None else max(max_update_id, upd_id)
            except (TypeError, ValueError):
                pass

            message = update.get("message") or {}
            if str((message.get("chat") or {}).get("id")) != CHAT_ID:
                continue
            if int(time.time()) - int(message.get("date") or 0) > 300:
                continue

            words = (message.get("text") or "").strip().lower().split()
            command = words[0].split("@", 1)[0] if words else ""
            arg = words[1] if len(words) > 1 else ""

            if command in {"/check", "/status"}:
                text = meta(conn, "latest_scan_text", "📡 Chưa có kết quả quét.")
                stamp = int(meta(conn, "latest_scan_at", "0"))
                if stamp and time.time() - stamp > max(90, 2 * POLL):
                    text += "\n⚠️ Đây là kết quả cũ; bot chưa hoàn tất lần quét mới."
                enqueue_sys(conn, text)
                replied = True
            elif command in {"/thongke", "/stats", "/stat"}:
                enqueue_sys(conn, build_quick_stats(conn))
                replied = True
            elif command == "/m5":
                if arg in {"on", "1", "bat", "bật", "open"}:
                    set_notify(conn, "M5", True)
                    enqueue_sys(conn, f"✅ Đã BẬT thông báo khung M5 ({BOT_LABEL}).")
                elif arg in {"off", "0", "tat", "tắt", "close"}:
                    set_notify(conn, "M5", False)
                    enqueue_sys(conn, f"🔕 Đã TẮT thông báo khung M5 ({BOT_LABEL}).")
                else:
                    cur = "BẬT" if notify_tf_enabled(conn, "M5") else "TẮT"
                    enqueue_sys(conn, f"Thông báo M5 đang [{cur}]. Dùng: /m5 on hoặc /m5 off")
                replied = True
            elif command == "/m15":
                if arg in {"on", "1", "bat", "bật", "open"}:
                    set_notify(conn, "M15", True)
                    enqueue_sys(conn, f"✅ Đã BẬT thông báo khung M15 ({BOT_LABEL}).")
                elif arg in {"off", "0", "tat", "tắt", "close"}:
                    set_notify(conn, "M15", False)
                    enqueue_sys(conn, f"🔕 Đã TẮT thông báo khung M15 ({BOT_LABEL}).")
                else:
                    cur = "BẬT" if notify_tf_enabled(conn, "M15") else "TẮT"
                    enqueue_sys(conn, f"Thông báo M15 đang [{cur}]. Dùng: /m15 on hoặc /m15 off")
                replied = True
            elif command == "/btc":
                if arg in {"on", "1", "bat", "bật", "open"}:
                    set_notify(conn, "BTC", True)
                    enqueue_sys(conn, f"✅ Đã BẬT thông báo {BTC_DISPLAY} ({BOT_LABEL}).")
                elif arg in {"off", "0", "tat", "tắt", "close"}:
                    set_notify(conn, "BTC", False)
                    enqueue_sys(conn, f"🔕 Đã TẮT thông báo {BTC_DISPLAY} ({BOT_LABEL}).")
                else:
                    cur = "BẬT" if notify_asset_enabled(conn, "BTC") else "TẮT"
                    enqueue_sys(conn, f"Thông báo {BTC_DISPLAY} đang [{cur}]. Dùng: /btc on hoặc /btc off")
                replied = True
            elif command in {"/help", "/start"}:
                enqueue_sys(
                    conn,
                    f"© {BOT_LABEL} BOT\n"
                    "Lệnh hỗ trợ:\n"
                    "/check - Trạng thái quét & lệnh mở\n"
                    "/thongke - Thống kê Win/Loss & Pips\n"
                    "/m5 on|off - Bật/tắt khung M5\n"
                    "/m15 on|off - Bật/tắt khung M15\n"
                    f"/btc on|off - Bật/tắt {BTC_DISPLAY}",
                )
                replied = True

        if max_update_id is not None:
            save_meta(conn, key, str(max_update_id + 1))

    return 1 if replied else 5
