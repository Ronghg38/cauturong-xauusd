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
SYMBOL = os.getenv("GOLD_SYMBOL", "GC=F").strip()
DISPLAY_PAIR = os.getenv("DISPLAY_SYMBOL", "XAUUSD").strip() or SYMBOL
OFFSET = float(os.getenv("GOLD_OFFSET", "-21.5"))
PIP_SIZE = float(os.getenv("PIP_SIZE", "0.01"))
DB_PATH = os.getenv("DB_PATH", "signal_bot_v3.db")

BACKGROUND = flag("RUN_BACKGROUND", "1")
COMMANDS = flag("TELEGRAM_COMMANDS", "1")
BREAKOUT = flag("ENABLE_BREAKOUT", "1")
DEFAULT_NOTIFY_M5 = flag("NOTIFY_M5", "1")
DEFAULT_NOTIFY_M15 = flag("NOTIFY_M15", "1")

MIN_EMA_SLOPE_ATR = env_float("MIN_EMA_SLOPE_ATR", "0.02", 0.0, 2.0)
MAX_SL_ATR_M5 = env_float("MAX_SL_ATR_M5", "1.35", 0.4, 5.0)
MAX_SL_ATR_M15 = env_float("MAX_SL_ATR_M15", "1.15", 0.4, 5.0)
MAX_SL_POINTS_M5 = env_float("MAX_SL_POINTS_M5", "4.50", 0.5, 50.0)
MAX_SL_POINTS_M15 = env_float("MAX_SL_POINTS_M15", "6.50", 0.5, 80.0)

POLL = env_int("POLL_SECONDS", 15, 5, 3600)
TIMEOUT = env_int("REQUEST_TIMEOUT", 8, 2, 60)
MAX_AGE = env_int("MAX_SIGNAL_AGE_MINUTES", 10, 1, 120)
STATUS_MIN = env_int("TELEGRAM_STATUS_MINUTES", 0, 0, 1440)
SUMMARY_HOUR = env_int("DAILY_SUMMARY_HOUR", 21, 0, 23)
SUMMARY_MIN = env_int("DAILY_SUMMARY_MINUTE", 0, 0, 59)

if not SYMBOL or not math.isfinite(OFFSET):
    raise ValueError("GOLD_SYMBOL hoặc GOLD_OFFSET không hợp lệ.")
if not math.isfinite(PIP_SIZE) or PIP_SIZE <= 0:
    raise ValueError("PIP_SIZE phải là số dương hữu hạn.")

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


def pips(delta):
    return delta / PIP_SIZE


def fmt_pips(delta):
    val = pips(delta)
    return "+0.0" if abs(val) < 0.05 else f"{val:+.1f}"


def tf_tag(tf):
    return tf.lower()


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
        if "tf_order_no" not in cols:
            conn.execute("ALTER TABLE trades ADD COLUMN tf_order_no INTEGER NOT NULL DEFAULT 1")
            for tf in ("M5", "M15"):
                rows = conn.execute(
                    "SELECT id FROM trades WHERE timeframe=? ORDER BY id ASC", (tf,)
                ).fetchall()
                for idx, r in enumerate(rows, start=1):
                    conn.execute("UPDATE trades SET tf_order_no=? WHERE id=?", (idx, r["id"]))

        conn.execute("DROP INDEX IF EXISTS one_open_trade")
        conn.execute("CREATE INDEX IF NOT EXISTS trades_closed_at ON trades(closed_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS trades_tf_no ON trades(timeframe, tf_order_no)")
        conn.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS one_open_trade_per_tf
            ON trades(timeframe) WHERE status='OPEN'
        """)

        save_meta(conn, "notify_M5", "1" if DEFAULT_NOTIFY_M5 else "0")
        save_meta(conn, "notify_M15", "1" if DEFAULT_NOTIFY_M15 else "0")


def meta(conn, key, default=""):
    row = conn.execute("SELECT value FROM meta_state WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def save_meta(conn, key, value):
    conn.execute("""
        INSERT INTO meta_state(key,value) VALUES (?,?)
        ON CONFLICT(key) DO UPDATE SET value=excluded.value
    """, (key, str(value)))


def notify_enabled(conn, tf):
    default = "1" if (tf == "M5" and DEFAULT_NOTIFY_M5) or (tf == "M15" and DEFAULT_NOTIFY_M15) else "0"
    return meta(conn, f"notify_{tf}", default) == "1"


def set_notify(conn, tf, enabled):
    save_meta(conn, f"notify_{tf}", "1" if enabled else "0")


def enqueue_tf(conn, tf, text):
    if notify_enabled(conn, tf):
        conn.execute("INSERT INTO telegram_outbox(message) VALUES (?)", (text,))


def enqueue_sys(conn, text):
    conn.execute("INSERT INTO telegram_outbox(message) VALUES (?)", (text,))


def active_trade_by_tf(conn, tf):
    row = conn.execute(
        "SELECT * FROM trades WHERE status='OPEN' AND timeframe=? ORDER BY id DESC LIMIT 1",
        (tf,),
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
    all_rows = conn.execute("SELECT * FROM trades ORDER BY id ASC").fetchall()
    today_rows = [r for r in all_rows if r["trade_date"] == today_str]

    def summarize(rows, tf):
        sub = [r for r in rows if r["timeframe"] == tf]
        closed = [r for r in sub if r["status"] == "CLOSED"]
        open_cnt = sum(1 for r in sub if r["status"] == "OPEN")
        wins = sum(1 for r in closed if (r["points"] or 0.0) > 1e-9)
        losses = sum(1 for r in closed if (r["points"] or 0.0) < -1e-9)
        be = len(closed) - wins - losses
        pts = sum(float(r["points"] or 0.0) for r in closed)
        return len(sub), open_cnt, wins, be, losses, pts

    m5_t_cnt, m5_t_open, m5_t_w, m5_t_b, m5_t_l, m5_t_pts = summarize(today_rows, "M5")
    m15_t_cnt, m15_t_open, m15_t_w, m15_t_b, m15_t_l, m15_t_pts = summarize(today_rows, "M15")

    m5_a_cnt, m5_a_open, m5_a_w, m5_a_b, m5_a_l, m5_a_pts = summarize(all_rows, "M5")
    m15_a_cnt, m15_a_open, m15_a_w, m15_a_b, m15_a_l, m15_a_pts = summarize(all_rows, "M15")

    today_total = m5_t_pts + m15_t_pts
    all_total = m5_a_pts + m15_a_pts

    n_m5 = "BẬT" if notify_enabled(conn, "M5") else "TẮT"
    n_m15 = "BẬT" if notify_enabled(conn, "M15") else "TẮT"

    return (
        f"© {BOT_LABEL} BOT\n"
        f"📈 THỐNG KÊ NHANH ({now_vn():%d/%m/%Y})\n"
        f"Thông báo: M5 [{n_m5}] | M15 [{n_m15}]\n"
        f"— Hôm nay —\n"
        f"• M5: {m5_t_cnt} lệnh (mở {m5_t_open}) | W/BE/L {m5_t_w}/{m5_t_b}/{m5_t_l} | {fmt_pips(m5_t_pts)} Pips\n"
        f"• M15: {m15_t_cnt} lệnh (mở {m15_t_open}) | W/BE/L {m15_t_w}/{m15_t_b}/{m15_t_l} | {fmt_pips(m15_t_pts)} Pips\n"
        f"• Tổng hôm nay: {fmt_pips(today_total)} Pips\n"
        f"— Lũy kế toàn bộ —\n"
        f"• M5: {m5_a_cnt} lệnh | W/BE/L {m5_a_w}/{m5_a_b}/{m5_a_l} | {fmt_pips(m5_a_pts)} Pips\n"
        f"• M15: {m15_a_cnt} lệnh | W/BE/L {m15_a_w}/{m15_a_b}/{m5_a_l} | {fmt_pips(m15_a_pts)} Pips\n"
        f"• Tổng lũy kế: {fmt_pips(all_total)} Pips"
    )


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


def flush_outbox(limit=15):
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
        n_m5 = "BẬT" if notify_enabled(conn, "M5") else "TẮT"
        n_m15 = "BẬT" if notify_enabled(conn, "M15") else "TẮT"
        text = (
            f"© {BOT_LABEL} BOT\n"
            "✅ ĐÃ CẬP NHẬT TÁCH ID M5/M15, THỐNG KÊ & BẬT/TẮT TIN\n"
            f"Cặp: {DISPLAY_PAIR} ({SYMBOL}, offset {OFFSET:+.2f})\n"
            f"Thông báo: M5 [{n_m5}] | M15 [{n_m15}] | Nhịp: {POLL}s\n"
            f"Phiên bản: {REVISION[:12]} | Giờ VN: {now_vn():%H:%M:%S %d/%m/%Y}"
        )
        if COMMANDS and CHAT_ID.lstrip("-").isdigit():
            text += "\nLệnh: /check, /thongke, /m5 on|off, /m15 on|off"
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

    replied = False
    with db(write=True) as conn:
        for update in updates:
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
                    cur = "BẬT" if notify_enabled(conn, "M5") else "TẮT"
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
                    cur = "BẬT" if notify_enabled(conn, "M15") else "TẮT"
                    enqueue_sys(conn, f"Thông báo M15 đang [{cur}]. Dùng: /m15 on hoặc /m15 off")
                replied = True
            elif command == "/notify":
                n_m5 = "BẬT" if notify_enabled(conn, "M5") else "TẮT"
                n_m15 = "BẬT" if notify_enabled(conn, "M15") else "TẮT"
                enqueue_sys(
                    conn,
                    f"🔔 Trạng thái thông báo ({BOT_LABEL}):\n"
                    f"• M5: {n_m5} (/m5 on | /m5 off)\n"
                    f"• M15: {n_m15} (/m15 on | /m15 off)"
                )
                replied = True
            elif command == "/start":
                enqueue_sys(
                    conn,
                    f"✅ {BOT_LABEL} BOT đang nhận lệnh.\n"
                    f"• /check: kết quả quét gần nhất\n"
                    f"• /thongke: thống kê nhanh M5 & M15\n"
                    f"• /m5 on|off & /m15 on|off: bật/tắt thông báo từng khung"
                )
                replied = True

        save_meta(conn, key, max(item["update_id"] for item in updates) + 1)

    if replied:
        flush_outbox()

    return 5


# ==================== NGUỒN NẾN ====================

def fetch_bars():
    cutoff = pd.Timestamp.now(tz=UTC) - M5 - GRACE
    best = pd.DataFrame(columns=FIELDS)

    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        try:
            response = requests.get(
                f"https://{host}/v8/finance/chart/{quote(SYMBOL, safe='')}",
                params={"range": "5d", "interval": "5m"},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=(4, TIMEOUT),
            )
            response.raise_for_status()
            result = response.json()["chart"]["result"][0]
            values = result["indicators"]["quote"][0]
            index = pd.to_datetime(result["timestamp"], unit="s", utc=True)
            frame = pd.DataFrame(
                {name: values[name.lower()] for name in FIELDS}, index=index
            ).apply(pd.to_numeric, errors="coerce")
            frame = frame.replace([math.inf, -math.inf], math.nan).dropna().sort_index()
            frame = frame.loc[~frame.index.duplicated(keep="last")]
            valid = (
                (frame.index <= cutoff)
                & (frame.index == frame.index.floor("5min"))
                & (frame["High"] >= frame[["Open", "Close"]].max(axis=1))
                & (frame["Low"] <= frame[["Open", "Close"]].min(axis=1))
            )
            frame = frame.loc[valid].copy() + OFFSET
            if not frame.empty:
                if best.empty or (frame.index[-1], len(frame)) > (best.index[-1], len(best)):
                    best = frame
                age = cutoff + GRACE - frame.index[-1]
                if age <= pd.Timedelta(minutes=MAX_AGE) and len(frame) >= 50:
                    return frame
        except (requests.RequestException, KeyError, IndexError, TypeError,
                ValueError, AttributeError) as exc:
            log.warning("Nguồn nến %s chưa đọc được: %s", host, type(exc).__name__)

    return best


def build_m15_frame(frame):
    if frame is None or frame.empty:
        return pd.DataFrame(columns=FIELDS)
    latest_close = frame.index[-1] + M5
    groups = frame.resample("15min", label="left", closed="left")
    m15 = groups.agg({
        "Open": "first",
        "High": "max",
        "Low": "min",
        "Close": "last",
    })
    complete = groups["Close"].count().eq(3)
    m15 = m15.loc[complete & (m15.index + M15 <= latest_close)].dropna()
    return m15


# ==================== CHIẾN LƯỢC RIÊNG CHO TỪNG KHUNG ====================

def ema(series, length):
    return series.ewm(span=length, adjust=False, min_periods=length).mean()


def calc_atr_series(bars):
    close, high, low = bars["Close"], bars["High"], bars["Low"]
    previous_close = close.shift(1)
    true_range = pd.concat(
        [
            high - low,
            (high - previous_close).abs(),
            (low - previous_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    return true_range.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()


def evaluate_timeframe(bars, tf):
    """Đánh giá tín hiệu độc lập cho khung M5 hoặc M15 (EMA9 / EMA20 + độ dốc ATR + SL gọn)."""
    is_m5 = tf == "M5"
    duration = M5 if is_m5 else M15
    min_bars = 50
    fast_mode = flag("ENABLE_FAST_M5", "1") if is_m5 else flag("ENABLE_FAST_M15", "1")
    zone_len = 5 if fast_mode else 7
    max_sl_atr = MAX_SL_ATR_M5 if is_m5 else MAX_SL_ATR_M15
    max_sl_points = MAX_SL_POINTS_M5 if is_m5 else MAX_SL_POINTS_M15

    if bars is None or len(bars) < min_bars:
        count = 0 if bars is None else len(bars)
        return None, f"[{tf}] Chưa đủ dữ liệu: {count}/{min_bars} nến {tf}."

    def consecutive(index_slice, count, step):
        return len(index_slice) == count and bool(
            ((index_slice[1:] - index_slice[:-1]) == step).all()
        )

    close, high, low = bars["Close"], bars["High"], bars["Low"]
    line9 = ema(close, 9)
    line20 = ema(close, 20)
    atr_series = calc_atr_series(bars)

    entry = float(close.iloc[-1])
    opened = float(bars["Open"].iloc[-1])
    atr = float(atr_series.iloc[-1])
    ema9_now = float(line9.iloc[-1])
    ema20_now = float(line20.iloc[-1])
    ema9_prev = float(line9.iloc[-2])
    ema20_prev = float(line20.iloc[-2])

    if (
        not all(
            math.isfinite(x)
            for x in (entry, opened, atr, ema9_now, ema20_now, ema9_prev, ema20_prev)
        )
        or atr <= 0
    ):
        return None, f"[{tf}] Chỉ báo EMA9/EMA20 hoặc ATR chưa hợp lệ."

    if ema9_now > ema20_now and entry > ema20_now:
        sign, side = 1, "BUY"
    elif ema9_now < ema20_now and entry < ema20_now:
        sign, side = -1, "SELL"
    else:
        return None, f"[{tf}] Chưa đồng thuận cấu trúc giá và EMA9/EMA20."

    min_slope = MIN_EMA_SLOPE_ATR * atr
    slope9 = sign * (ema9_now - ema9_prev)
    slope20 = sign * (ema20_now - ema20_prev)
    if slope9 < min_slope or slope20 < min_slope:
        return (
            None,
            f"[{tf}] Độ dốc EMA9/EMA20 ({slope9 / atr:.3f} / {slope20 / atr:.3f} ATR) < {MIN_EMA_SLOPE_ATR:.3f} ATR.",
        )

    gap = sign * (entry - ema20_now)
    max_gap = 2.8 if fast_mode else 2.2
    if gap > max_gap * atr:
        return None, f"[{tf}] Giá đã xa EMA20 ({gap / atr:.2f} ATR), không đuổi giá."

    touch_pad = (0.45 if fast_mode else 0.35) * atr_series
    touched_ema20 = (low <= line20 + touch_pad) & (high >= line20 - touch_pad)
    touched_ema9 = (low <= line9 + touch_pad) & (high >= line9 - touch_pad)
    touched = touched_ema20 | touched_ema9
    prior_extreme = float(high.iloc[-2] if sign == 1 else low.iloc[-2])

    has_4 = consecutive(bars.index[-4:], 4, duration)
    pullback = has_4 and bool(touched.iloc[-4:-1].any()) and sign * (entry - prior_extreme) > 0
    if fast_mode and has_4:
        pullback = pullback or (
            bool(touched.iloc[-4:].any())
            and sign * (entry - opened) > 0
            and (sign * (entry - prior_extreme) > 0 or sign * (entry - float(close.iloc[-2])) > 0)
        )

    breakout = False
    if BREAKOUT and consecutive(bars.index[-zone_len - 1:], zone_len + 1, duration):
        zone = (
            float(high.iloc[-zone_len - 1:-1].max())
            if sign == 1
            else float(low.iloc[-zone_len - 1:-1].min())
        )
        breakout = sign * (entry - zone) > 0

    if not pullback and not breakout:
        return None, f"[{tf}] Xu hướng {'TĂNG' if sign == 1 else 'GIẢM'} dốc đạt, chờ hồi EMA9/EMA20 hoặc phá vùng."

    lookback = 3 if is_m5 else 2
    structure = float(low.iloc[-lookback:].min() if sign == 1 else high.iloc[-lookback:].max())
    stop = structure - sign * 0.10 * atr
    raw_risk = max(0.75 * atr, sign * (entry - stop))
    if not math.isfinite(raw_risk) or raw_risk <= 0:
        return None, f"[{tf}] Khoảng cách SL không hợp lệ, bỏ qua."

    risk = min(raw_risk, max_sl_atr * atr, max_sl_points)

    setup = "HỒI EMA9/EMA20 DỐC" if pullback else f"PHÁ VÙNG {zone_len} NẾN"
    return {
        "timeframe": tf,
        "side": side,
        "entry": entry,
        "sl": entry - sign * risk,
        "tp1": entry + sign * risk,
        "tp2": entry + sign * 2 * risk,
        "tp3": entry + sign * 3 * risk,
        "setup": setup,
        "bar_time": bars.index[-1],
        "bar_close_time": bars.index[-1] + duration,
    }, ""


# ==================== MỞ VÀ THEO DÕI LỆNH (MẪU TIN CAUTURONG) ====================

def open_trade(conn, signal):
    tf = signal["timeframe"]
    bar_time = signal["bar_time"]
    key = f"last_signal_bar:{SYMBOL}:{tf}"
    previous = meta(conn, key)
    if previous and bar_time <= pd.Timestamp(previous):
        return f"[{tf}] Nến này đã báo tín hiệu; không gửi trùng."

    opened = now_vn()
    day = opened.date().isoformat()
    number = conn.execute(
        "SELECT COALESCE(MAX(order_no),0)+1 FROM trades WHERE trade_date=?", (day,)
    ).fetchone()[0]
    tf_no = conn.execute(
        "SELECT COALESCE(MAX(tf_order_no),0)+1 FROM trades WHERE timeframe=?", (tf,)
    ).fetchone()[0]
    ts = bar_time.isoformat()
    side = signal["side"]
    entry, sl, tp1, tp2, tp3 = (
        signal[k] for k in ("entry", "sl", "tp1", "tp2", "tp3")
    )
    row = conn.execute("""
        INSERT INTO trades (
            trade_date,order_no,tf_order_no,timeframe,symbol,price_offset,side,entry,initial_sl,sl,
            tp1,tp2,tp3,bar_time,last_checked_bar,opened_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (day, number, tf_no, tf, SYMBOL, OFFSET, side, entry, sl, sl, tp1, tp2, tp3,
          ts, ts, opened.isoformat()))
    trade_id = f"{tf_no:03d}"
    save_meta(conn, key, ts)

    enqueue_tf(conn, tf, (
        f"🔥 LỆNH {vn_side(side)} [{tf}] (© {BOT_LABEL})\n"
        f"Cặp: {DISPLAY_PAIR} | {tf_tag(tf)} ID: {trade_id}\n"
        f"Entry: {entry:.2f}\n"
        f"SL: {sl:.2f}\n"
        f"TP1: {tp1:.2f}\n"
        f"TP2: {tp2:.2f}"
    ))
    return f"[{tf}] Mở lệnh {vn_side(side)} {tf_tag(tf)} ID {trade_id}: {signal['setup']}."


def monitor_trade(conn, trade, bars):
    tf = trade["timeframe"]
    trade_id = format_tf_id(trade)

    if trade["symbol"] != SYMBOL or trade["price_offset"] != OFFSET:
        return f"[{tf}] Bỏ qua lệnh {tf_tag(tf)} ID {trade_id} (khác cấu hình symbol/offset hiện tại)."

    if bars is None or bars.empty:
        return f"[{tf}] Đang theo dõi lệnh {tf_tag(tf)} ID {trade_id} (chưa có nến {tf} mới)."

    last_checked = pd.Timestamp(trade["last_checked_bar"])
    new_bars = bars.loc[bars.index > last_checked]
    if new_bars.empty:
        return f"[{tf}] Đang theo dõi lệnh {tf_tag(tf)} ID {trade_id} (chờ nến {tf} đóng mới)."

    side = trade["side"]
    side_vn = vn_side(side)
    sign = 1 if side == "BUY" else -1
    entry = float(trade["entry"])
    sl = float(trade["sl"])
    tp1 = float(trade["tp1"])
    tp2 = float(trade["tp2"])
    tp1_hit = int(trade["tp1_hit"])
    tp2_hit = int(trade["tp2_hit"])
    be_moved = int(trade["be_moved"])

    tp1_delta = sign * (tp1 - entry)
    status_notes = []

    def finalize_trade(exit_price, reason_label, bar_ts, tp2_flag=0):
        rem_delta = sign * (exit_price - entry)
        total_eq_delta = (0.5 * rem_delta) if tp1_hit else rem_delta
        if tp1_hit:
            total_eq_delta += 0.5 * tp1_delta

        outcome = "TP2" if tp2_flag else ("BE" if abs(total_eq_delta) <= 1e-9 else ("TP1+SL" if total_eq_delta > 0 else "SL"))
        closed_at = now_vn().isoformat()
        conn.execute("""
            UPDATE trades
            SET status='CLOSED',
                sl=?,
                tp1_hit=?,
                tp2_hit=?,
                tp3_hit=0,
                be_moved=?,
                last_checked_bar=?,
                closed_at=?,
                exit_price=?,
                outcome=?,
                points=?
            WHERE id=?
        """, (
            sl, tp1_hit, tp2_flag,
            be_moved, bar_ts.isoformat(), closed_at,
            exit_price, outcome, total_eq_delta, trade["id"]
        ))

        badge = "🟢 LÃI" if total_eq_delta > 1e-9 else ("⚪ HÒA" if abs(total_eq_delta) <= 1e-9 else "🔴 LỖ")
        if tp1_hit:
            tp1_line = f"TP1 (chốt 50%): {fmt_pips(0.5 * tp1_delta)} Pips"
            rem_line = f"Phần còn lại (50%): {fmt_pips(0.5 * rem_delta)} Pips"
        else:
            tp1_line = "TP1: Chưa chốt (0.0 Pips)"
            rem_line = f"Toàn lệnh (100%): {fmt_pips(rem_delta)} Pips"

        enqueue_tf(conn, tf, (
            f"© {BOT_LABEL} BOT\n"
            f"🔒 ĐÓNG HOÀN TOÀN LỆNH {side_vn} [{tf}]\n"
            f"Cặp: {DISPLAY_PAIR} | {tf_tag(tf)} ID: {trade_id}\n"
            f"Lý do: 🛑 {reason_label}\n"
            f"{tp1_line}\n"
            f"{rem_line}\n"
            f"TỔNG LÃI/LỖ ID {trade_id}: {badge} {fmt_pips(total_eq_delta)} Pips"
        ))

    latest_bar_ts = last_checked

    for bar_ts, bar in new_bars.iterrows():
        latest_bar_ts = bar_ts
        high = float(bar["High"])
        low = float(bar["Low"])

        sl_hit = (low <= sl) if sign == 1 else (high >= sl)
        if sl_hit:
            reason_label = "Chạm SL / SL Khóa Lãi" if be_moved else "Chạm SL"
            finalize_trade(sl, reason_label, bar_ts, tp2_flag=0)
            return f"[{tf}] Lệnh {tf_tag(tf)} ID {trade_id} đóng hoàn toàn ({reason_label}) tại {sl:.2f}."

        tp1_reached = (high >= tp1) if sign == 1 else (low <= tp1)
        if tp1_reached and not tp1_hit:
            tp1_hit = 1
            enqueue_tf(conn, tf, (
                f"🎯 CHỐT LÃI TP1 [{tf}]\n"
                f"Lệnh: {side_vn} {DISPLAY_PAIR} | {tf_tag(tf)} ID: {trade_id}\n"
                f"Giá TP1: {tp1:.2f}\n"
                f"Chốt 50%: {fmt_pips(tp1_delta)} Pips\n"
                f"Lãi đã ghi nhận (quy đổi toàn lệnh): {fmt_pips(0.5 * tp1_delta)} Pips\n"
                f"Phần còn lại 50% tiếp tục theo SL/TP2."
            ))
            status_notes.append(f"Chốt 50% TP1 ({tp1:.2f}).")

            if not be_moved:
                sl = entry
                be_moved = 1
                enqueue_tf(conn, tf, (
                    f"🛡️ DỜI SL HÒA VỐN [{tf}]\n"
                    f"Lệnh: {side_vn} {DISPLAY_PAIR} | {tf_tag(tf)} ID: {trade_id}\n"
                    f"Anh em đã an toàn, gồng lãi thoải mái nhé!"
                ))
                status_notes.append(f"Dời SL hòa vốn {sl:.2f}.")

        tp2_reached = (high >= tp2) if sign == 1 else (low <= tp2)
        if tp2_reached:
            finalize_trade(tp2, "Đạt mục tiêu TP2", bar_ts, tp2_flag=1)
            return f"[{tf}] Lệnh {tf_tag(tf)} ID {trade_id} đạt TP2 tại {tp2:.2f} và đóng hoàn toàn."

    conn.execute("""
        UPDATE trades
        SET sl=?, tp1_hit=?, tp2_hit=?, be_moved=?, last_checked_bar=?
        WHERE id=?
    """, (sl, tp1_hit, tp2_hit, be_moved, latest_bar_ts.isoformat(), trade["id"]))

    if status_notes:
        return f"[{tf}] Lệnh {tf_tag(tf)} ID {trade_id}: " + " ".join(status_notes)
    return f"[{tf}] Đang mở lệnh {side_vn} {tf_tag(tf)} ID {trade_id} (Entry {entry:.2f}, SL {sl:.2f})."


# ==================== TỔNG KẾT NGÀY & VÒNG LẶP CHÍNH ====================

def maybe_send_daily_summary(conn):
    if not telegram_ready():
        return

    now = now_vn()
    scheduled = now.replace(hour=SUMMARY_HOUR, minute=SUMMARY_MIN, second=0, microsecond=0)
    if now < scheduled:
        return

    day_str = now.date().isoformat()
    summary_key = f"daily_summary_sent:{day_str}"
    if meta(conn, summary_key):
        return

    rows = conn.execute(
        "SELECT * FROM trades WHERE trade_date=? ORDER BY order_no ASC",
        (day_str,),
    ).fetchall()

    def tf_block(tf_label):
        sub = [r for r in rows if r["timeframe"] == tf_label]
        closed_sub = [r for r in sub if r["status"] == "CLOSED"]
        open_sub = [r for r in sub if r["status"] == "OPEN"]
        w = sum(1 for r in closed_sub if (r["points"] or 0.0) > 1e-9)
        l = sum(1 for r in closed_sub if (r["points"] or 0.0) < -1e-9)
        b = len(closed_sub) - w - l
        pts = sum(float(r["points"] or 0.0) for r in closed_sub)
        return (
            f"• {tf_label}: {len(sub)} lệnh (đóng {len(closed_sub)}, mở {len(open_sub)}) "
            f"| W/BE/L: {w}/{b}/{l} | {fmt_pips(pts)} Pips"
        )

    total_points = sum(float(r["points"] or 0.0) for r in rows if r["status"] == "CLOSED")
    text = (
        f"© {BOT_LABEL} BOT\n"
        f"📊 TỔNG KẾT NGÀY {now:%d/%m/%Y}\n"
        f"Cặp: {DISPLAY_PAIR} ({SYMBOL}, offset {OFFSET:+.2f})\n"
        f"{tf_block('M5')}\n"
        f"{tf_block('M15')}\n"
        f"Tổng cộng: {fmt_pips(total_points)} Pips"
    )
    enqueue_sys(conn, text)
    save_meta(conn, summary_key, now.isoformat())


def run_cycle():
    m5_frame = fetch_bars()
    m15_frame = build_m15_frame(m5_frame)

    sig_m5, reason_m5 = evaluate_timeframe(m5_frame, "M5")
    sig_m15, reason_m15 = evaluate_timeframe(m15_frame, "M15")

    with db(write=True) as conn:
        open_m5 = active_trade_by_tf(conn, "M5")
        if open_m5 is not None:
            detail_m5 = monitor_trade(conn, open_m5, m5_frame)
        elif sig_m5 is not None:
            detail_m5 = open_trade(conn, sig_m5)
        else:
            detail_m5 = reason_m5

        open_m15 = active_trade_by_tf(conn, "M15")
        if open_m15 is not None:
            detail_m15 = monitor_trade(conn, open_m15, m15_frame)
        elif sig_m15 is not None:
            detail_m15 = open_trade(conn, sig_m15)
        else:
            detail_m15 = reason_m15

        maybe_send_daily_summary(conn)

        last_price_txt = f" | Giá: {float(m5_frame['Close'].iloc[-1]):.2f}" if m5_frame is not None and not m5_frame.empty else ""
        n_m5 = "BẬT" if notify_enabled(conn, "M5") else "TẮT"
        n_m15 = "BẬT" if notify_enabled(conn, "M15") else "TẮT"
        scan_ts = int(time.time())
        scan_text = (
            f"📡 QUÉT {DISPLAY_PAIR}{last_price_txt} (© {BOT_LABEL})\n"
            f"Giờ VN: {now_vn():%H:%M:%S %d/%m/%Y} | Tin: M5[{n_m5}] M15[{n_m15}]\n"
            f"1) {detail_m5}\n"
            f"2) {detail_m15}"
        )
        save_meta(conn, "latest_scan_text", scan_text)
        save_meta(conn, "latest_scan_at", str(scan_ts))

    flush_outbox()


_worker_started = False
_worker_lock = threading.Lock()


def _background_loop():
    log.info("Khởi động luồng chạy nền (POLL=%ss).", POLL)
    while True:
        started_at = time.monotonic()
        try:
            run_cycle()
            if COMMANDS and telegram_ready():
                poll_commands()
                flush_outbox()
        except Exception:
            log.exception("Lỗi trong vòng lặp run_cycle.")

        elapsed = time.monotonic() - started_at
        time.sleep(max(1.0, POLL - elapsed))


def start_background_worker():
    global _worker_started
    if not BACKGROUND:
        return
    with _worker_lock:
        if _worker_started:
            return
        init_db()
        queue_deploy_notice()
        flush_outbox()
        thread = threading.Thread(target=_background_loop, name="bot-worker", daemon=True)
        thread.start()
        _worker_started = True


start_background_worker()


@app.get("/")
@app.get("/health")
def health():
    with db() as conn:
        open_rows = all_open_trades(conn)
        latest_scan = meta(conn, "latest_scan_text", "Chưa có dữ liệu quét.")
        outbox_count = conn.execute("SELECT COUNT(*) FROM telegram_outbox").fetchone()[0]
        n_m5 = notify_enabled(conn, "M5")
        n_m15 = notify_enabled(conn, "M15")

    return jsonify({
        "ok": True,
        "bot": BOT_LABEL,
        "symbol": SYMBOL,
        "display_symbol": DISPLAY_PAIR,
        "offset": OFFSET,
        "revision": REVISION[:12],
        "notify": {"M5": n_m5, "M15": n_m15},
        "open_trades": [
            {
                "id": r["id"],
                "tf_id": format_tf_id(r),
                "timeframe": r["timeframe"],
                "side": r["side"],
                "entry": r["entry"],
            }
            for r in open_rows
        ],
        "has_open_trade": len(open_rows) > 0,
        "outbox_pending": outbox_count,
        "latest_scan": latest_scan,
    })


if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
