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
BOT_LABEL = os.getenv("BOT_LABEL", "").strip() or "CẬU TƯ RONG"
SYMBOL = os.getenv("GOLD_SYMBOL", "GC=F").strip()
OFFSET = float(os.getenv("GOLD_OFFSET", "-14.0"))
PIP_SIZE = float(os.getenv("PIP_SIZE", "0.01"))
DB_PATH = os.getenv("DB_PATH", "signal_bot_v3.db")

BACKGROUND = flag("RUN_BACKGROUND", "1")
COMMANDS = flag("TELEGRAM_COMMANDS", "1")
BREAKOUT = flag("ENABLE_BREAKOUT", "1")
MIN_EMA_SLOPE_ATR = env_float("MIN_EMA_SLOPE_ATR", "0.08", 0.0, 2.0)
POLL = env_int("POLL_SECONDS", 60, 15, 3600)
TIMEOUT = env_int("REQUEST_TIMEOUT", 10, 2, 60)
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
GRACE = pd.Timedelta(seconds=10)
FIELDS = ("Open", "High", "Low", "Close")

REVISION = (
    os.getenv("RENDER_GIT_COMMIT", "").strip()
    or os.getenv("BOT_CODE_VERSION", "").strip()
    or (hashlib.sha256(Path(__file__).read_bytes()).hexdigest() if "__file__" in globals() else "manual-paste")
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gold_m5")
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
    with db() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY,
            trade_date TEXT NOT NULL,
            order_no INTEGER NOT NULL,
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
        CREATE UNIQUE INDEX IF NOT EXISTS one_open_trade
            ON trades(status) WHERE status='OPEN';
        CREATE INDEX IF NOT EXISTS trades_closed_at ON trades(closed_at);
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


def meta(conn, key, default=""):
    row = conn.execute("SELECT value FROM meta_state WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def save_meta(conn, key, value):
    conn.execute("""
        INSERT INTO meta_state(key,value) VALUES (?,?)
        ON CONFLICT(key) DO UPDATE SET value=excluded.value
    """, (key, str(value)))


def active_trade(conn):
    row = conn.execute("SELECT * FROM trades WHERE status='OPEN'").fetchone()
    return dict(row) if row else None


def enqueue(conn, text):
    conn.execute("INSERT INTO telegram_outbox(message) VALUES (?)", (text,))


# ==================== TELEGRAM ====================

def telegram(method, payload):
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{TOKEN}/{method}",
            json=payload,
            timeout=(5, TIMEOUT),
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


def flush_outbox(limit=4):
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
                backoff = min(900, 15 * 2 ** min(attempts - 1, 6))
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
        text = (
            "✅ BOT ĐÃ CẬP NHẬT CODE (EMA9 / EMA20 + DỐC ATR)\n"
            f"Bot: {BOT_LABEL}\nPhiên bản: {REVISION[:12]}\n"
            f"Đang theo dõi: {SYMBOL} (offset {OFFSET:+.3f}) | M5 + M15\n"
            f"Giờ Việt Nam: {now_vn():%H:%M:%S %d/%m/%Y}\n"
            "Chế độ: tín hiệu và theo dõi mô phỏng."
        )
        if COMMANDS and CHAT_ID.lstrip("-").isdigit():
            text += "\nGõ /check để xem kết quả quét gần nhất."
        enqueue(conn, text)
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

        clear_webhook = os.getenv(
            "CLEAR_OLD_TELEGRAM_WEBHOOK", "0"
        ).strip() == "1"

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
                log.warning(
                    "Không có webhook. Kiểm tra bot khác đang đọc lệnh Telegram."
                )

        return max(15, delay)

    updates = data.get("result") or []
    if not updates:
        return 5

    with db(write=True) as conn:
        for update in updates:
            message = update.get("message") or {}
            if str((message.get("chat") or {}).get("id")) != CHAT_ID:
                continue
            if int(time.time()) - int(message.get("date") or 0) > 300:
                continue

            words = (message.get("text") or "").strip().lower().split()
            command = words[0].split("@", 1)[0] if words else ""

            if command in {"/check", "/status"}:
                text = meta(conn, "latest_scan_text", "📡 Chưa có kết quả quét.")
                stamp = int(meta(conn, "latest_scan_at", "0"))
                if stamp and time.time() - stamp > max(120, 2 * POLL):
                    text += "\n⚠️ Đây là kết quả cũ; bot chưa hoàn tất lần quét mới."
                enqueue(conn, text)
            elif command == "/start":
                enqueue(
                    conn,
                    "✅ Bot đang nhận lệnh. Gõ /check để xem lần quét gần nhất."
                )

        save_meta(conn, key, max(item["update_id"] for item in updates) + 1)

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
                timeout=(5, TIMEOUT),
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
                if age <= pd.Timedelta(minutes=MAX_AGE) and len(frame) >= 180:
                    return frame
        except (requests.RequestException, KeyError, IndexError, TypeError,
                ValueError, AttributeError) as exc:
            log.warning("Nguồn nến %s chưa đọc được: %s", host, type(exc).__name__)

    return best


# ==================== CHIẾN LƯỢC M15 + M5 (EMA9 & EMA20 + DỐC ATR) ====================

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


def find_signal(frame):
    """Lọc xu hướng M15 bằng EMA9, EMA20 và độ dốc tối thiểu theo ATR; xét vào lệnh M5/M15."""
    if frame is None or len(frame) < 180:
        count = 0 if frame is None else len(frame)
        return None, f"Chưa đủ dữ liệu: {count}/180 nến M5."

    fast_m5 = flag("ENABLE_FAST_M5", "1")
    use_m15_entry = flag("ENABLE_M15_ENTRY", "1")
    latest_close = frame.index[-1] + M5

    groups = frame.resample("15min", label="left", closed="left")
    m15 = groups.agg({
        "Open": "first",
        "High": "max",
        "Low": "min",
        "Close": "last",
    })
    complete = groups["Close"].count().eq(3)
    m15 = m15.loc[complete & (m15.index + M15 <= latest_close)]

    if len(m15) < 50:
        return None, f"Chưa đủ dữ liệu: {len(m15)}/50 nến M15."

    m15_close_time = m15.index[-1] + M15
    if m15_close_time != latest_close.floor("15min"):
        return None, "Thiếu nến M15 gần nhất; chưa xét tín hiệu."

    close15 = m15["Close"]
    price15 = float(close15.iloc[-1])
    atr15 = float(calc_atr_series(m15).iloc[-1])
    ema9_15_s = ema(close15, 9)
    ema20_15_s = ema(close15, 20)

    ema9_15 = float(ema9_15_s.iloc[-1])
    ema20_15 = float(ema20_15_s.iloc[-1])
    ema9_15_prev = float(ema9_15_s.iloc[-2])
    ema20_15_prev = float(ema20_15_s.iloc[-2])

    if (
        not all(
            math.isfinite(x)
            for x in (price15, atr15, ema9_15, ema20_15, ema9_15_prev, ema20_15_prev)
        )
        or atr15 <= 0
    ):
        return None, "EMA9/EMA20 hoặc ATR M15 chưa đủ dữ liệu hợp lệ."

    min_slope_15 = MIN_EMA_SLOPE_ATR * atr15
    up_trend_15 = (
        price15 > ema9_15 > ema20_15
        and (ema9_15 - ema9_15_prev) >= min_slope_15
        and (ema20_15 - ema20_15_prev) >= min_slope_15
    )
    down_trend_15 = (
        price15 < ema9_15 < ema20_15
        and (ema9_15_prev - ema9_15) >= min_slope_15
        and (ema20_15_prev - ema20_15) >= min_slope_15
    )

    if up_trend_15:
        sign, side, trend = 1, "BUY", "TĂNG"
    elif down_trend_15:
        sign, side, trend = -1, "SELL", "GIẢM"
    else:
        return (
            None,
            f"M15 chưa rõ xu hướng: thiếu đồng thuận hoặc độ dốc EMA9/EMA20 < {MIN_EMA_SLOPE_ATR} ATR.",
        )

    def consecutive(bars, count, duration):
        index = bars.index[-count:]
        return len(index) == count and bool(
            ((index[1:] - index[:-1]) == duration).all()
        )

    def evaluate(bars, label, duration, zone_len, soft_confirmation):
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
            return None, f"{label}: chỉ báo EMA9/EMA20 hoặc ATR không hợp lệ."

        min_slope = MIN_EMA_SLOPE_ATR * atr
        slope9 = sign * (ema9_now - ema9_prev)
        slope20 = sign * (ema20_now - ema20_prev)
        if slope9 < min_slope or slope20 < min_slope:
            return (
                None,
                f"{label}: độ dốc EMA9/EMA20 ({slope9 / atr:.3f} / {slope20 / atr:.3f} ATR) nhỏ hơn ngưỡng {MIN_EMA_SLOPE_ATR:.3f} ATR.",
            )

        if sign == 1 and not (ema9_now >= ema20_now):
            return None, f"{label}: EMA9 chưa nằm trên EMA20."
        if sign == -1 and not (ema9_now <= ema20_now):
            return None, f"{label}: EMA9 chưa nằm dưới EMA20."

        gap = sign * (entry - ema20_now)
        max_gap = 2.0 if soft_confirmation else 1.5
        if gap <= 0:
            return None, f"{label}: giá chưa đóng đúng phía EMA20."
        if gap > max_gap * atr:
            return None, f"{label}: giá đã xa EMA20, không đuổi giá."

        tolerance = 0.25 * atr_series
        touched_ema20 = (low <= line20 + tolerance) & (high >= line20 - tolerance)
        touched_ema9 = (low <= line9 + tolerance) & (high >= line9 - tolerance)
        touched = touched_ema20 | touched_ema9
        prior_extreme = float(high.iloc[-2] if sign == 1 else low.iloc[-2])

        pullback = consecutive(bars, 4, duration) and (
            bool(touched.iloc[-4:-1].any())
            and sign * (entry - prior_extreme) > 0
        )

        if soft_confirmation and consecutive(bars, 4, duration):
            pullback = pullback or (
                bool(touched.iloc[-4:].any())
                and sign * (entry - opened) > 0
                and sign * (entry - float(close.iloc[-2])) > 0
            )

        breakout = False
        if BREAKOUT and consecutive(bars, zone_len + 1, duration):
            zone = (
                float(high.iloc[-zone_len - 1:-1].max())
                if sign == 1
                else float(low.iloc[-zone_len - 1:-1].min())
            )
            breakout = sign * (entry - zone) > 0

        if not pullback and not breakout:
            return None, f"{label}: chưa xác nhận hồi EMA9/EMA20 hoặc phá vùng."

        structure = float(low.iloc[-4:].min() if sign == 1 else high.iloc[-4:].max())
        stop = structure - sign * 0.15 * atr
        risk = max(0.8 * atr, sign * (entry - stop))
        if not math.isfinite(risk) or risk > 2.0 * atr:
            return None, f"{label}: SL xa hơn 2 ATR, bỏ qua."

        setup = "HỒI EMA9/EMA20 DỐC" if pullback else f"PHÁ VÙNG {zone_len} NẾN"
        return {
            "side": side,
            "entry": entry,
            "sl": entry - sign * risk,
            "tp1": entry + sign * risk,
            "tp2": entry + sign * 2 * risk,
            "tp3": entry + sign * 3 * risk,
            "setup": f"{label} | {setup}",
        }, ""

    signal, reason_m5 = evaluate(frame, "M5", M5, 6 if fast_m5 else 8, fast_m5)
    if signal:
        return signal, ""

    if use_m15_entry and m15_close_time == latest_close:
        signal, reason_m15 = evaluate(m15, "M15", M15, 6, False)
        if signal:
            return signal, ""
        return None, f"Xu hướng M15 {trend} (dốc >= {MIN_EMA_SLOPE_ATR} ATR). {reason_m5} {reason_m15}"

    return None, f"Xu hướng M15 {trend} (dốc >= {MIN_EMA_SLOPE_ATR} ATR). {reason_m5}"


# ==================== MỞ VÀ THEO DÕI LỆNH ====================

def open_trade(conn, bar_time, signal):
    key = f"last_signal_bar:{SYMBOL}"
    previous = meta(conn, key)
    if previous and bar_time <= pd.Timestamp(previous):
        return "Nến này đã báo tín hiệu; không gửi trùng."

    opened = now_vn()
    day = opened.date().isoformat()
    number = conn.execute(
        "SELECT COALESCE(MAX(order_no),0)+1 FROM trades WHERE trade_date=?", (day,)
    ).fetchone()[0]
    ts = bar_time.isoformat()
    side = signal["side"]
    entry, sl, tp1, tp2, tp3 = (
        signal[k] for k in ("entry", "sl", "tp1", "tp2", "tp3")
    )
    row = conn.execute("""
        INSERT INTO trades (
            trade_date,order_no,symbol,price_offset,side,entry,initial_sl,sl,
            tp1,tp2,tp3,bar_time,last_checked_bar,opened_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (day, number, SYMBOL, OFFSET, side, entry, sl, sl, tp1, tp2, tp3,
          ts, ts, opened.isoformat()))
    trade_id = f"{row.lastrowid:03d}"
    save_meta(conn, key, ts)
    raw_entry = entry - OFFSET
    enqueue(conn, (
        f"🔥 LỆNH {vn_side(side)} ({BOT_LABEL})\n"
        f"Cặp: {SYMBOL} (offset {OFFSET:+.3f}) | m5 ID: {trade_id}\n"
        f"Entry: {entry:.3f} (gốc {raw_entry:.3f})\n"
        f"SL: {sl:.3f} | TP1: {tp1:.3f} | TP2: {tp2:.3f}\n"
        f"Thiết lập: {signal['setup']}\n"
        f"Nến đóng: {(bar_time + M5).tz_convert(VN):%H:%M %d/%m} (VN)\n"
        "Tín hiệu mô phỏng."
    ))
    return f"Đã mở lệnh {vn_side(side)} ID {trade_id}: {signal['setup']}."


def monitor_trade(conn, trade, frame):
    if trade["symbol"] != SYMBOL or trade["price_offset"] != OFFSET:
        return f"Bỏ qua lệnh #{trade['id']:03d} (khác cấu hình symbol/offset hiện tại)."

    if frame is None or frame.empty:
        return f"Đang theo dõi lệnh #{trade['id']:03d} (chưa có nến M5 mới)."

    last_checked = pd.Timestamp(trade["last_checked_bar"])
    new_bars = frame.loc[frame.index > last_checked]
    if new_bars.empty:
        return f"Đang theo dõi lệnh #{trade['id']:03d} (chờ nến M5 đóng mới)."

    side = trade["side"]
    side_vn = vn_side(side)
    sign = 1 if side == "BUY" else -1
    entry = float(trade["entry"])
    sl = float(trade["sl"])
    tp1 = float(trade["tp1"])
    tp2 = float(trade["tp2"])
    tp3 = float(trade["tp3"])
    tp1_hit = int(trade["tp1_hit"])
    tp2_hit = int(trade["tp2_hit"])
    be_moved = int(trade["be_moved"])
    trade_id = f"{int(trade['id']):03d}"

    tp1_delta = sign * (tp1 - entry)
    tp2_delta = sign * (tp2 - entry)
    tp3_delta = sign * (tp3 - entry)
    tp1_eq_delta = 0.5 * tp1_delta if tp1_hit else 0.0

    status_notes = []

    def finalize_trade(exit_price, reason_label, bar_ts, tp3_flag=0):
        rem_delta = sign * (exit_price - entry)
        total_eq_delta = (0.5 * rem_delta) if tp1_hit else rem_delta
        if tp1_hit:
            total_eq_delta += 0.5 * tp1_delta

        outcome = "TP3" if tp3_flag else ("BE" if abs(total_eq_delta) <= 1e-9 else ("TP1+SL" if total_eq_delta > 0 else "SL"))
        closed_at = now_vn().isoformat()
        conn.execute("""
            UPDATE trades
            SET status='CLOSED',
                sl=?,
                tp1_hit=?,
                tp2_hit=?,
                tp3_hit=?,
                be_moved=?,
                last_checked_bar=?,
                closed_at=?,
                exit_price=?,
                outcome=?,
                points=?
            WHERE id=?
        """, (
            sl, tp1_hit, tp2_hit, tp3_flag,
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

        enqueue(conn, (
            f"🔒 ĐÓNG HOÀN TOÀN LỆNH {side_vn}\n"
            f"Cặp: {SYMBOL} | m5 ID: {trade_id}\n"
            f"Lý do: 🛑 {reason_label}\n"
            f"{tp1_line}\n"
            f"{rem_line}\n"
            f"TỔNG LÃI/LỖ ID {trade_id}: {badge} {fmt_pips(total_eq_delta)} Pips (quy đổi toàn lệnh)"
        ))

    latest_bar_ts = last_checked

    for bar_ts, bar in new_bars.iterrows():
        latest_bar_ts = bar_ts
        high = float(bar["High"])
        low = float(bar["Low"])

        sl_hit = (low <= sl) if sign == 1 else (high >= sl)
        if sl_hit:
            reason_label = "Chạm SL / SL Khóa Lãi" if be_moved else "Chạm SL"
            finalize_trade(sl, reason_label, bar_ts, tp3_flag=0)
            return f"Lệnh #{trade_id} đóng hoàn toàn ({reason_label}) tại {sl:.3f}."

        tp1_reached = (high >= tp1) if sign == 1 else (low <= tp1)
        if tp1_reached and not tp1_hit:
            tp1_hit = 1
            tp1_eq_delta = 0.5 * tp1_delta
            enqueue(conn, (
                f"🎯 CHỐT LÃI TP1\n"
                f"Lệnh: {side_vn} {SYMBOL} | m5 ID: {trade_id}\n"
                f"Giá TP1: {tp1:.3f}\n"
                f"Chốt 50%: {fmt_pips(tp1_delta)} Pips\n"
                f"Lãi đã ghi nhận (quy đổi toàn lệnh): {fmt_pips(tp1_eq_delta)} Pips\n"
                f"Phần còn lại 50% tiếp tục theo SL/TP2."
            ))
            status_notes.append(f"Chốt 50% TP1 ({tp1:.3f}).")

            if not be_moved:
                sl = entry
                be_moved = 1
                enqueue(conn, (
                    f"🛡️ DỜI SL HÒA VỐN\n"
                    f"Lệnh: {side_vn} {SYMBOL} | m5 ID: {trade_id}\n"
                    f"SL mới: {sl:.3f} — Phần còn lại đã khóa rủi ro."
                ))
                status_notes.append(f"Dời SL hòa vốn {sl:.3f}.")

        tp2_reached = (high >= tp2) if sign == 1 else (low <= tp2)
        if tp2_reached and not tp2_hit:
            tp2_hit = 1
            status_notes.append(f"Chạm TP2 ({tp2:.3f}).")
            enqueue(conn, (
                f"🚀 CHẠM TP2\n"
                f"Lệnh: {side_vn} {SYMBOL} | m5 ID: {trade_id}\n"
                f"Giá TP2: {tp2:.3f} ({fmt_pips(tp2_delta)} Pips)"
            ))

        tp3_reached = (high >= tp3) if sign == 1 else (low <= tp3)
        if tp3_reached:
            finalize_trade(tp3, "Đạt mục tiêu TP3", bar_ts, tp3_flag=1)
            return f"Lệnh #{trade_id} đạt TP3 tại {tp3:.3f} và đóng hoàn toàn."

    conn.execute("""
        UPDATE trades
        SET sl=?, tp1_hit=?, tp2_hit=?, be_moved=?, last_checked_bar=?
        WHERE id=?
    """, (sl, tp1_hit, tp2_hit, be_moved, latest_bar_ts.isoformat(), trade["id"]))

    if status_notes:
        return f"Lệnh #{trade_id}: " + " ".join(status_notes)
    return f"Đang mở lệnh {side_vn} #{trade_id} (Entry {entry:.3f}, SL {sl:.3f})."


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

    total = len(rows)
    closed_rows = [r for r in rows if r["status"] == "CLOSED"]
    open_rows = [r for r in rows if r["status"] == "OPEN"]
    wins = sum(1 for r in closed_rows if (r["points"] or 0.0) > 1e-9)
    losses = sum(1 for r in closed_rows if (r["points"] or 0.0) < -1e-9)
    be_count = len(closed_rows) - wins - losses
    total_points = sum(float(r["points"] or 0.0) for r in closed_rows)

    text = (
        f"📊 TỔNG KẾT NGÀY {now:%d/%m/%Y} ({BOT_LABEL})\n"
        f"Cặp: {SYMBOL} (offset {OFFSET:+.3f}) | M5/M15 (EMA9/EMA20)\n"
        f"Tổng lệnh mở: {total} | Đã đóng: {len(closed_rows)} | Đang mở: {len(open_rows)}\n"
        f"Thắng/Hòa/Thua: {wins}/{be_count}/{losses}\n"
        f"Tổng biến động (quy đổi toàn lệnh): {fmt_pips(total_points)} Pips ({total_points:+.3f})"
    )
    enqueue(conn, text)
    save_meta(conn, summary_key, now.isoformat())


def run_cycle():
    frame = fetch_bars()
    signal, reason = find_signal(frame)

    with db(write=True) as conn:
        current = active_trade(conn)
        if current is not None:
            detail = monitor_trade(conn, current, frame)
        elif signal is not None and not frame.empty:
            detail = open_trade(conn, frame.index[-1], signal)
        else:
            detail = reason or "Không có tín hiệu mới."

        maybe_send_daily_summary(conn)

        last_price_txt = f" | Giá: {float(frame['Close'].iloc[-1]):.3f}" if frame is not None and not frame.empty else ""
        scan_ts = int(time.time())
        scan_text = (
            f"📡 QUÉT {SYMBOL}{last_price_txt} ({BOT_LABEL})\n"
            f"Giờ VN: {now_vn():%H:%M:%S %d/%m/%Y}\n"
            f"Trạng thái: {detail}"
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
        open_row = active_trade(conn)
        latest_scan = meta(conn, "latest_scan_text", "Chưa có dữ liệu quét.")
        outbox_count = conn.execute("SELECT COUNT(*) FROM telegram_outbox").fetchone()[0]

    return jsonify({
        "ok": True,
        "bot": BOT_LABEL,
        "symbol": SYMBOL,
        "offset": OFFSET,
        "revision": REVISION[:12],
        "has_open_trade": open_row is not None,
        "outbox_pending": outbox_count,
        "latest_scan": latest_scan,
    })


if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
