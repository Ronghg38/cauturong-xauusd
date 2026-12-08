import os
import time
import sqlite3
import threading
import logging
from datetime import datetime, timezone, timedelta
from functools import wraps

import pandas as pd
import requests
from flask import Flask, jsonify, request

# ============================================================
# XAUUSD 5M TELEGRAM SIGNAL BOT
# Strategy: MA19 / MA59 + ATR14 + Swing10
# ============================================================

app = Flask(__name__)

# -------------------- CONFIG --------------------
def load_env_file(path=".env"):
    """Load KEY=VALUE settings without requiring python-dotenv."""
    try:
        with open(path, "r", encoding="utf-8") as file:
            for raw_line in file:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key:
                    os.environ.setdefault(key, value)
    except FileNotFoundError:
        pass

load_env_file()

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "9171863129:AAE7F87ZEhMs-oAOpK9FSHZ9fc7FDMt3vhU").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "5931570040").strip()

# Optional key protecting manual/API endpoints. Set a long random value.
API_KEY = os.getenv("API_KEY", "").strip()

GOLD_SYMBOL = os.getenv("GOLD_SYMBOL", "GC=F").strip()
GOLD_OFFSET = float(os.getenv("GOLD_OFFSET", "0.0"))

DB_PATH = os.getenv("DB_PATH", "signal_bot.db")
POLL_SECONDS = max(15, int(os.getenv("POLL_SECONDS", "60")))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "15"))

DAILY_SUMMARY_HOUR = int(os.getenv("DAILY_SUMMARY_HOUR", "21"))
DAILY_SUMMARY_MINUTE = int(os.getenv("DAILY_SUMMARY_MINUTE", "0"))

MA_SLOW_LEN = 59
MA_FAST_LEN = 19
ATR_LEN = 14
SWING_LEN = 10

SL_ATR_MULT = 1.8
TP1_ATR_MULT = 1.2
TP2_ATR_MULT = 2.4
TP3_ATR_MULT = 3.6

VN_TZ = timezone(timedelta(hours=7))
UTC = timezone.utc

db_lock = threading.RLock()
cycle_lock = threading.Lock()
worker_started = False
worker_lock = threading.Lock()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("xau_bot")


# -------------------- TIME / DB HELPERS --------------------
def now_vn():
    return datetime.now(VN_TZ)


def db_connect():
    conn = sqlite3.connect(DB_PATH, timeout=20)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=20000")
    return conn


def init_db():
    with db_lock:
        conn = db_connect()
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS active_trade (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            order_no INTEGER DEFAULT 1,
            trade_date TEXT,
            status TEXT,
            side TEXT,
            entry REAL,
            sl REAL,
            initial_sl REAL,
            tp1 REAL,
            tp2 REAL,
            tp3 REAL,
            tp1_hit INTEGER DEFAULT 0,
            tp2_hit INTEGER DEFAULT 0,
            tp3_hit INTEGER DEFAULT 0,
            be_moved INTEGER DEFAULT 0,
            bar_time TEXT,
            opened_at TEXT
        );

        CREATE TABLE IF NOT EXISTS trade_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_no INTEGER DEFAULT 1,
            trade_date TEXT,
            side TEXT,
            entry REAL,
            exit_price REAL,
            outcome TEXT,
            points REAL,
            tp1_hit INTEGER DEFAULT 0,
            tp2_hit INTEGER DEFAULT 0,
            tp3_hit INTEGER DEFAULT 0,
            closed_at TEXT
        );

        CREATE TABLE IF NOT EXISTS meta_state (
            key TEXT PRIMARY KEY,
            value TEXT
        );
        """)
        conn.commit()
        conn.close()


def get_meta(key, default=""):
    with db_lock:
        conn = db_connect()
        row = conn.execute(
            "SELECT value FROM meta_state WHERE key = ?", (key,)
        ).fetchone()
        conn.close()
        return row["value"] if row else default


def set_meta(key, value):
    with db_lock:
        conn = db_connect()
        conn.execute(
            """INSERT INTO meta_state(key, value) VALUES(?, ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (key, str(value)),
        )
        conn.commit()
        conn.close()


def get_active_trade():
    with db_lock:
        conn = db_connect()
        row = conn.execute(
            "SELECT * FROM active_trade WHERE id=1 AND status='OPEN'"
        ).fetchone()
        conn.close()
        return dict(row) if row else None


def get_next_order_no(trade_date):
    with db_lock:
        conn = db_connect()
        row = conn.execute(
            "SELECT COALESCE(MAX(order_no), 0) AS n FROM trade_history WHERE trade_date=?",
            (trade_date,),
        ).fetchone()
        max_history = int(row["n"] or 0)
        active = conn.execute(
            "SELECT order_no, trade_date, status FROM active_trade WHERE id=1"
        ).fetchone()
        max_active = 0
        if active and active["trade_date"] == trade_date and active["status"] == "OPEN":
            max_active = int(active["order_no"] or 0)
        conn.close()
        return max(max_history, max_active) + 1


def save_new_trade(order_no, trade_date, side, entry, sl, tp1, tp2, tp3, bar_time):
    opened_at = now_vn().strftime("%H:%M:%S %d/%m/%Y")
    with db_lock:
        conn = db_connect()
        conn.execute("""
            INSERT INTO active_trade (
                id, order_no, trade_date, status, side, entry, sl, initial_sl,
                tp1, tp2, tp3, tp1_hit, tp2_hit, tp3_hit, be_moved,
                bar_time, opened_at
            ) VALUES (1, ?, ?, 'OPEN', ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, 0, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                order_no=excluded.order_no,
                trade_date=excluded.trade_date,
                status='OPEN',
                side=excluded.side,
                entry=excluded.entry,
                sl=excluded.sl,
                initial_sl=excluded.initial_sl,
                tp1=excluded.tp1,
                tp2=excluded.tp2,
                tp3=excluded.tp3,
                tp1_hit=0,
                tp2_hit=0,
                tp3_hit=0,
                be_moved=0,
                bar_time=excluded.bar_time,
                opened_at=excluded.opened_at
        """, (
            order_no, trade_date, side, entry, sl, sl, tp1, tp2, tp3,
            bar_time, opened_at
        ))
        conn.commit()
        conn.close()


def update_trade_fields(**kwargs):
    allowed = {
        "status", "sl", "tp1_hit", "tp2_hit", "tp3_hit", "be_moved"
    }
    if not kwargs:
        return
    if not set(kwargs).issubset(allowed):
        raise ValueError("Có trường cập nhật giao dịch không hợp lệ.")
    assignments = ", ".join(f"{name}=?" for name in kwargs)
    with db_lock:
        conn = db_connect()
        conn.execute(
            f"UPDATE active_trade SET {assignments} WHERE id=1",
            tuple(kwargs.values()),
        )
        conn.commit()
        conn.close()


def record_closed_trade(trade, exit_price, outcome, tp3_hit_override=None):
    closed = now_vn()
    trade_date = trade.get("trade_date") or closed.strftime("%Y-%m-%d")
    points_raw = (
        float(exit_price) - float(trade["entry"])
        if trade["side"] == "BUY"
        else float(trade["entry"]) - float(exit_price)
    )
    points = 0.0 if outcome == "BE" else round(points_raw, 3)
    tp3_hit = (
        int(tp3_hit_override)
        if tp3_hit_override is not None
        else int(trade.get("tp3_hit") or 0)
    )

    with db_lock:
        conn = db_connect()
        conn.execute("""
            INSERT INTO trade_history (
                order_no, trade_date, side, entry, exit_price, outcome, points,
                tp1_hit, tp2_hit, tp3_hit, closed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            int(trade.get("order_no") or 1),
            trade_date,
            trade["side"],
            float(trade["entry"]),
            float(exit_price),
            outcome,
            points,
            int(trade.get("tp1_hit") or 0),
            int(trade.get("tp2_hit") or 0),
            tp3_hit,
            closed.strftime("%H:%M:%S"),
        ))
        conn.commit()
        conn.close()


def format_price(value):
    return f"{float(value):,.3f}"


# -------------------- TELEGRAM --------------------
_telegram_session = requests.Session()
_telegram_session.headers.update({"User-Agent": "XAUUSD-Telegram-Bot/2.0"})

def send_telegram(message, chat_id=None, bot_token=None):
    """Send Telegram message with bounded retries for temporary network failures."""
    token = (bot_token or TELEGRAM_BOT_TOKEN).strip()
    target = (chat_id or TELEGRAM_CHAT_ID).strip()
    if not token or not target:
        log.error("Thiếu TELEGRAM_BOT_TOKEN hoặc TELEGRAM_CHAT_ID.")
        return False

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": target,
        "text": message,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }

    for attempt in range(1, TELEGRAM_RETRIES + 1):
        try:
            response = _telegram_session.post(
                url, json=payload, timeout=(10, REQUEST_TIMEOUT)
            )
            if response.status_code == 429:
                try:
                    wait_seconds = int(
                        response.json().get("parameters", {}).get("retry_after", 5)
                    )
                except Exception:
                    wait_seconds = 5
                wait_seconds = min(max(wait_seconds, 1), 60)
                log.warning("Telegram giới hạn tốc độ; đợi %s giây.", wait_seconds)
                if attempt < TELEGRAM_RETRIES:
                    time.sleep(wait_seconds)
                    continue

            response.raise_for_status()
            body = response.json()
            if body.get("ok"):
                return True

            log.error("Telegram trả lỗi: %s", str(body)[:500])
        except requests.RequestException as exc:
            log.warning(
                "Gửi Telegram lần %s/%s thất bại: %s",
                attempt, TELEGRAM_RETRIES, exc
            )
        except (ValueError, TypeError) as exc:
            log.warning("Phản hồi Telegram không hợp lệ: %s", exc)

        if attempt < TELEGRAM_RETRIES:
            time.sleep(min(2 ** (attempt - 1), 12))

    log.error("Đã thử gửi Telegram %s lần nhưng vẫn thất bại.", TELEGRAM_RETRIES)
    return False


def build_summary_report(title_label="21:00", target_date=None):
    date_str = target_date or now_vn().strftime("%Y-%m-%d")
    display_date = datetime.strptime(date_str, "%Y-%m-%d").strftime("%d/%m/%Y")

    with db_lock:
        conn = db_connect()
        rows = conn.execute(
            """SELECT * FROM trade_history
               WHERE trade_date=?
               ORDER BY order_no ASC, id ASC""",
            (date_str,),
        ).fetchall()
        conn.close()
    rows = [dict(row) for row in rows]
    active = get_active_trade()

    if not rows:
        active_line = (
            f"\n• Lệnh đang mở: <b>#{active['order_no']} {active['side']}</b>"
            f" @ <code>{format_price(active['entry'])}</code>"
            if active else "\n• Lệnh đang mở: Không có"
        )
        return (
            f"📒 <b>THỐNG KÊ {title_label} — {display_date}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Chưa có lệnh nào đóng trong ngày.{active_line}"
        )

    wins = sum(r["outcome"] == "WIN" for r in rows)
    losses = sum(r["outcome"] == "LOSS" for r in rows)
    bes = sum(r["outcome"] == "BE" for r in rows)
    total = len(rows)
    win_rate = wins / total * 100
    total_points = sum(float(r["points"] or 0) for r in rows)
    sign = "+" if total_points > 0 else ""

    details = []
    for row in rows:
        outcome = row["outcome"]
        badge = "🟢 THẮNG" if outcome == "WIN" else (
            "🔴 THUA" if outcome == "LOSS" else "⚪ HÒA BE"
        )
        reached = [
            name for name, flag in (
                ("TP1", row["tp1_hit"]),
                ("TP2", row["tp2_hit"]),
                ("TP3", row["tp3_hit"]),
            ) if flag
        ]
        tp_text = f" [{', '.join(reached)}]" if reached else ""
        points = float(row["points"] or 0)
        points_text = f"{points:+.3f}"
        details.append(
            f"<b>Lệnh #{row['order_no']}</b> | {row['side']} "
            f"({row['closed_at']}) — {badge}{tp_text}: "
            f"<code>{points_text}</code> giá"
        )

    active_line = (
        f"\n• Đang chạy: <b>#{active['order_no']} {active['side']}</b>"
        f" @ <code>{format_price(active['entry'])}</code>"
        if active else ""
    )
    return (
        f"📒 <b>BẢNG THỐNG KÊ THẮNG / THUA ({title_label})</b>\n"
        f"📅 Ngày: <b>{display_date}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• Tổng lệnh đã chốt: <b>{total}</b>\n"
        f"• Thắng: <b>{wins}</b> | Thua: <b>{losses}</b> | Hòa: <b>{bes}</b>\n"
        f"• Tỷ lệ thắng: <b>{win_rate:.1f}%</b>\n"
        f"• Tổng biên độ giá: <code>{sign}{total_points:.3f}</code>"
        f"{active_line}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"<b>Chi tiết:</b>\n" + "\n".join(details)
    )


def check_daily_summary_if_due():
    now = now_vn()
    if (now.hour, now.minute) < (DAILY_SUMMARY_HOUR, DAILY_SUMMARY_MINUTE):
        return
    today = now.strftime("%Y-%m-%d")
    if get_meta("last_daily_summary_date") == today:
        return
    # Only mark as sent after Telegram confirms success.
    if send_telegram(build_summary_report(
        f"{DAILY_SUMMARY_HOUR:02d}:{DAILY_SUMMARY_MINUTE:02d}", today
    )):
        set_meta("last_daily_summary_date", today)


# -------------------- MARKET DATA / INDICATORS --------------------
def fetch_xau_5m():
    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (compatible; XAUUSDSignalBot/1.0)",
        "Accept": "application/json,text/plain,*/*",
    })

    symbols = []
    for symbol in (GOLD_SYMBOL, "XAUUSD=X", "GC=F"):
        if symbol and symbol not in symbols:
            symbols.append(symbol)

    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        for symbol in symbols:
            url = (
                f"https://{host}/v8/finance/chart/{symbol}"
                "?range=5d&interval=5m&events=div%2Csplits"
            )
            try:
                response = session.get(url, timeout=REQUEST_TIMEOUT)
                response.raise_for_status()
                data = response.json()
                result_list = (data.get("chart") or {}).get("result") or []
                if not result_list:
                    continue
                result = result_list[0]
                timestamps = result.get("timestamp") or []
                quote_list = (
                    (result.get("indicators") or {}).get("quote") or []
                )
                if not timestamps or not quote_list:
                    continue
                quote = quote_list[0]
                frame = pd.DataFrame({
                    "Open": quote.get("open"),
                    "High": quote.get("high"),
                    "Low": quote.get("low"),
                    "Close": quote.get("close"),
                }, index=pd.to_datetime(timestamps, unit="s", utc=True).tz_convert(VN_TZ))
                frame = frame.dropna().sort_index()
                if len(frame) < 80:
                    continue

                for column in ("Open", "High", "Low", "Close"):
                    frame[column] = frame[column].astype(float) + GOLD_OFFSET

                frame["ma59"] = frame["Close"].rolling(MA_SLOW_LEN).mean()
                frame["ma19"] = frame["Close"].rolling(MA_FAST_LEN).mean()

                previous_close = frame["Close"].shift(1)
                true_range = pd.concat([
                    frame["High"] - frame["Low"],
                    (frame["High"] - previous_close).abs(),
                    (frame["Low"] - previous_close).abs(),
                ], axis=1).max(axis=1)
                frame["atr"] = true_range.ewm(
                    alpha=1 / ATR_LEN, adjust=False, min_periods=ATR_LEN
                ).mean()

                frame["swing_high"] = (
                    frame["High"].rolling(SWING_LEN).max().shift(1)
                )
                frame["swing_low"] = (
                    frame["Low"].rolling(SWING_LEN).min().shift(1)
                )
                frame.attrs["symbol_used"] = symbol
                return frame
            except Exception as exc:
                log.warning("Lỗi tải %s từ %s: %s", symbol, host, exc)

    return pd.DataFrame()


# -------------------- STRATEGY --------------------
def make_signal(frame):
    """
    Entry rule used in this completed version:
    BUY  : MA19 > MA59, candle close > MA19 and breaks prior Swing10 high.
    SELL : MA19 < MA59, candle close < MA19 and breaks prior Swing10 low.

    This is a rule-based example based on the parameters supplied.
    It does not guarantee profitable trades.
    """
    if frame is None or len(frame) < 80:
        return None

    # Yahoo's last candle may still be forming. Use the prior completed candle.
    bar = frame.iloc[-2]
    if pd.isna(bar["ma19"]) or pd.isna(bar["ma59"]) or pd.isna(bar["atr"]):
        return None
    if pd.isna(bar["swing_high"]) or pd.isna(bar["swing_low"]):
        return None

    close = float(bar["Close"])
    ma_fast = float(bar["ma19"])
    ma_slow = float(bar["ma59"])
    atr = float(bar["atr"])
    swing_high = float(bar["swing_high"])
    swing_low = float(bar["swing_low"])

    if atr <= 0:
        return None

    if ma_fast > ma_slow and close > ma_fast and close > swing_high:
        side = "BUY"
        # Keep SL beyond both the ATR stop and the recent swing low.
        sl = min(close - SL_ATR_MULT * atr, swing_low)
        tp1 = close + TP1_ATR_MULT * atr
        tp2 = close + TP2_ATR_MULT * atr
        tp3 = close + TP3_ATR_MULT * atr
    elif ma_fast < ma_slow and close < ma_fast and close < swing_low:
        side = "SELL"
        sl = max(close + SL_ATR_MULT * atr, swing_high)
        tp1 = close - TP1_ATR_MULT * atr
        tp2 = close - TP2_ATR_MULT * atr
        tp3 = close - TP3_ATR_MULT * atr
    else:
        return None

    return {
        "side": side,
        "entry": close,
        "sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "tp3": tp3,
        "atr": atr,
        "bar_time": str(bar.name),
        "ma19": ma_fast,
        "ma59": ma_slow,
        "swing_high": swing_high,
        "swing_low": swing_low,
    }


def signal_message(order_no, signal):
    side = signal["side"]
    emoji = "🟢" if side == "BUY" else "🔴"
    return (
        f"{emoji} <b>TÍN HIỆU {side} — XAUUSD 5M</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• Lệnh: <b>#{order_no}</b>\n"
        f"• Entry tham chiếu: <code>{format_price(signal['entry'])}</code>\n"
        f"• Stop Loss: <code>{format_price(signal['sl'])}</code>\n"
        f"• TP1: <code>{format_price(signal['tp1'])}</code>\n"
        f"• TP2: <code>{format_price(signal['tp2'])}</code>\n"
        f"• TP3: <code>{format_price(signal['tp3'])}</code>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• MA19: <code>{format_price(signal['ma19'])}</code>\n"
        f"• MA59: <code>{format_price(signal['ma59'])}</code>\n"
        f"• ATR14: <code>{format_price(signal['atr'])}</code>\n"
        f"• Thời gian nến: <code>{signal['bar_time']}</code>\n"
        f"⚠️ Tín hiệu tham khảo, cần xác nhận spread và khớp lệnh thực tế."
    )


# -------------------- TRADE MONITOR --------------------
def close_trade(trade, exit_price, outcome, reason, tp3_hit_override=None):
    record_closed_trade(
        trade, exit_price, outcome, tp3_hit_override=tp3_hit_override
    )
    update_trade_fields(status="CLOSED")
    side = trade["side"]
    send_telegram(
        f"🏁 <b>ĐÓNG LỆNH #{trade['order_no']} — {side}</b>\n"
        f"• Kết quả: <b>{outcome}</b>\n"
        f"• Lý do: {reason}\n"
        f"• Entry: <code>{format_price(trade['entry'])}</code>\n"
        f"• Giá đóng: <code>{format_price(exit_price)}</code>\n"
        f"• Biên độ: <code>{(float(exit_price)-float(trade['entry']))*(1 if side=='BUY' else -1):+.3f}</code>"
    )


def monitor_active_trade(frame):
    trade = get_active_trade()
    if not trade or frame is None or len(frame) < 3:
        return "Không có lệnh đang mở."

    # Only inspect a fully closed candle. Do not use the currently forming candle.
    bar = frame.iloc[-2]
    bar_time = str(bar.name)
    if bar_time == trade.get("bar_time"):
        # A new trade is opened on this candle; don't count its pre-entry range.
        return "Lệnh mới mở trên nến này; bắt đầu theo dõi từ nến kế tiếp."

    high = float(bar["High"])
    low = float(bar["Low"])
    close = float(bar["Close"])
    entry = float(trade["entry"])
    sl = float(trade["sl"])
    tp1 = float(trade["tp1"])
    tp2 = float(trade["tp2"])
    tp3 = float(trade["tp3"])
    order_no = int(trade["order_no"])
    side = trade["side"]

    # Conservative candle rule: if SL and a target are both inside the same
    # candle range, count SL first because OHLC data cannot reveal the path.
    if side == "BUY":
        if low <= sl:
            outcome = "BE" if trade["be_moved"] else "LOSS"
            close_trade(trade, sl, outcome,
                        "Chạm SL" if outcome == "LOSS" else "Chạm SL hòa vốn")
            return f"Lệnh #{order_no} BUY đóng tại SL ({outcome})."

        if not trade["tp1_hit"] and high >= tp1:
            update_trade_fields(tp1_hit=1)
            trade["tp1_hit"] = 1
            send_telegram(
                f"✅ <b>LỆNH #{order_no} — CHẠM TP1 (BUY)</b>\n"
                f"• TP1: <code>{format_price(tp1)}</code>\n"
                f"• Mục tiêu tiếp: TP2 <code>{format_price(tp2)}</code> | "
                f"TP3 <code>{format_price(tp3)}</code>"
            )

        if not trade["tp2_hit"] and high >= tp2:
            update_trade_fields(tp2_hit=1, sl=entry, be_moved=1)
            trade["tp2_hit"] = 1
            trade["sl"] = entry
            trade["be_moved"] = 1
            send_telegram(
                f"🎯 <b>LỆNH #{order_no} — CHẠM TP2 & DỜI SL VỀ BE</b>\n"
                f"• TP2: <code>{format_price(tp2)}</code>\n"
                f"• SL mới: <code>{format_price(entry)}</code>\n"
                f"• TP3: <code>{format_price(tp3)}</code>"
            )

        if not trade["tp3_hit"] and high >= tp3:
            trade["tp3_hit"] = 1
            close_trade(trade, tp3, "WIN", "Đạt mục tiêu TP3", 1)
            return f"Lệnh #{order_no} BUY đạt TP3."

    else:  # SELL
        if high >= sl:
            outcome = "BE" if trade["be_moved"] else "LOSS"
            close_trade(trade, sl, outcome,
                        "Chạm SL" if outcome == "LOSS" else "Chạm SL hòa vốn")
            return f"Lệnh #{order_no} SELL đóng tại SL ({outcome})."

        if not trade["tp1_hit"] and low <= tp1:
            update_trade_fields(tp1_hit=1)
            trade["tp1_hit"] = 1
            send_telegram(
                f"✅ <b>LỆNH #{order_no} — CHẠM TP1 (SELL)</b>\n"
                f"• TP1: <code>{format_price(tp1)}</code>\n"
                f"• Mục tiêu tiếp: TP2 <code>{format_price(tp2)}</code> | "
                f"TP3 <code>{format_price(tp3)}</code>"
            )

        if not trade["tp2_hit"] and low <= tp2:
            update_trade_fields(tp2_hit=1, sl=entry, be_moved=1)
            trade["tp2_hit"] = 1
            trade["sl"] = entry
            trade["be_moved"] = 1
            send_telegram(
                f"🎯 <b>LỆNH #{order_no} — CHẠM TP2 & DỜI SL VỀ BE</b>\n"
                f"• TP2: <code>{format_price(tp2)}</code>\n"
                f"• SL mới: <code>{format_price(entry)}</code>\n"
                f"• TP3: <code>{format_price(tp3)}</code>"
            )

        if not trade["tp3_hit"] and low <= tp3:
            trade["tp3_hit"] = 1
            close_trade(trade, tp3, "WIN", "Đạt mục tiêu TP3", 1)
            return f"Lệnh #{order_no} SELL đạt TP3."

    return f"Lệnh #{order_no} {side} vẫn đang chạy. Giá đóng nến: {format_price(close)}"


# -------------------- MAIN SCAN CYCLE --------------------
def process_market_cycle():
    if not cycle_lock.acquire(blocking=False):
        return "Chu kỳ trước vẫn đang xử lý."
    try:
        check_daily_summary_if_due()
        frame = fetch_xau_5m()
        if frame is None or frame.empty or len(frame) < 80:
            count = 0 if frame is None else len(frame)
            return f"Chưa tải đủ dữ liệu nến 5m ({count}/80)."

        # Always manage an existing trade before considering a new signal.
        active = get_active_trade()
        if active:
            return monitor_active_trade(frame)

        signal = make_signal(frame)
        if not signal:
            return "Chưa có tín hiệu đủ điều kiện."

        # Avoid repeated signal for the same completed candle, including after restart.
        last_signal_bar = get_meta("last_signal_bar")
        if signal["bar_time"] == last_signal_bar:
            return "Đã xử lý tín hiệu của nến này."

        today = now_vn().strftime("%Y-%m-%d")
        order_no = get_next_order_no(today)

        # Save first, then notify. This avoids duplicate orders if Telegram is down.
        save_new_trade(
            order_no, today, signal["side"], signal["entry"], signal["sl"],
            signal["tp1"], signal["tp2"], signal["tp3"], signal["bar_time"]
        )
        set_meta("last_signal_bar", signal["bar_time"])
        sent = send_telegram(signal_message(order_no, signal))
        if not sent:
            log.error("Đã lưu lệnh #%s nhưng Telegram chưa gửi được thông báo.", order_no)
            return f"Đã lưu lệnh #{order_no}, nhưng gửi Telegram thất bại."
        return f"Đã tạo và gửi tín hiệu {signal['side']} lệnh #{order_no}."
    except Exception:
        log.exception("Lỗi process_market_cycle")
        return "Có lỗi khi quét thị trường; xem log máy chủ."
    finally:
        cycle_lock.release()


# -------------------- FLASK API --------------------
def require_api_key(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        if not API_KEY:
            return jsonify({
                "ok": False,
                "error": "API_KEY chưa được cấu hình; endpoint này đang bị khóa."
            }), 503
        supplied = request.headers.get("X-API-Key", "")
        if supplied != API_KEY:
            return jsonify({"ok": False, "error": "Unauthorized"}), 401
        return func(*args, **kwargs)
    return wrapper


@app.get("/")
def home():
    return jsonify({
        "name": "XAUUSD 5m Telegram Signal Bot",
        "status": "running",
        "timezone": "Asia/Ho_Chi_Minh",
        "routes": ["/health", "/status", "/run"],
    })


@app.get("/health")
def health():
    return jsonify({
        "ok": True,
        "time_vn": now_vn().isoformat(),
        "telegram_configured": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
        "symbol": GOLD_SYMBOL,
    })


@app.get("/status")
@require_api_key
def status():
    trade = get_active_trade()
    return jsonify({
        "ok": True,
        "active_trade": trade,
        "last_signal_bar": get_meta("last_signal_bar"),
        "last_daily_summary_date": get_meta("last_daily_summary_date"),
    })


@app.post("/run")
@require_api_key
def run_now():
    result = process_market_cycle()
    return jsonify({"ok": True, "result": result})


# -------------------- BACKGROUND WORKER --------------------
def enable_android_wake_lock():
    """Ask Termux to keep the CPU awake; harmless outside Termux."""
    if not ANDROID_KEEP_AWAKE:
        return
    try:
        import shutil
        import subprocess
        if shutil.which("termux-wake-lock"):
            subprocess.run(
                ["termux-wake-lock"],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=5,
            )
            log.info("Đã yêu cầu Termux giữ CPU thức.")
        else:
            log.info("Không thấy termux-wake-lock; bỏ qua (không chạy trong Termux?).")
    except Exception:
        log.exception("Không bật được Termux wake lock.")

def background_worker():
    log.info("Background worker started; interval=%s seconds.", POLL_SECONDS)
    while True:
        started = time.monotonic()
        try:
            result = process_market_cycle()
            log.info("Market cycle: %s", result)
        except Exception:
            log.exception("Background worker error")
        # Keep the configured polling interval even if a cycle takes time.
        elapsed = time.monotonic() - started
        time.sleep(max(1, POLL_SECONDS - elapsed))


def start_background_worker():
    global worker_started
    with worker_lock:
        if worker_started:
            return
        worker_started = True
        thread = threading.Thread(
            target=background_worker,
            name="xau-market-worker",
            daemon=True,
        )
        thread.start()


# Initialize database on import.
init_db()
enable_android_wake_lock()

# Set RUN_BACKGROUND=0 if the platform uses multiple web workers or an external scheduler.
if os.getenv("RUN_BACKGROUND", "1").strip().lower() in ("1", "true", "yes", "on"):
    start_background_worker()


if __name__ == "__main__":
    # For a single-process deployment. Do not enable Flask's reloader because it
    # can start the background worker twice.
    app.run(
        host=os.getenv("HOST", "0.0.0.0"),
        port=int(os.getenv("PORT", "5000")),
        debug=False,
        use_reloader=False,
        threaded=True,
    )
