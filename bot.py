import hmac
import logging
import math
import os
import shutil
import sqlite3
import subprocess
import threading
import time
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from functools import wraps
from urllib.parse import quote

import pandas as pd
import requests
from flask import Flask, jsonify, request


# ============================================================
# CONFIG
# ============================================================

def load_env_file(path=".env"):
    """Đọc .env; ưu tiên biến môi trường đã đặt trên nền tảng deploy."""
    try:
        with open(path, encoding="utf-8") as file:
            for raw_line in file:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue

                key, value = (part.strip() for part in line.split("=", 1))
                if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                    value = value[1:-1]

                if key:
                    os.environ.setdefault(key, value)
    except FileNotFoundError:
        pass


def env_flag(name, default="0"):
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


def env_int(name, default, minimum, maximum):
    value = int(os.getenv(name, str(default)))
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} phải nằm trong khoảng {minimum}–{maximum}.")
    return value


load_env_file()

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "9171863129:AAE7F87ZEhMs-oAOpK9FSHZ9fc7FDMt3vhU").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "5931570040").strip()
API_KEY = os.getenv("API_KEY", "").strip()

GOLD_SYMBOL = os.getenv("GOLD_SYMBOL", "GC=F").strip()
GOLD_OFFSET = float(os.getenv("GOLD_OFFSET", "0"))
if not GOLD_SYMBOL or not math.isfinite(GOLD_OFFSET):
    raise ValueError("GOLD_SYMBOL hoặc GOLD_OFFSET không hợp lệ.")

# Dùng DB mới để không ghi đè schema hoặc lịch sử của bot cũ.
DB_PATH = os.getenv("DB_PATH", "signal_bot_v2.db")
POLL_SECONDS = env_int("POLL_SECONDS", 60, 15, 3600)
REQUEST_TIMEOUT = env_int("REQUEST_TIMEOUT", 10, 2, 60)
MAX_SIGNAL_AGE_MINUTES = env_int("MAX_SIGNAL_AGE_MINUTES", 10, 1, 120)
DAILY_SUMMARY_HOUR = env_int("DAILY_SUMMARY_HOUR", 21, 0, 23)
DAILY_SUMMARY_MINUTE = env_int("DAILY_SUMMARY_MINUTE", 0, 0, 59)

UTC = timezone.utc
VN_TZ = timezone(timedelta(hours=7))
BAR_DURATION = pd.Timedelta(minutes=5)
CLOSE_GRACE = pd.Timedelta(seconds=10)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("gold_signal_bot")

app = Flask(__name__)
cycle_lock = threading.Lock()


def now_vn():
    return datetime.now(VN_TZ)


def price(value):
    return f"{float(value):,.3f}"


def telegram_configured():
    return bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)


# ============================================================
# SQLITE
# ============================================================

@contextmanager
def database(write=False):
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=10000")

        with conn:
            if write:
                conn.execute("BEGIN IMMEDIATE")
            yield conn


def init_db():
    with database() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY,
            trade_date TEXT NOT NULL,
            order_no INTEGER NOT NULL,
            symbol TEXT NOT NULL,
            price_offset REAL NOT NULL,
            side TEXT NOT NULL CHECK (side IN ('BUY', 'SELL')),
            status TEXT NOT NULL DEFAULT 'OPEN'
                CHECK (status IN ('OPEN', 'CLOSED')),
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
            UNIQUE (trade_date, order_no)
        );

        CREATE UNIQUE INDEX IF NOT EXISTS one_open_trade
            ON trades(status) WHERE status = 'OPEN';

        CREATE INDEX IF NOT EXISTS trades_closed_at
            ON trades(closed_at);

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


def get_meta(conn, key):
    row = conn.execute(
        "SELECT value FROM meta_state WHERE key = ?", (key,)
    ).fetchone()
    return row["value"] if row else None


def set_meta(conn, key, value):
    conn.execute(
        """INSERT INTO meta_state(key, value) VALUES (?, ?)
           ON CONFLICT(key) DO UPDATE SET value = excluded.value""",
        (key, str(value)),
    )


def get_active_trade(conn):
    row = conn.execute(
        "SELECT * FROM trades WHERE status = 'OPEN' LIMIT 1"
    ).fetchone()
    return dict(row) if row else None


def enqueue(conn, message):
    conn.execute(
        "INSERT INTO telegram_outbox(message) VALUES (?)",
        (message,),
    )


# ============================================================
# TELEGRAM
# ============================================================

def telegram_attempt(message):
    """Trả về (gửi thành công, số giây chờ tối thiểu, lý do lỗi)."""
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

    try:
        response = requests.post(
            url,
            json={"chat_id": TELEGRAM_CHAT_ID, "text": message},
            timeout=(5, REQUEST_TIMEOUT),
            allow_redirects=False,
        )

        if response.status_code == 200 and response.json().get("ok") is True:
            return True, 0, ""

        if response.status_code == 429:
            try:
                delay = int(response.json()["parameters"]["retry_after"])
            except (ValueError, KeyError, TypeError):
                delay = 30
            return False, max(1, delay), "HTTP 429"

        if 400 <= response.status_code < 500:
            return False, 300, f"HTTP {response.status_code}"

        return False, 0, f"HTTP {response.status_code}"

    except (requests.RequestException, ValueError, AttributeError) as exc:
        # Không log nội dung exception vì có thể chứa URL kèm token.
        return False, 0, type(exc).__name__


def flush_outbox(limit=6):
    """Gửi theo thứ tự. Tin lỗi được giữ trong DB để thử lại sau."""
    if not telegram_configured():
        return 0

    sent = 0

    for _ in range(limit):
        with database() as conn:
            row = conn.execute(
                "SELECT * FROM telegram_outbox ORDER BY id LIMIT 1"
            ).fetchone()

        if row is None or row["next_attempt_at"] > int(time.time()):
            break

        ok, retry_after, reason = telegram_attempt(row["message"])

        with database(write=True) as conn:
            if ok:
                conn.execute(
                    "DELETE FROM telegram_outbox WHERE id = ?", (row["id"],)
                )
            else:
                attempts = row["attempts"] + 1
                backoff = min(900, 15 * 2 ** min(attempts - 1, 6))
                retry_at = int(time.time()) + max(backoff, retry_after)

                conn.execute(
                    """UPDATE telegram_outbox
                       SET attempts = ?, next_attempt_at = ?
                       WHERE id = ?""",
                    (attempts, retry_at, row["id"]),
                )

        if not ok:
            log.warning("Chưa gửi được tin #%s (%s); sẽ thử lại.",
                        row["id"], reason)
            break

        sent += 1

    return sent


# ============================================================
# DỮ LIỆU NẾN VÀ CHỈ BÁO
# ============================================================

def fetch_closed_bars():
    columns = ("Open", "High", "Low", "Close")
    symbol = quote(GOLD_SYMBOL, safe="")

    # Có thể đổi host nếu một host lỗi, nhưng không tự đổi mã giá.
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        try:
            response = requests.get(
                f"https://{host}/v8/finance/chart/{symbol}",
                params={"range": "5d", "interval": "5m"},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=(5, REQUEST_TIMEOUT),
            )
            response.raise_for_status()
            result = response.json()["chart"]["result"][0]

            timestamps = result["timestamp"]
            values = result["indicators"]["quote"][0]
            if not timestamps:
                continue

            frame = pd.DataFrame(
                {name: values[name.lower()] for name in columns},
                index=pd.to_datetime(timestamps, unit="s", utc=True),
            )
            for name in columns:
                frame[name] = pd.to_numeric(frame[name], errors="coerce")

            frame = frame.replace([float("inf"), float("-inf")], float("nan"))
            frame = frame.dropna().sort_index()
            frame = frame.loc[~frame.index.duplicated(keep="last")]

            valid = (
                (frame["High"] >= frame[["Open", "Close"]].max(axis=1))
                & (frame["Low"] <= frame[["Open", "Close"]].min(axis=1))
            )
            cutoff = pd.Timestamp.now(tz=UTC) - BAR_DURATION - CLOSE_GRACE
            frame = frame.loc[valid & (frame.index <= cutoff)].copy()
            if frame.empty:
                continue

            for name in columns:
                frame[name] += GOLD_OFFSET

            return frame

        except (requests.RequestException, KeyError, IndexError,
                TypeError, ValueError, AttributeError) as exc:
            log.warning("Không đọc được dữ liệu %s từ %s (%s).",
                        GOLD_SYMBOL, host, type(exc).__name__)

    return pd.DataFrame()


def make_signal(frame):
    if len(frame) < 80:
        return None

    close = frame["Close"]
    previous_close = close.shift(1)

    ma19 = close.rolling(19).mean().iloc[-1]
    ma59 = close.rolling(59).mean().iloc[-1]

    true_range = pd.concat(
        [
            frame["High"] - frame["Low"],
            (frame["High"] - previous_close).abs(),
            (frame["Low"] - previous_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    atr = true_range.ewm(
        alpha=1 / 14, adjust=False, min_periods=14
    ).mean().iloc[-1]

    # shift(1): Swing10 chỉ lấy 10 nến trước nến tín hiệu.
    swing_high = frame["High"].rolling(10).max().shift(1).iloc[-1]
    swing_low = frame["Low"].rolling(10).min().shift(1).iloc[-1]
    entry = float(close.iloc[-1])

    if not all(math.isfinite(v) for v in (entry, ma19, ma59, atr,
                                          swing_high, swing_low)) or atr <= 0:
        return None

    if ma19 > ma59 and entry > ma19 and entry > swing_high:
        side, direction = "BUY", 1
        sl = min(entry - 1.8 * atr, swing_low)
    elif ma19 < ma59 and entry < ma19 and entry < swing_low:
        side, direction = "SELL", -1
        sl = max(entry + 1.8 * atr, swing_high)
    else:
        return None

    return {
        "bar_time": frame.index[-1].isoformat(),
        "side": side,
        "entry": entry,
        "sl": float(sl),
        "tp1": float(entry + direction * 1.2 * atr),
        "tp2": float(entry + direction * 2.4 * atr),
        "tp3": float(entry + direction * 3.6 * atr),
        "ma19": float(ma19),
        "ma59": float(ma59),
        "atr": float(atr),
    }


# ============================================================
# MỞ VÀ THEO DÕI LỆNH MÔ PHỎNG
# ============================================================

def open_signal(conn, signal):
    key = f"last_signal_bar:{GOLD_SYMBOL}"
    previous = get_meta(conn, key)
    if previous and pd.Timestamp(signal["bar_time"]) <= pd.Timestamp(previous):
        return "Nến tín hiệu đã được xử lý."

    opened = now_vn()
    day = opened.date().isoformat()
    number = conn.execute(
        """SELECT COALESCE(MAX(order_no), 0) + 1
           FROM trades WHERE trade_date = ?""",
        (day,),
    ).fetchone()[0]

    conn.execute(
        """INSERT INTO trades (
               trade_date, order_no, symbol, price_offset, side,
               entry, initial_sl, sl, tp1, tp2, tp3,
               bar_time, last_checked_bar, opened_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            day, number, GOLD_SYMBOL, GOLD_OFFSET, signal["side"],
            signal["entry"], signal["sl"], signal["sl"],
            signal["tp1"], signal["tp2"], signal["tp3"],
            signal["bar_time"], signal["bar_time"], opened.isoformat(),
        ),
    )
    set_meta(conn, key, signal["bar_time"])

    close_time = (pd.Timestamp(signal["bar_time"]) + BAR_DURATION).tz_convert(VN_TZ)
    enqueue(
        conn,
        f"🔔 TÍN HIỆU {signal['side']} — {GOLD_SYMBOL} 5M\n"
        f"Lệnh #{number} | {day}\n"
        f"Entry tham chiếu: {price(signal['entry'])}\n"
        f"SL: {price(signal['sl'])}\n"
        f"TP1: {price(signal['tp1'])} | TP2: {price(signal['tp2'])}\n"
        f"TP3: {price(signal['tp3'])}\n"
        f"MA19: {price(signal['ma19'])} | MA59: {price(signal['ma59'])}\n"
        f"ATR14: {price(signal['atr'])}\n"
        f"Nến đóng: {close_time:%H:%M %d/%m/%Y} (VN)\n"
        "Tín hiệu tham khảo, không phải giá khớp thực tế.",
    )
    return f"Đã lưu lệnh #{number} {signal['side']} và xếp thông báo."


def monitor_active_trade(conn, trade, frame):
    if trade["symbol"] != GOLD_SYMBOL or trade["price_offset"] != GOLD_OFFSET:
        return "Đang có lệnh mở với mã hoặc offset khác; hãy khôi phục cấu hình cũ."

    cursor = pd.Timestamp(trade["last_checked_bar"])
    if cursor not in frame.index:
        return "Không tìm thấy nến theo dõi cuối; cần đối chiếu dữ liệu lệnh mở."

    pending = frame.loc[frame.index > cursor]
    if pending.empty:
        return "Chưa có nến đóng mới cho lệnh đang mở."

    number = trade["order_no"]
    label = f"#{number} {trade['side']} ({trade['symbol']})"
    direction = 1 if trade["side"] == "BUY" else -1

    outcome = exit_price = closed_at = points = None

    for bar_time, bar in pending.iterrows():
        trade["last_checked_bar"] = bar_time.isoformat()

        favorable = float(bar["High"] if direction == 1 else bar["Low"])
        adverse = float(bar["Low"] if direction == 1 else bar["High"])

        # Nếu OHLC chạm cả SL hiện hành và TP, ưu tiên SL.
        if direction * (adverse - trade["sl"]) <= 0:
            exit_price = trade["sl"]
            outcome = "BE" if trade["be_moved"] else "LOSS"
            break

        for level in ("tp1", "tp2", "tp3"):
            flag = f"{level}_hit"
            if trade[flag] or direction * (favorable - trade[level]) < 0:
                continue

            trade[flag] = 1
            if level == "tp1":
                enqueue(conn, f"✅ Lệnh {label}: chạm TP1 tại {price(trade[level])}.")
            elif level == "tp2":
                trade["sl"] = trade["entry"]
                trade["be_moved"] = 1
                enqueue(
                    conn,
                    f"🎯 Lệnh {label}: chạm TP2 tại {price(trade[level])}.\n"
                    f"SL về {price(trade['entry'])} từ nến kế tiếp.",
                )
            else:
                exit_price, outcome = trade[level], "WIN"

        # Không kiểm tra lại SL mới bằng biên độ của chính nến TP2.
        if outcome:
            break

    if outcome:
        close_time = (bar_time + BAR_DURATION).tz_convert(VN_TZ)
        closed_at = close_time.isoformat()
        points = round(direction * (exit_price - trade["entry"]), 3)
        enqueue(
            conn,
            f"🏁 ĐÓNG LỆNH {label}: {outcome}\n"
            f"Entry: {price(trade['entry'])} | Giá đóng mô phỏng: {price(exit_price)}\n"
            f"Biên độ: {points:+.3f} | Nến đóng: {close_time:%H:%M %d/%m/%Y} (VN)",
        )

    conn.execute(
        """UPDATE trades
           SET status = ?, sl = ?, tp1_hit = ?, tp2_hit = ?,
               tp3_hit = ?, be_moved = ?, last_checked_bar = ?,
               closed_at = ?, exit_price = ?, outcome = ?, points = ?
           WHERE id = ?""",
        (
            "CLOSED" if outcome else "OPEN", trade["sl"],
            trade["tp1_hit"], trade["tp2_hit"], trade["tp3_hit"],
            trade["be_moved"], trade["last_checked_bar"],
            closed_at, exit_price, outcome, points, trade["id"],
        ),
    )
    return f"Lệnh {label}: {outcome or 'đang theo dõi'}."


def scan_market():
    frame = fetch_closed_bars()
    if frame.empty:
        return "Không lấy được nến 5 phút đã đóng."

    with database(write=True) as conn:
        trade = get_active_trade(conn)
        if trade:
            return monitor_active_trade(conn, trade, frame)

        if len(frame) < 80:
            return f"Chưa đủ nến để tìm tín hiệu ({len(frame)}/80)."

        latest_close = frame.index[-1] + BAR_DURATION
        age = pd.Timestamp.now(tz=UTC) - latest_close
        if age > pd.Timedelta(minutes=MAX_SIGNAL_AGE_MINUTES):
            return "Nến mới nhất đã quá cũ; bỏ qua mở lệnh mới."

        signal = make_signal(frame)
        if not signal:
            return "Chưa có tín hiệu đủ điều kiện."

        return open_signal(conn, signal)


# ============================================================
# THỐNG KÊ GIỜ VIỆT NAM
# ============================================================

def queue_daily_summary():
    current = now_vn()
    cutoff = current.replace(
        hour=DAILY_SUMMARY_HOUR, minute=DAILY_SUMMARY_MINUTE,
        second=0, microsecond=0,
    )
    if current < cutoff:
        return

    day = current.date().isoformat()
    start = current.replace(hour=0, minute=0, second=0, microsecond=0)

    with database(write=True) as conn:
        if get_meta(conn, "last_daily_summary_date") == day:
            return

        rows = conn.execute(
            """SELECT * FROM trades
               WHERE closed_at >= ? AND closed_at <= ?
               ORDER BY closed_at, id""",
            (start.isoformat(), cutoff.isoformat()),
        ).fetchall()

        wins = sum(row["outcome"] == "WIN" for row in rows)
        losses = sum(row["outcome"] == "LOSS" for row in rows)
        breakevens = sum(row["outcome"] == "BE" for row in rows)
        total = len(rows)
        win_rate = 100 * wins / total if total else 0
        points = sum(row["points"] for row in rows)

        lines = [
            f"📒 THỐNG KÊ ĐẾN {cutoff:%H:%M} — {current:%d/%m/%Y} (VN)",
            f"Đóng: {total} | Thắng: {wins} | Thua: {losses} | Hòa: {breakevens}",
            f"Tỷ lệ thắng: {win_rate:.1f}% | Biên độ mô phỏng: {points:+.3f}",
        ]

        if rows:
            lines.append("Lệnh đóng gần nhất:")
            for row in rows[-10:]:
                closed_time = datetime.fromisoformat(row["closed_at"])
                lines.append(
                    f"• #{row['order_no']} {row['side']} {row['symbol']} "
                    f"{closed_time:%H:%M} — {row['outcome']} ({row['points']:+.3f})"
                )

        active = get_active_trade(conn)
        if active:
            lines.append(
                f"Đang mở lúc lập báo cáo: #{active['order_no']} "
                f"{active['side']} {active['symbol']} @ {price(active['entry'])}"
            )

        enqueue(conn, "\n".join(lines))
        # Chỉ xếp một báo cáo/ngày. Nếu gửi lỗi, tin vẫn nằm trong hàng đợi.
        set_meta(conn, "last_daily_summary_date", day)


# ============================================================
# CHU KỲ QUÉT VÀ FLASK
# ============================================================

def process_market_cycle():
    if not cycle_lock.acquire(blocking=False):
        return {"ok": False, "result": "Chu kỳ trước vẫn đang chạy."}, 409

    try:
        if not telegram_configured():
            return {"ok": False, "result": "Chưa cấu hình Telegram."}, 503

        try:
            result = scan_market()
            error = False
        except Exception:
            log.exception("Lỗi quét thị trường.")
            result = "Lỗi quét thị trường; kiểm tra log."
            error = True

        # Vẫn xử lý thống kê và tin đang chờ nếu nguồn nến gặp lỗi.
        queue_daily_summary()
        sent = flush_outbox()

        return {
            "ok": not error,
            "result": result,
            "telegram_sent_this_cycle": sent,
        }, (500 if error else 200)

    except Exception:
        log.exception("Lỗi chu kỳ bot.")
        return {"ok": False, "result": "Lỗi chu kỳ bot; kiểm tra log."}, 500

    finally:
        cycle_lock.release()


def require_api_key(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        if not API_KEY:
            return jsonify(ok=False, error="Chức năng này chưa được mở khóa."), 503

        supplied = request.headers.get("X-API-Key", "")
        if not hmac.compare_digest(supplied.encode(), API_KEY.encode()):
            return jsonify(ok=False, error="Không có quyền truy cập."), 401

        return func(*args, **kwargs)

    return wrapper


@app.get("/")
def home():
    return jsonify(
        name="Gold 5m Telegram Signal Bot",
        symbol=GOLD_SYMBOL,
        timezone="Asia/Ho_Chi_Minh",
        routes=["/health", "/status", "/run"],
    )


@app.get("/health")
def health():
    try:
        with database() as conn:
            conn.execute("SELECT 1 FROM trades LIMIT 1").fetchone()
    except sqlite3.Error:
        log.exception("Kiểm tra SQLite thất bại.")
        return jsonify(ok=False, error="Không đọc được cơ sở dữ liệu."), 503

    return jsonify(
        ok=True,
        time_vn=now_vn().isoformat(),
        symbol=GOLD_SYMBOL,
        telegram_configured=telegram_configured(),
    )


@app.get("/status")
@require_api_key
def status():
    with database() as conn:
        return jsonify(
            ok=True,
            active_trade=get_active_trade(conn),
            last_signal_bar=get_meta(conn, f"last_signal_bar:{GOLD_SYMBOL}"),
            last_daily_summary_queued_date=get_meta(conn, "last_daily_summary_date"),
            pending_telegram=conn.execute(
                "SELECT COUNT(*) FROM telegram_outbox"
            ).fetchone()[0],
        )


@app.post("/run")
@require_api_key
def run_now():
    body, status_code = process_market_cycle()
    return jsonify(body), status_code


def enable_termux_wake_lock():
    if not env_flag("ANDROID_KEEP_AWAKE"):
        return

    executable = shutil.which("termux-wake-lock")
    if not executable:
        log.warning("Không tìm thấy termux-wake-lock.")
        return

    try:
        subprocess.run([executable], check=True, timeout=5)
    except (OSError, subprocess.SubprocessError) as exc:
        log.warning("Không bật được Termux wake lock (%s).", type(exc).__name__)


def background_worker():
    log.info("Bắt đầu quét %s mỗi %s giây.", GOLD_SYMBOL, POLL_SECONDS)
    while True:
        started = time.monotonic()
        result, _ = process_market_cycle()
        log.info("%s | Telegram đã gửi: %s",
                 result["result"], result.get("telegram_sent_this_cycle", 0))
        time.sleep(max(1, POLL_SECONDS - (time.monotonic() - started)))


# Gunicorn nạp bot:app tại đây. Chỉ chạy một tiến trình khi bật quét nền.
init_db()

if env_flag("RUN_BACKGROUND", "1"):
    enable_termux_wake_lock()
    threading.Thread(
        target=background_worker,
        name="gold-market-worker",
        daemon=True,
    ).start()


if __name__ == "__main__":
    app.run(
        host=os.getenv("HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "5000")),
        debug=False,
        use_reloader=False,
        threaded=True,
    )
