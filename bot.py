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


TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "9171863129:AAE7F87ZEhMs-oAOpK9FSHZ9fc7FDMt3vhU").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "5931570040").strip()
BOT_LABEL = os.getenv("BOT_LABEL", "").strip() or "CẬU TƯ RONG"
SYMBOL = os.getenv("GOLD_SYMBOL", "GC=F").strip()
OFFSET = float(os.getenv("GOLD_OFFSET", "0"))
PIP_SIZE = float(os.getenv("PIP_SIZE", "0.01"))
DB_PATH = os.getenv("DB_PATH", "signal_bot_v3.db")

BACKGROUND = flag("RUN_BACKGROUND", "1")
COMMANDS = flag("TELEGRAM_COMMANDS", "1")
BREAKOUT = flag("ENABLE_BREAKOUT", "1")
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
    or hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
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
            "✅ BOT ĐÃ CẬP NHẬT CODE\n"
            f"Bot: {BOT_LABEL}\nPhiên bản: {REVISION[:12]}\n"
            f"Đang theo dõi: {SYMBOL} | M5\n"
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


# ==================== CHIẾN LƯỢC M15 + M5 ====================

def ema(series, length):
    return series.ewm(span=length, adjust=False, min_periods=length).mean()


def find_signal(frame):
    """Ưu tiên M5; xét thêm tín hiệu M15 khi vừa đóng một nến M15."""
    if frame is None or len(frame) < 180:
        count = 0 if frame is None else len(frame)
        return None, f"Chưa đủ dữ liệu: {count}/180 nến M5."

    fast_m5 = flag("ENABLE_FAST_M5", "1")
    use_m15_entry = flag("ENABLE_M15_ENTRY", "1")
    latest_close = frame.index[-1] + M5

    # Chỉ tạo nến M15 khi có đủ 3 nến M5 và nến M15 đã đóng.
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
    ema20_15 = float(ema(close15, 20).iloc[-1])
    ema50_15 = float(ema(close15, 50).iloc[-1])

    if price15 > ema20_15 > ema50_15:
        sign, side, trend = 1, "BUY", "TĂNG"
    elif price15 < ema20_15 < ema50_15:
        sign, side, trend = -1, "SELL", "GIẢM"
    else:
        return None, "M15 chưa rõ xu hướng: giá và EMA20/EMA50 chưa đồng thuận."

    def consecutive(bars, count, duration):
        index = bars.index[-count:]
        return len(index) == count and bool(
            ((index[1:] - index[:-1]) == duration).all()
        )

    def evaluate(bars, label, duration, zone_len, soft_confirmation):
        close, high, low = bars["Close"], bars["High"], bars["Low"]
        wave = ema(close, 20)
        previous_close = close.shift(1)
        true_range = pd.concat(
            [
                high - low,
                (high - previous_close).abs(),
                (low - previous_close).abs(),
            ],
            axis=1,
        ).max(axis=1)
        atr_series = true_range.ewm(
            alpha=1 / 14, adjust=False, min_periods=14
        ).mean()

        entry = float(close.iloc[-1])
        opened = float(bars["Open"].iloc[-1])
        atr = float(atr_series.iloc[-1])
        ema_now = float(wave.iloc[-1])

        if not all(math.isfinite(x) for x in (entry, opened, atr, ema_now)) or atr <= 0:
            return None, f"{label}: chỉ báo không hợp lệ."

        gap = sign * (entry - ema_now)
        max_gap = 2.0 if soft_confirmation else 1.5
        if gap <= 0:
            return None, f"{label}: giá chưa đóng đúng phía EMA20."
        if gap > max_gap * atr:
            return None, f"{label}: giá đã xa EMA20, không đuổi giá."

        tolerance = 0.25 * atr_series
        touched = (low <= wave + tolerance) & (high >= wave - tolerance)
        prior_extreme = float(high.iloc[-2] if sign == 1 else low.iloc[-2])

        # Điểm vào cũ: hồi trong 3 nến trước, rồi đóng vượt nến liền trước.
        pullback = consecutive(bars, 4, duration) and (
            bool(touched.iloc[-4:-1].any())
            and sign * (entry - prior_extreme) > 0
        )

        # Điểm vào M5 bổ sung: nến hiện tại cũng có thể là nến chạm EMA20.
        # Phải đóng đúng hướng và vượt giá đóng của nến liền trước.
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
            return None, f"{label}: chưa xác nhận hồi EMA20 hoặc phá vùng."

        # SL ngoài đỉnh/đáy 4 nến gần nhất, thêm đệm ATR.
        structure = float(low.iloc[-4:].min() if sign == 1 else high.iloc[-4:].max())
        stop = structure - sign * 0.15 * atr
        risk = max(0.8 * atr, sign * (entry - stop))
        if not math.isfinite(risk) or risk > 2.0 * atr:
            return None, f"{label}: SL xa hơn 2 ATR, bỏ qua."

        setup = "HỒI EMA20" if pullback else f"PHÁ VÙNG {zone_len} NẾN"
        return {
            "side": side,
            "entry": entry,
            "sl": entry - sign * risk,
            "tp1": entry + sign * risk,
            "tp2": entry + sign * 2 * risk,
            "tp3": entry + sign * 3 * risk,  # Giữ tương thích SQLite.
            "setup": f"{label} | {setup}",
        }, ""

    signal, reason_m5 = evaluate(frame, "M5", M5, 6 if fast_m5 else 8, fast_m5)
    if signal:
        return signal, ""

    # Chỉ xét M15 ở lần đóng tương ứng, không dùng lại tín hiệu
    # M15 cũ khi sang nến M5 kế tiếp.
    if use_m15_entry and m15_close_time == latest_close:
        signal, reason_m15 = evaluate(m15, "M15", M15, 6, False)
        if signal:
            return signal, ""
        return None, f"Xu hướng M15 {trend}. {reason_m5} {reason_m15}"

    return None, f"Xu hướng M15 {trend}. {reason_m5}"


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
    enqueue(conn, (
        f"🔥 LỆNH {vn_side(side)} ({BOT_LABEL})\n"
        f"Cặp: {SYMBOL} | m5 ID: {trade_id}\n"
        f"Entry: {entry:.3f}\nSL: {sl:.3f}\nTP1: {tp1:.3f}\nTP2: {tp2:.3f}\n"
        f"Thiết lập: {signal['setup']}\n"
        f"Nến đóng: {(bar_time + M5).tz_convert(VN):%H:%M %d/%m} (VN)\n"
        "Tín hiệu mô phỏng."
    ))
    return f"Đã mở lệnh {vn_side(side)} ID {trade_id}: {signal['setup']}."


def monitor_trade(conn, trade, frame):
    if trade["symbol"] != SYMBOL or trade["price_offset"] != OFFSET:
        return "Lệnh mở dùng mã hoặc offset khác cấu hình; cần đối chiếu."

    cursor = pd.Timestamp(trade["last_checked_bar"])
    if cursor not in frame.index:
        return "Không tìm thấy nến theo dõi cuối; cần đối chiếu lệnh đang mở."
    pending = frame.loc[frame.index > cursor]
    if pending.empty:
        return "Đang có lệnh mở; chưa có nến đóng mới."

    sign = 1 if trade["side"] == "BUY" else -1
    name = vn_side(trade["side"])
    trade_id = f"{trade['id']:03d}"
    label = f"{name} {trade['symbol']} | m5 ID: {trade_id}"
    entry, tp1, tp2 = trade["entry"], trade["tp1"], trade["tp2"]
    exit_price = reason = None

    for ts, bar in pending.iterrows():
        trade["last_checked_bar"] = ts.isoformat()
        adverse = float(bar["Low"] if sign == 1 else bar["High"])
        favorable = float(bar["High"] if sign == 1 else bar["Low"])
        opened = float(bar["Open"])

        # Không biết thứ tự chạm từ OHLC: ưu tiên SL đang có hiệu lực.
        if sign * (adverse - trade["sl"]) <= 0:
            gapped = sign * (opened - trade["sl"]) < 0
            exit_price = opened if gapped else trade["sl"]
            reason = (
                "Nến mở vượt SL" if gapped else
                "Chạm SL tại Entry" if trade["be_moved"] else "Chạm SL"
            )
            break

        hit_tp2 = sign * (favorable - tp2) >= 0
        if not trade["tp1_hit"] and sign * (favorable - tp1) >= 0:
            trade["tp1_hit"] = 1
            delta = pips(sign * (tp1 - entry))
            enqueue(conn, (
                f"🎯 CHỐT LÃI TP1\nLệnh: {label}\nGiá TP1: {tp1:.3f}\n"
                f"Biên độ TP1: {delta:+.1f} Pips\n"
                f"Chốt 50%: {delta * 0.5:+.1f} Pips (quy đổi toàn lệnh)"
            ))
            if not hit_tp2:
                trade["sl"] = entry
                trade["be_moved"] = 1
                enqueue(conn, (
                    f"🛡️ DỜI SL HÒA VỐN\nLệnh: {label}\n"
                    f"SL mới: {entry:.3f}\nÁp dụng cho 50% còn lại từ nến kế tiếp."
                ))

        if trade["tp1_hit"] and hit_tp2:
            trade["tp2_hit"] = 1
            exit_price, reason = tp2, "Đạt TP2"
            break

    outcome = closed_at = points = None
    if exit_price is not None:
        closed_at = (ts + M5).tz_convert(VN).isoformat()
        first_fraction = 0.5 if trade["tp1_hit"] else 0.0
        rest_fraction = 1 - first_fraction
        first = first_fraction * sign * (tp1 - entry)
        rest = rest_fraction * sign * (exit_price - entry)
        points = round(first + rest, 6)
        outcome = "WIN" if points > 0 else "LOSS" if points < 0 else "BE"
        badge = {"WIN": "🟢 LÃI", "LOSS": "🔴 LỖ", "BE": "⚪ HÒA"}[outcome]
        lines = [
            f"🔒 ĐÓNG HOÀN TOÀN LỆNH {name}",
            f"Cặp: {trade['symbol']} | m5 ID: {trade_id}",
            f"Lý do: {reason}",
            f"Giá đóng mô phỏng: {exit_price:.3f}",
        ]
        if first_fraction:
            lines.append(f"TP1 (chốt 50%): {pips(first):+.1f} Pips")
        lines.extend([
            f"Phần còn lại ({rest_fraction:.0%}): {pips(rest):+.1f} Pips",
            f"TỔNG LÃI/LỖ ID {trade_id}: {badge} {pips(points):+.1f} Pips",
        ])
        enqueue(conn, "\n".join(lines))

    conn.execute("""
        UPDATE trades SET status=?,sl=?,tp1_hit=?,tp2_hit=?,be_moved=?,
            last_checked_bar=?,closed_at=?,exit_price=?,outcome=?,points=?
        WHERE id=?
    """, (
        "CLOSED" if outcome else "OPEN", trade["sl"], trade["tp1_hit"],
        trade["tp2_hit"], trade["be_moved"], trade["last_checked_bar"],
        closed_at, exit_price, outcome, points, trade["id"],
    ))
    return f"Lệnh {label}: {outcome or 'đang theo dõi'}."


def trade_line(conn):
    trade = active_trade(conn)
    if not trade:
        return "Lệnh đang mở: Không có."
    return (
        f"Lệnh đang mở: ID {trade['id']:03d} {vn_side(trade['side'])} "
        f"{trade['symbol']} | Entry {trade['entry']:.3f} | SL {trade['sl']:.3f}"
    )


def scan_market():
    frame = fetch_bars()
    current = now_vn()
    latest = None if frame.empty else frame.index[-1] + M5

    with db(write=True) as conn:
        trade = active_trade(conn)
        if latest is None:
            result = "Không tải được nến M5 đã đóng."
        elif trade:
            result = monitor_trade(conn, trade, frame)
        elif pd.Timestamp(current) - latest > pd.Timedelta(minutes=MAX_AGE):
            result = "Nến mới nhất quá cũ; không mở lệnh mới."
        else:
            signal, detail = find_signal(frame)
            result = open_trade(conn, frame.index[-1], signal) if signal else detail

        lines = [
            "📡 KIỂM TRA TÍN HIỆU M5",
            f"Mã giá: {SYMBOL} | Lần quét: {current:%H:%M:%S %d/%m} (VN)",
        ]
        if latest is not None:
            minutes = max(0, int((pd.Timestamp(current) - latest).total_seconds() / 60))
            lines.append(
                f"Nến mới nhất đóng lúc {latest.tz_convert(VN):%H:%M %d/%m} (VN), "
                f"cách đây {minutes} phút."
            )
        lines.extend([f"Kết quả: {result}", trade_line(conn)])
        text = "\n".join(lines)
        stamp = int(current.timestamp())
        save_meta(conn, "latest_scan_text", text)
        save_meta(conn, "latest_scan_at", stamp)

        key = f"last_scan_status_at:{SYMBOL}"
        if telegram_ready() and STATUS_MIN and stamp - int(meta(conn, key, "0")) >= 60 * STATUS_MIN:
            enqueue(conn, text)
            save_meta(conn, key, stamp)

    log.info("%s", result)


def queue_summary():
    if not telegram_ready():
        return

    current = now_vn()
    end = current.replace(hour=SUMMARY_HOUR, minute=SUMMARY_MIN, second=0, microsecond=0)
    if pd.Timestamp(current) < pd.Timestamp(end) + GRACE:
        return
    start = current.replace(hour=0, minute=0, second=0, microsecond=0)
    day = start.date().isoformat()

    with db(write=True) as conn:
        if meta(conn, "last_daily_summary_date") == day:
            return
        rows = conn.execute("""
            SELECT id,side,outcome,points FROM trades
            WHERE symbol=? AND closed_at>=? AND closed_at<=?
            ORDER BY closed_at,id
        """, (SYMBOL, start.isoformat(), end.isoformat())).fetchall()
        wins = sum(r["outcome"] == "WIN" for r in rows)
        losses = sum(r["outcome"] == "LOSS" for r in rows)
        ties = sum(r["outcome"] == "BE" for r in rows)
        net = pips(sum(float(r["points"] or 0) for r in rows))
        lines = [
            f"📒 THỐNG KÊ ĐẾN {end:%H:%M} — {current:%d/%m/%Y} (VN)",
            f"Mã giá: {SYMBOL} | Đóng: {len(rows)}",
            f"Lãi: {wins} | Lỗ: {losses} | Hòa: {ties}",
            f"Tổng mô phỏng: {net:+.1f} Pips",
        ]
        for row in rows[-8:]:
            lines.append(
                f"• ID {row['id']:03d} {vn_side(row['side'])}: "
                f"{pips(float(row['points'] or 0)):+.1f} Pips"
            )
        lines.append(trade_line(conn))
        enqueue(conn, "\n".join(lines))
        save_meta(conn, "last_daily_summary_date", day)


# ==================== WORKER VÀ KIỂM TRA SỨC KHỎE ====================

def worker():
    log.info("Bắt đầu quét %s M5 mỗi %s giây.", SYMBOL, POLL)
    commands_enabled = telegram_ready() and COMMANDS and CHAT_ID.lstrip("-").isdigit()
    if telegram_ready() and COMMANDS and not commands_enabled:
        log.warning("Muốn dùng /check, TELEGRAM_CHAT_ID phải là ID số của chat.")

    next_scan = next_command = 0.0

    while True:
        try:
            if time.monotonic() >= next_scan:
                next_scan = time.monotonic() + POLL
                queue_deploy_notice()
                flush_outbox(limit=2)
                try:
                    scan_market()
                except Exception:
                    log.exception("Lỗi quét thị trường.")
                    with db(write=True) as conn:
                        save_meta(conn, "latest_scan_at", int(time.time()))
                        save_meta(conn, "latest_scan_text", (
                            "📡 KIỂM TRA TÍN HIỆU M5\n"
                            f"Lần thử quét: {now_vn():%H:%M:%S %d/%m} (VN)\n"
                            "Kết quả: Lỗi quét, xem Render Logs.\n" + trade_line(conn)
                        ))
                queue_summary()

            if commands_enabled and time.monotonic() >= next_command:
                next_command = time.monotonic() + poll_commands()

            flush_outbox()
        except Exception:
            log.exception("Lỗi vòng chạy bot.")

        time.sleep(2)


@app.get("/")
@app.get("/health")
def health():
    try:
        with db() as conn:
            stamp = int(meta(conn, "latest_scan_at", "0"))
    except sqlite3.Error:
        return jsonify(ok=False, error="Không đọc được SQLite."), 503

    return jsonify(
        ok=True,
        symbol=SYMBOL,
        telegram_configured=telegram_ready(),
        background_enabled=BACKGROUND,
        last_scan_age_seconds=max(0, int(time.time()) - stamp) if stamp else None,
        time_vn=now_vn().isoformat(),
    )


init_db()

if BACKGROUND:
    threading.Thread(target=worker, daemon=True, name="gold-m5-worker").start()

if __name__ == "__main__":
    app.run(
        host=os.getenv("HOST", "127.0.0.1"),
        port=int(os.getenv("PORT", "5000")),
        debug=False,
        use_reloader=False,
    )
