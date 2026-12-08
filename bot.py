import os
import time
import hashlib
import sqlite3
import threading
from datetime import datetime, timezone, timedelta

import numpy as np
import pandas as pd
import requests
import yfinance as yf
from flask import Flask, request, jsonify

app = Flask(__name__)

# ==================== CẤU HÌNH TELEGRAM & BIẾN MÔI TRƯỜNG ====================
TELEGRAM_BOT_TOKEN = os.getenv(
    "TELEGRAM_BOT_TOKEN", "9171863129:AAE7F87ZEhMs-oAOpK9FSHZ9fc7FDMt3vhU"
).strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "5931570040").strip()

# Bật/tắt thông báo khi cập nhật / khởi động bản mới xong (mặc định bật = "1")
UPDATE_NOTIFY_ENABLED = os.getenv("UPDATE_NOTIFY_ENABLED", "1").strip() == "1"

# Thống kê thắng/thua cuối ngày lúc 21:00 giờ VN (có thể ghi đè qua biến môi trường)
DAILY_SUMMARY_HOUR = int(os.getenv("DAILY_SUMMARY_HOUR", "21"))
DAILY_SUMMARY_MINUTE = int(os.getenv("DAILY_SUMMARY_MINUTE", "0"))

# Cấu hình giá vàng & quét lệnh
GOLD_SYMBOL = os.getenv("GOLD_SYMBOL", "GC=F").strip()
GOLD_OFFSET = float(os.getenv("GOLD_OFFSET", "0.0"))
SCAN_INTERVAL = int(os.getenv("SCAN_INTERVAL", "60"))

# Tham số chiến lược XAUUSD 5m: Đường MA 59 và MA 19 + ATR 14 + Swing 10
MA_SLOW_LEN = 59
MA_FAST_LEN = 19
ATR_LEN = 14
SWING_LEN = 10
SL_ATR_MULT = 1.8
TP1_ATR_MULT = 1.2
TP2_ATR_MULT = 2.4
TP3_ATR_MULT = 3.6

DB_PATH = "signal_bot.db"
VN_TZ = timezone(timedelta(hours=7))
db_lock = threading.Lock()


def get_code_version() -> str:
    commit = (
        os.getenv("RENDER_GIT_COMMIT")
        or os.getenv("GIT_COMMIT")
        or ""
    ).strip()
    if commit:
        return commit[:7]
    try:
        with open(__file__, "rb") as f:
            return hashlib.md5(f.read()).hexdigest()[:7]
    except Exception:
        return "v1.0"


CODE_VERSION = get_code_version()


# ==================== DATABASE ====================
def init_db():
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute("""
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
            )
        """)
        cur.execute("""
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
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS meta_state (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)
        conn.commit()
        conn.close()


def get_meta(key: str, default: str = "") -> str:
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute("SELECT value FROM meta_state WHERE key = ?", (key,))
        row = cur.fetchone()
        conn.close()
        return row[0] if row else default


def set_meta(key: str, value: str):
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO meta_state (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )
        conn.commit()
        conn.close()


def get_next_order_no(trade_date: str) -> int:
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute("SELECT MAX(order_no) FROM trade_history WHERE trade_date = ?", (trade_date,))
        row = cur.fetchone()
        max_hist = int(row[0] or 0) if row else 0

        cur.execute("SELECT order_no, trade_date, status FROM active_trade WHERE id = 1")
        act = cur.fetchone()
        max_act = int(act[0] or 0) if (act and act[1] == trade_date and act[2] == "OPEN") else 0

        conn.close()
        return max(max_hist, max_act) + 1


def get_active_trade():
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute("SELECT * FROM active_trade WHERE id = 1")
        row = cur.fetchone()
        conn.close()
        return dict(row) if row and row["status"] == "OPEN" else None


def save_new_trade(
    order_no: int,
    trade_date: str,
    side: str,
    entry: float,
    sl: float,
    tp1: float,
    tp2: float,
    tp3: float,
    bar_time: str,
):
    now_str = datetime.now(VN_TZ).strftime("%H:%M %d/%m/%Y")
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO active_trade (
                id, order_no, trade_date, status, side, entry, sl, initial_sl, tp1, tp2, tp3,
                tp1_hit, tp2_hit, tp3_hit, be_moved, bar_time, opened_at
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
            """,
            (order_no, trade_date, side, entry, sl, sl, tp1, tp2, tp3, bar_time, now_str),
        )
        conn.commit()
        conn.close()


def update_trade_fields(**kwargs):
    if not kwargs:
        return
    cols = ", ".join(f"{k} = ?" for k in kwargs)
    vals = list(kwargs.values())
    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute(f"UPDATE active_trade SET {cols} WHERE id = 1", vals)
        conn.commit()
        conn.close()


def record_closed_trade(trade: dict, exit_price: float, outcome: str, tp3_hit_override: int = None):
    now_vn = datetime.now(VN_TZ)
    trade_date = trade.get("trade_date") or now_vn.strftime("%Y-%m-%d")
    closed_at = now_vn.strftime("%H:%M")
    order_no = int(trade.get("order_no") or 1)

    entry = float(trade["entry"])
    side = trade["side"]
    tp1_hit = int(trade["tp1_hit"] or 0)
    tp2_hit = int(trade["tp2_hit"] or 0)
    tp3_hit = int(tp3_hit_override) if tp3_hit_override is not None else int(trade["tp3_hit"] or 0)

    raw_points = (exit_price - entry) if side == "BUY" else (entry - exit_price)
    points = 0.0 if outcome == "BE" else round(raw_points, 3)

    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO trade_history (
                order_no, trade_date, side, entry, exit_price, outcome,
                points, tp1_hit, tp2_hit, tp3_hit, closed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                order_no,
                trade_date,
                side,
                entry,
                float(exit_price),
                outcome,
                points,
                tp1_hit,
                tp2_hit,
                tp3_hit,
                closed_at,
            ),
        )
        conn.commit()
        conn.close()


def format_price(val: float) -> str:
    return f"{val:,.3f}"


def build_summary_report(title_label: str = "21:00", target_date: str = None) -> str:
    now_vn = datetime.now(VN_TZ)
    date_str = target_date or now_vn.strftime("%Y-%m-%d")
    display_date = datetime.strptime(date_str, "%Y-%m-%d").strftime("%d/%m/%Y")

    with db_lock:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        cur.execute(
            "SELECT * FROM trade_history WHERE trade_date = ? ORDER BY order_no ASC, id ASC",
            (date_str,),
        )
        rows = [dict(r) for r in cur.fetchall()]
        conn.close()

    active = get_active_trade()

    if not rows:
        active_line = (
            f"\n• Lệnh đang mở: <b>Lệnh #{active['order_no']} — {active['side']}</b> @ <code>{format_price(active['entry'])}</code>"
            if active
            else "\n• Lệnh đang mở: Không có"
        )
        return (
            f"📒 <b>THỐNG KÊ {title_label} — {display_date}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"Hiện chưa có lệnh nào đóng kết quả.{active_line}"
        )

    win_count = sum(1 for r in rows if r["outcome"] == "WIN")
    loss_count = sum(1 for r in rows if r["outcome"] == "LOSS")
    be_count = sum(1 for r in rows if r["outcome"] == "BE")
    total_closed = len(rows)
    win_rate = (win_count / total_closed * 100) if total_closed > 0 else 0.0
    total_points = sum(float(r["points"] or 0.0) for r in rows)
    sign = "+" if total_points > 0 else ""

    detail_lines = []
    for idx, r in enumerate(rows, start=1):
        no = int(r.get("order_no") or idx)
        badge = "🟢 THẮNG" if r["outcome"] == "WIN" else ("🔴 THUA" if r["outcome"] == "LOSS" else "⚪ HÒA BE")
        pt = float(r["points"] or 0.0)
        pt_str = f"{'+' if pt > 0 else ''}{pt:.3f}"
        tp_marks = []
        if r["tp1_hit"]:
            tp_marks.append("TP1")
        if r["tp2_hit"]:
            tp_marks.append("TP2")
        if r["tp3_hit"]:
            tp_marks.append("TP3")
        tp_txt = f" [{', '.join(tp_marks)}]" if tp_marks else ""
        detail_lines.append(
            f"<b>Lệnh #{no}</b> | <b>{r['side']}</b> ({r['closed_at']}) — {badge}{tp_txt}: <code>{pt_str}</code> giá"
        )

    active_txt = (
        f"\n• Đang chạy dở: <b>Lệnh #{active['order_no']} — {active['side']}</b> @ <code>{format_price(active['entry'])}</code>"
        if active
        else ""
    )

    return (
        f"📒 <b>BẢNG THỐNG KÊ THẮNG / THUA ({title_label})</b>\n"
        f"📅 Ngày: <b>{display_date}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• Tổng lệnh đã chốt: <b>{total_closed}</b>\n"
        f"• Thắng (WIN): <b>{win_count}</b> | Thua (LOSS): <b>{loss_count}</b> | Hòa (BE): <b>{be_count}</b>\n"
        f"• Tỷ lệ thắng: <b>{win_rate:.1f}%</b>\n"
        f"• Tổng biên độ giá: <code>{sign}{total_points:.3f}</code>{active_txt}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"<b>Chi tiết theo thứ tự lệnh:</b>\n" + "\n".join(detail_lines)
    )


# ==================== TELEGRAM HELPER, UPDATE NOTICE & AUTO WEBHOOK ====================
def send_telegram(text: str, chat_id: str = None, bot_token: str = None) -> bool:
    token = (bot_token or TELEGRAM_BOT_TOKEN).strip()
    target_chat = (chat_id or TELEGRAM_CHAT_ID).strip()
    if not token or not target_chat:
        print("Thiếu TELEGRAM_BOT_TOKEN hoặc TELEGRAM_CHAT_ID")
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": target_chat,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    try:
        r = requests.post(url, json=payload, timeout=12)
        if not r.ok:
            print("Telegram sendMessage lỗi:", r.status_code, r.text)
        return r.ok
    except Exception as e:
        print("Lỗi gửi Telegram:", e)
        return False


def notify_update_once():
    """Chỉ gửi thông báo cập nhật đúng 1 lần duy nhất cho mỗi phiên bản code."""
    if not UPDATE_NOTIFY_ENABLED:
        return
    if get_meta("last_notified_version") == CODE_VERSION:
        return
    set_meta("last_notified_version", CODE_VERSION)

    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y")
    active = get_active_trade()
    active_line = (
        f"\n• Lệnh đang giữ: <b>Lệnh #{active['order_no']} — {active['side']}</b> @ <code>{format_price(active['entry'])}</code>"
        if active
        else "\n• Lệnh đang giữ: Không có (đang canh tín hiệu mới)"
    )
    msg = (
        f"🔔 <b>CẬP NHẬT BOT XAUUSD THÀNH CÔNG</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• Thời gian cập nhật: <b>{now_str}</b>\n"
        f"• Phiên bản code: <code>{CODE_VERSION}</code>\n"
        f"• Chiến lược: <b>MA 19 & MA 59 (5m)</b>\n"
        f"• Thống kê tự động: <b>{DAILY_SUMMARY_HOUR:02d}:{DAILY_SUMMARY_MINUTE:02d}</b> hằng ngày{active_line}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"<i>Bot đã sẵn sàng quét giá & gửi tín hiệu tự động.</i>"
    )
    send_telegram(msg)


def setup_telegram_webhook():
    render_url = os.getenv("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
    if not TELEGRAM_BOT_TOKEN or not render_url:
        return None
    webhook_url = f"{render_url}/telegram"
    api_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/setWebhook"
    try:
        r = requests.post(api_url, json={"url": webhook_url}, timeout=12)
        print("Kết quả đăng ký Webhook:", r.text)
        return r.json()
    except Exception as e:
        print("Lỗi đăng ký Webhook:", e)
        return {"ok": False, "error": str(e)}


# ==================== LẤY DỮ LIỆU & TÍNH MA 59 / MA 19 ====================
def fetch_xau_5m() -> pd.DataFrame:
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json,text/plain,*/*",
    })

    df = pd.DataFrame()
    for _ in range(2):
        try:
            tmp = yf.download(
                GOLD_SYMBOL,
                period="5d",
                interval="5m",
                progress=False,
                auto_adjust=False,
                session=session,
                threads=False,
            )
            if tmp is not None and not tmp.empty:
                df = tmp
                break
        except Exception as e:
            print("yfinance retry:", e)
        time.sleep(1.0)

    if df.empty:
        for host in ["query1.finance.yahoo.com", "query2.finance.yahoo.com"]:
            try:
                url = f"https://{host}/v8/finance/chart/{GOLD_SYMBOL}?range=5d&interval=5m"
                r = session.get(url, timeout=12)
                if not r.ok or not r.text.strip().startswith("{"):
                    continue
                data = r.json()
                result = ((data.get("chart") or {}).get("result") or [None])[0]
                if result:
                    ts = result.get("timestamp") or []
                    q = (((result.get("indicators") or {}).get("quote")) or [{}])[0]
                    tmp = pd.DataFrame(
                        {
                            "Open": q.get("open"),
                            "High": q.get("high"),
                            "Low": q.get("low"),
                            "Close": q.get("close"),
                        },
                        index=pd.to_datetime(ts, unit="s", utc=True).tz_convert(VN_TZ),
                    )
                    df = tmp.dropna()
                    if not df.empty:
                        break
            except Exception as e:
                print(f"Yahoo chart ({host}) lỗi:", e)

    if df is None or df.empty:
        return pd.DataFrame()

    if isinstance(df.columns, pd.MultiIndex):
        df.columns = [c[0] for c in df.columns]

    df = df[["Open", "High", "Low", "Close"]].dropna().copy()
    for col in ["Open", "High", "Low", "Close"]:
        df[col] = df[col].astype(float) + GOLD_OFFSET

    df["ma59"] = df["Close"].rolling(MA_SLOW_LEN).mean()
    df["ma19"] = df["Close"].rolling(MA_FAST_LEN).mean()

    prev_close = df["Close"].shift(1)
    tr = pd.concat(
        [
            df["High"] - df["Low"],
            (df["High"] - prev_close).abs(),
            (df["Low"] - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    df["atr"] = tr.ewm(alpha=1 / ATR_LEN, adjust=False).mean()

    df["swing_high"] = df["High"].rolling(SWING_LEN).max().shift(1)
    df["swing_low"] = df["Low"].rolling(SWING_LEN).min().shift(1)
    return df


# ==================== LOGIC QUÉT LỆNH & THEO DÕI TP/SL ====================
def process_market_cycle():
    df = fetch_xau_5m()
    if df is None or df.empty or len(df) < 80:
        count = 0 if df is None else len(df)
        return f"Tạm thời chưa tải đủ dữ liệu nến 5m ({count}/80 nến)."

    prev_bar = df.iloc[-3]
    closed_bar = df.iloc[-2]
    live_bar = df.iloc[-1]

    bar_time = str(closed_bar.name)
    current_price = float(live_bar["Close"])
    bar_high = float(closed_bar["High"])
    bar_low = float(closed_bar["Low"])
    bar_close = float(closed_bar["Close"])
    atr = float(closed_bar["atr"])

    trade = get_active_trade()
    if trade:
        order_no = int(trade.get("order_no") or 1)
        side = trade["side"]
        entry = float(trade["entry"])
        sl = float(trade["sl"])
        tp1 = float(trade["tp1"])
        tp2 = float(trade["tp2"])
        tp3 = float(trade["tp3"])
        high_check = max(bar_high, current_price)
        low_check = min(bar_low, current_price)

        if side == "BUY":
            if low_check <= sl:
                is_be = bool(trade["be_moved"])
                outcome = "BE" if is_be else "LOSS"
                be_note = " (Đóng hòa vốn BE)" if is_be else ""
                record_closed_trade(trade, sl, outcome)
                update_trade_fields(status="CLOSED")
                send_telegram(
                    f"🛑 <b>LỆNH #{order_no} — CHẠM STOP LOSS (BUY XAUUSD 5m)</b>\n"
                    f"• Entry: <code>{format_price(entry)}</code>\n"
                    f"• Mức SL: <code>{format_price(sl)}</code>{be_note}\n"
                    f"• Giá hiện tại: <code>{format_price(current_price)}</code>"
                )
                return f"Lệnh #{order_no} BUY đã chạm SL."

            if not trade["tp1_hit"] and high_check >= tp1:
                update_trade_fields(tp1_hit=1)
                send_telegram(
                    f"✅ <b>LỆNH #{order_no} — CHẠM TP1 (BUY XAUUSD 5m)</b>\n"
                    f"• Entry: <code>{format_price(entry)}</code>\n"
                    f"• TP1: <code>{format_price(tp1)}</code>\n"
                    f"• Mục tiêu tiếp: TP2 <code>{format_price(tp2)}</code> | TP3 <code>{format_price(tp3)}</code>"
                )

            if not trade["tp2_hit"] and high_check >= tp2:
                update_trade_fields(tp2_hit=1, sl=entry, be_moved=1)
                send_telegram(
                    f"🎯 <b>LỆNH #{order_no} — CHẠM TP2 & DỜI SL VỀ BE (BUY XAUUSD 5m)</b>\n"
                    f"• TP2 đạt: <code>{format_price(tp2)}</code>\n"
                    f"• SL mới (BE): <code>{format_price(entry)}</code>\n"
                    f"• Gồng tiếp TP3: <code>{format_price(tp3)}</code>"
                )

            if not trade["tp3_hit"] and high_check >= tp3:
                record_closed_trade(trade, tp3, "WIN", tp3_hit_override=1)
                update_trade_fields(tp3_hit=1, status="CLOSED")
                send_telegram(
                    f"🏆 <b>LỆNH #{order_no} — CHẠM FULL TP3 (BUY XAUUSD 5m)</b>\n"
                    f"• Entry: <code>{format_price(entry)}</code>\n"
                    f"• TP3 đạt: <code>{format_price(tp3)}</code>\n"
                    f"• Đã chốt Lệnh #{order_no}, chuyển sang canh lệnh tiếp theo."
                )
                return f"Lệnh #{order_no} BUY hoàn thành TP3."

        elif side == "SELL":
            if high_check >= sl:
                is_be = bool(trade["be_moved"])
                outcome = "BE" if is_be else "LOSS"
                be_note = " (Đóng hòa vốn BE)" if is_be else ""
                record_closed_trade(trade, sl, outcome)
                update_trade_fields(status="CLOSED")
                send_telegram(
                    f"🛑 <b>LỆNH #{order_no} — CHẠM STOP LOSS (SELL XAUUSD 5m)</b>\n"
                    f"• Entry: <code>{format_price(entry)}</code>\n"
                    f"• Mức SL: <code>{format_price(sl)}</code>{be_note}\n"
                    f"• Giá hiện tại: <code>{format_price(current_price)}</code>"
                )
                return f"Lệnh #{order_no} SELL đã chạm SL."

            if not trade["tp1_hit"] and low_check <= tp1:
                update_trade_fields(tp1_hit=1)
                send_telegram(
                    f"✅ <b>LỆNH #{order_no} — CHẠM TP1 (SELL XAUUSD 5m)</b>\n"
                    f"• Entry: <code>{format_price(entry)}</code>\n"
                    f"• TP1: <code>{format_price(tp1)}</code>\n"
                    f"• Mục tiêu tiếp: TP2 <code>{format_price(tp2)}</code> | TP3 <code>{format_price(tp3)}</code>"
                )

            if not trade["tp2_hit"] and low_check <= tp2:
                update_trade_fields(tp2_hit=1, sl=entry, be_moved=1)
                send_telegram(
                    f"🎯 <b>LỆNH #{order_no} — CHẠM TP2 & DỜI SL VỀ BE (SELL XAUUSD 5m)</b>\n"
                    f"• TP2 đạt: <code>{format_price(tp2)}</code>\n"
                    f"• SL mới (BE): <code>{format_price(entry)}</code>\n"
                    f"• Gồng tiếp TP3: <code>{format_price(tp3)}</code>"
                )

            if not trade["tp3_hit"] and low_check <= tp3:
                record_closed_trade(trade, tp3, "WIN", tp3_hit_override=1)
                update_trade_fields(tp3_hit=1, status="CLOSED")
                send_telegram(
                    f"🏆 <b>LỆNH #{order_no} — CHẠM FULL TP3 (SELL XAUUSD 5m)</b>\n"
                    f"• Entry: <code>{format_price(entry)}</code>\n"
                    f"• TP3 đạt: <code>{format_price(tp3)}</code>\n"
                    f"• Đã chốt Lệnh #{order_no}, chuyển sang canh lệnh tiếp theo."
                )
                return f"Lệnh #{order_no} SELL hoàn thành TP3."

    last_scanned_bar = get_meta("last_scanned_bar")
    if bar_time != last_scanned_bar:
        set_meta("last_scanned_bar", bar_time)

    buy_signal = (
        float(prev_bar["ma19"]) <= float(prev_bar["ma59"])
        and float(closed_bar["ma19"]) > float(closed_bar["ma59"])
        and bar_close > float(closed_bar["ma59"])
    )

    sell_signal = (
        float(prev_bar["ma19"]) >= float(prev_bar["ma59"])
        and float(closed_bar["ma19"]) < float(closed_bar["ma59"])
        and bar_close < float(closed_bar["ma59"])
    )

    today_str = datetime.now(VN_TZ).strftime("%Y-%m-%d")

    if buy_signal and not get_active_trade():
        order_no = get_next_order_no(today_str)
        entry = round(bar_close, 3)
        swing_sl = float(closed_bar["swing_low"]) - 0.3 * atr
        atr_sl = entry - SL_ATR_MULT * atr
        sl = round(min(swing_sl, atr_sl), 3)
        tp1 = round(entry + TP1_ATR_MULT * atr, 3)
        tp2 = round(entry + TP2_ATR_MULT * atr, 3)
        tp3 = round(entry + TP3_ATR_MULT * atr, 3)

        save_new_trade(order_no, today_str, "BUY", entry, sl, tp1, tp2, tp3, bar_time)
        send_telegram(
            f"🟢 <b>LỆNH #{order_no} — BUY XAUUSD (5m | MA 19 cắt lên MA 59)</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"• <b>ENTRY:</b> <code>{format_price(entry)}</code>\n"
            f"• <b>STOP LOSS:</b> <code>{format_price(sl)}</code>\n"
            f"• <b>TP1:</b> <code>{format_price(tp1)}</code>\n"
            f"• <b>TP2 (BE):</b> <code>{format_price(tp2)}</code>\n"
            f"• <b>TP3:</b> <code>{format_price(tp3)}</code>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"<i>Bot sẽ tự động báo khi chạm TP1, TP2 (dời SL về Entry), TP3 hoặc SL.</i>"
        )
        return f"Đã phát tín hiệu Lệnh #{order_no} BUY."

    if sell_signal and not get_active_trade():
        order_no = get_next_order_no(today_str)
        entry = round(bar_close, 3)
        swing_sl = float(closed_bar["swing_high"]) + 0.3 * atr
        atr_sl = entry + SL_ATR_MULT * atr
        sl = round(max(swing_sl, atr_sl), 3)
        tp1 = round(entry - TP1_ATR_MULT * atr, 3)
        tp2 = round(entry - TP2_ATR_MULT * atr, 3)
        tp3 = round(entry - TP3_ATR_MULT * atr, 3)

        save_new_trade(order_no, today_str, "SELL", entry, sl, tp1, tp2, tp3, bar_time)
        send_telegram(
            f"🔴 <b>LỆNH #{order_no} — SELL XAUUSD (5m | MA 19 cắt xuống MA 59)</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"• <b>ENTRY:</b> <code>{format_price(entry)}</code>\n"
            f"• <b>STOP LOSS:</b> <code>{format_price(sl)}</code>\n"
            f"• <b>TP1:</b> <code>{format_price(tp1)}</code>\n"
            f"• <b>TP2 (BE):</b> <code>{format_price(tp2)}</code>\n"
            f"• <b>TP3:</b> <code>{format_price(tp3)}</code>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"<i>Bot sẽ tự động báo khi chạm TP1, TP2 (dời SL về Entry), TP3 hoặc SL.</i>"
        )
        return f"Đã phát tín hiệu Lệnh #{order_no} SELL."

    return (
        f"Chưa có tín hiệu mới | Giá 5m: <code>{format_price(current_price)}</code> "
        f"| MA19: <code>{format_price(float(closed_bar['ma19']))}</code> "
        f"| MA59: <code>{format_price(float(closed_bar['ma59']))}</code>"
    )


# ==================== LUỒNG CHẠY NỀN ====================
def background_worker():
    time.sleep(3)
    setup_telegram_webhook()
    notify_update_once()
    while True:
        try:
            now_vn = datetime.now(VN_TZ)
            today_str = now_vn.strftime("%Y-%m-%d")

            if now_vn.hour == DAILY_SUMMARY_HOUR and now_vn.minute >= DAILY_SUMMARY_MINUTE:
                if get_meta("last_daily_summary_date") != today_str:
                    set_meta("last_daily_summary_date", today_str)
                    send_telegram(build_summary_report("21:00", today_str))

            weekday = now_vn.weekday()
            if weekday == 5 and now_vn.hour >= 5:
                time.sleep(300)
                continue
            if weekday == 6:
                time.sleep(300)
                continue

            process_market_cycle()
        except Exception as e:
            print("Lỗi vòng lặp quét:", e)
        time.sleep(SCAN_INTERVAL)


# ==================== FLASK ROUTES & LỆNH TELEGRAM ====================
@app.route("/", methods=["GET"])
def health():
    return jsonify({"status": "running", "version": CODE_VERSION, "bot": "Cậu Tư Rong XAUUSD Signal Bot"}), 200


@app.route("/set_webhook", methods=["GET"])
def manual_set_webhook():
    base_url = request.url_root.replace("http://", "https://").rstrip("/")
    webhook_url = f"{base_url}/telegram"
    api_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/setWebhook"
    r = requests.post(api_url, json={"url": webhook_url}, timeout=12)
    return jsonify({"webhook_url": webhook_url, "telegram_response": r.json()}), 200


@app.route("/telegram", methods=["POST"])
def telegram_webhook():
    update = request.get_json(silent=True) or {}
    msg = update.get("message") or update.get("edited_message") or {}
    raw_text = (msg.get("text") or "").strip()
    cmd = raw_text.split()[0].lower().split("@")[0] if raw_text else ""
    chat_id = str((msg.get("chat") or {}).get("id") or TELEGRAM_CHAT_ID)

    if not cmd:
        return jsonify({"ok": True}), 200

    try:
        if cmd in ["/start", "/help"]:
            send_telegram(
                f"🤖 <b>BOT TÍN HIỆU VÀNG XAUUSD (5m — MA 59 / MA 19) — CẬU TƯ RONG</b>\n"
                f"• Phiên bản: <code>{CODE_VERSION}</code>\n"
                f"• <code>/status</code> — Xem lệnh đang chạy & các mốc TP/SL\n"
                f"• <code>/daily</code> — Xem thống kê thắng/thua (tự động lúc {DAILY_SUMMARY_HOUR:02d}:{DAILY_SUMMARY_MINUTE:02d})\n"
                f"• <code>/check</code> — Quét giá & tín hiệu ngay lập tức\n"
                f"• <code>/reset</code> — Đóng lệnh hiện tại để canh lệnh mới",
                chat_id,
            )
        elif cmd == "/status":
            trade = get_active_trade()
            if not trade:
                send_telegram("⏳ Hiện chưa có lệnh nào đang mở. Bot vẫn đang quét MA 59 & MA 19 trên nến 5m.", chat_id)
            else:
                be_txt = " (Đã dời BE)" if trade["be_moved"] else ""
                send_telegram(
                    f"📊 <b>LỆNH #{trade['order_no']} ĐANG THEO DÕI — {trade['side']} XAUUSD</b>\n"
                    f"• Mở lúc: {trade['opened_at']}\n"
                    f"• Entry: <code>{format_price(trade['entry'])}</code>\n"
                    f"• SL: <code>{format_price(trade['sl'])}</code>{be_txt}\n"
                    f"• TP1: <code>{format_price(trade['tp1'])}</code> {'✅' if trade['tp1_hit'] else '⏳'}\n"
                    f"• TP2: <code>{format_price(trade['tp2'])}</code> {'✅' if trade['tp2_hit'] else '⏳'}\n"
                    f"• TP3: <code>{format_price(trade['tp3'])}</code> {'✅' if trade['tp3_hit'] else '⏳'}",
                    chat_id,
                )
        elif cmd == "/daily":
            send_telegram(build_summary_report(f"{DAILY_SUMMARY_HOUR:02d}:{DAILY_SUMMARY_MINUTE:02d}"), chat_id)
        elif cmd == "/check":
            res = process_market_cycle()
            send_telegram(f"🔄 <b>Kết quả kiểm tra:</b> {res}", chat_id)
        elif cmd == "/reset":
            update_trade_fields(status="CLOSED")
            send_telegram("🧹 Đã xóa trạng thái lệnh cũ. Bot sẽ báo ngay khi xuất hiện tín hiệu mới.", chat_id)
    except Exception as e:
        print("Lỗi xử lý lệnh Telegram:", e)
        send_telegram(f"⚠️ Bot gặp lỗi khi xử lý <code>{cmd}</code>: <code>{e}</code>", chat_id)

    return jsonify({"ok": True}), 200


init_db()
threading.Thread(target=background_worker, daemon=True).start()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "10000"))
    app.run(host="0.0.0.0", port=port)
