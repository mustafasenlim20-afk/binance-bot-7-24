"""
Binance USDT-M Futures Botu (7/24) - BALINA + HIZ SIRALAMASI + GECIKMELI TRAILING STOP
Gerekli paketler (requirements.txt): ccxt, pandas, numpy, flask, gunicorn
"""
import os
import re
import sys
import csv
import errno
import json
import time
import logging
import threading
import socket
import ssl
import base64
import hashlib
import struct
from collections import deque
from urllib.parse import urlparse, unquote

import ccxt
import numpy as np
import pandas as pd
from flask import Flask, jsonify

app = Flask(__name__)

# ===================== LOG =====================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler()],
    force=True,
)
log = logging.getLogger("bot")

# ===================== AYARLAR =====================
TIMEFRAME = "15m"
ACCOUNT_CHECK_SECONDS = 180
SUMMARY_LOG_SECONDS = 180
FAILED_OPEN_COOLDOWN = 10 * 60

# --- Coin secimi ---
MIN_VOLUME = 10_000_000
MAX_VOLUME = 1_500_000_000
MAX_COIN_PRICE = 500.0

# --- HIZ SIRALAMASI VE GEC KALMA FILTRESI (sadece WebSocket verisi) ---
PRESCREEN_WINDOW = 15 * 60          # gec kalma penceresi (15 dk)
PRESCREEN_WARMUP = 12 * 60          # acilis isinma suresi (sn)
HIST_SAMPLE_SECONDS = 10            # fiyat/hacim gecmisi ornekleme sikligi (sn)
SPEED_VOL_WINDOW = 5 * 60           # hacim patlamasi penceresi (5 dk)
SPEED_VOL_BASE_WINDOW = 60 * 60     # baz hacim penceresi (1 saat)
SPEED_VOL_MIN_MULT = 3.0            # son 5 dk hacmi, son 1 saatlik ortalamanin en az 3 kati
SPEED_MOVE_WINDOW = 5 * 60          # fiyat hizi penceresi (5 dk)
SPEED_MIN_MOVE_PCT = 1.0            # son 5 dk'da en az %1 hareket (yukselis veya dusus)
LATE_WINDOW = 15 * 60               # gec kalma kontrol penceresi (15 dk)
LATE_MAX_MOVE_PCT = 4.0             # son 15 dk'da %4'ten fazla gitmisse girme (tepeden/dipten yakalanmasin)

# --- BALINA MODU ---
BALINA_WATCH = 100                  # izlenen coin sayisi (korunan ayar: 100)
BALINA_LOOP = 2                     # kontrol sikligi (sn)
BALINA_PENCERE = 60                 # balina hareketi olcum penceresi (sn)
BALINA_MIN_USDT = 10_000            # tek islem en az bu kadar USDT (ve coinin en buyuk %1'i)
BALINA_MIN_ADET = 4                 # pencerede ayni yonde en az bu kadar balina islemi
BALINA_ARTIS = 3.0                  # balina hacmi onceki dakikalik ortalamanin en az bu kati
BALINA_ORAN = 0.65                  # balina hacminin en az %65'i ayni yonde
BALINA_CVD_MIN = 0.10               # tum islemlerde ayni yonde net alim/satim orani
BALINA_ISINMA = 300                 # coin izlenmeye baslayinca once bu kadar sn normali ogrenilir
BALINA_MIN_ATR_PCT = 0.005          # cok durgun coine girme
BALINA_RISK_PCT = 6.0               # balina riski %6 (korunan ayar: 6)

# --- ONAYLAR ---
FUNDING_ENABLED = True
FUNDING_MAX = 0.0005
FUNDING_CALM = 0.0001
FUNDING_STALE_SECONDS = 300

OI_ENABLED = True
OI_PERIOD = "15m"
OI_BARS = 5
OI_RISE_PCT = 0.5
OI_DROP_PCT = 1.0
OI_CACHE_SECONDS = 300

# --- KAGIT MODU SAYACI ---
PAPER_MODE = False
PAPER_FEE_PCT = 0.10
PAPER_MAX_HOURS = 24
PAPER_MAX_GAP = 120
PAPER_MIN_SAMPLE = 50
PAPER_STATE_FILE = "paper_state.json"

# --- ISLEM VE RISK YONETIMI ---
LEVERAGE = 15
LEV_FALLBACKS = (10, 8, 5, 3)
RISK_PCT = 6.0
MARGIN_PCT = 0.30
MAX_MARGIN_USDT = 8.0
MAX_OPEN = 1
SL_ATR = 2.0
SL_MAX_MARGIN_PCT = 45.0
TP1_RR = 1.5
TP1_CLOSE_PCT = 0.30
MIN_STOP_PCT = 1.0

# --- GECIKMELI GEZEN STOP (TRAILING STOP) ---
# Fiyat, ilk stop mesafesi (R) kadar lehine gittikten sonra trailing stop devreye girer.
TRAIL_DELAY_R = 1.0                 # fiyat en az 1.0 x R (stop mesafesi) lehine gitmeden trailing baslamaz
TRAIL_TIERS = ((2.0, 1.2),)         # kar < 2R: 1.2 x ATR geriden takip
TRAIL_TIGHT_ATR = 0.9               # kar >= 2R: 0.9 x ATR geriden takip
TRAIL_MIN_DIST_PCT = 1.0            # takip mesafesi fiyatin %1'inden az olmaz
TRAIL_MIN_STEP_ATR = 0.30           # stop en az 0.30 ATR ilerlemeden REST'e gidilmez (sik sicramayi onler)
TRAIL_MIN_INTERVAL = 20             # ayni coinde iki stop guncellemesi arasi en az 20 sn
BREAKEVEN_AT_R = 1.2                # kar 1.2R olunca stop en az giris + komisyon payina cekilir
FEE_BUFFER_PCT = 0.12

# --- ZAMAN STOPU ---
TIME_STOP_ENABLED = True
TIME_STOP_MINUTES = 90
TIME_STOP_MIN_R = 0.5

# --- GENEL KORUMALAR ---
COOLDOWN_SECONDS = 2 * 3600
DAILY_LOSS_LIMIT_PCT = 100.0        # gunluk zarar limiti %100 (korunan ayar: 100)
LOSS_LOG_EVERY = 3600
MAX_TRADES_PER_DAY = 0
BACKUP_STOP_GAP_PCT = 0.5
ALLOW_LONG = True
ALLOW_SHORT = True
STATE_FILE = "bot_state.json"
TESTNET = False

LOSS_STREAK_N = 2
LOSS_STREAK_WINDOW = 24 * 3600
LOSS_STREAK_COOLDOWN = 6 * 3600

# --- BTC FILTRESI ---
BTC_FILTER_ENABLED = True
BTC_WINDOW = 15 * 60
BTC_MIN_SPAN = 8 * 60
BTC_BLOCK_PCT = 0.5

# --- ISLEM GUNLUGU ---
JOURNAL_FILE = "trades.csv"
JOURNAL_FIELDS = ["time", "event", "symbol", "side", "confirm", "lev", "entry", "amount", "sl", "tp",
                  "risk_usdt", "pnl_usdt", "fee_usdt", "net_usdt", "hold_min", "reason"]

# --- WebSocket / istek ayarlari ---
WS_URLS = ["wss://fstream.binance.com/market/stream", "wss://fstream.binance.com/stream"]
WS_IDLE_RECONNECT = 30
WS_RESUB_MIN_AGE = 150
MAX_STREAMS = 150
KLINE_KEEP = 120
SEED_LIMIT = 120
SEED_SLEEP = 1.0
SEED_PER_CYCLE = 8
WS_STALE_SECONDS = 45
KLINE_STALE_SECONDS = 600
TRAIL_TICK_SECONDS = 2
TRAIL_CHECK_SECONDS = 20
POSITION_SYNC_SECONDS = 60
REST_TICKER_MIN_GAP = 120

TRADING_ENABLED = (not PAPER_MODE) and os.getenv("TRADING_ENABLED", "1") != "0"

# ===================== TEKIL KOPYA KILIDI (LOCK) =====================
LOCK_FILE = "bot.lock"
lock_fd = None


def acquire_lock():
    global lock_fd
    lock_fd = open(LOCK_FILE, "a+")
    try:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(lock_fd.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock_fd.seek(0)
        lock_fd.truncate()
        lock_fd.write(str(os.getpid()))
        lock_fd.flush()
    except (IOError, OSError) as e:
        if e.errno in (errno.EACCES, errno.EAGAIN):
            log.error("KRITIK: Botun baska bir kopyasi zaten calisiyor! Bu kopya kapatiliyor.")
            sys.exit(0)
        raise


acquire_lock()

PROXY_URL = os.getenv("PROXY_URL")
PROXIES = {"http": PROXY_URL, "https": PROXY_URL} if PROXY_URL else None

exchange_config = {
    "apiKey": os.getenv("BINANCE_API_KEY"),
    "secret": os.getenv("BINANCE_API_SECRET"),
    "enableRateLimit": True,
    "timeout": 30000,
    "options": {
        "adjustForTimeDifference": True,
        "defaultType": "future",
    },
}
if PROXY_URL:
    exchange_config["proxies"] = PROXIES

ex = ccxt.binanceusdm(exchange_config)
if TESTNET:
    ex.set_sandbox_mode(True)


def _tf_ms(tf):
    return int(tf[:-1]) * {"m": 60_000, "h": 3_600_000, "d": 86_400_000}[tf[-1]]


TF_MS = _tf_ms(TIMEFRAME)

# ---------------- BAN / HIZ KORUMASI ----------------
ban_until = 0.0
ban_lock = threading.Lock()
ban_strikes = 0
last_ban_ts = 0.0
BAN_FILE = "ban_state.json"


def _save_ban():
    try:
        with open(BAN_FILE, "w") as f:
            json.dump({"until": ban_until}, f)
    except Exception:
        pass


def _load_ban():
    global ban_until
    try:
        with open(BAN_FILE) as f:
            ban_until = max(ban_until, float(json.load(f).get("until", 0)))
        if ban_until > time.time():
            log.warning(f"Onceki ban suruyor, {int(ban_until - time.time())} sn istek atilmayacak.")
    except Exception:
        pass


def note_ban(err):
    global ban_until, ban_strikes, last_ban_ts
    text = str(err)
    now = time.time()
    wait_until = 0.0
    m = re.search(r"banned until (\d{10,})", text)
    if m:
        wait_until = int(m.group(1)) / 1000.0 + 15
    elif "418" in text or "-1003" in text or "429" in text or "Too many requests" in text:
        with ban_lock:
            if now >= ban_until:
                if now - last_ban_ts > 900:
                    ban_strikes = 0
                ban_strikes = min(ban_strikes + 1, 5)
                last_ban_ts = now
            n = max(ban_strikes, 1)
        wait_until = now + min(120 * 2 ** (n - 1), 1800)
    elif "restricted location" in text or "451" in text:
        wait_until = now + 600
    if wait_until:
        with ban_lock:
            if wait_until > ban_until:
                ban_until = wait_until
                left = int(ban_until - time.time())
                log.error(f"Binance yasagi/limit algilandi, {left} sn istek atilmayacak.")
                _save_ban()
        return True
    return False


def wait_if_banned():
    while True:
        left = ban_until - time.time()
        if left <= 0:
            return
        time.sleep(min(left, 60))


# ---------------- DURUM (STATE) ----------------
trail_state = {}
cooldown = {}
loss_hist = {}
day_state = {}
trail_lock = threading.Lock()
opening_symbols = set()
open_lock = threading.Lock()


def save_state():
    """DIKKAT: cagiran taraf trail_lock'u tutuyor olmali."""
    try:
        with open(STATE_FILE, "w") as f:
            json.dump({"trail": trail_state, "cooldown": cooldown, "day": day_state, "loss_hist": loss_hist}, f)
    except Exception as e:
        log.error(f"State kaydedilemedi: {e}")


def load_state():
    try:
        with open(STATE_FILE) as f:
            loaded = json.load(f)
        if isinstance(loaded.get("trail"), dict):
            trail = loaded["trail"]
            cooldown.update({k: float(v) for k, v in loaded.get("cooldown", {}).items()})
            day_state.update(loaded.get("day", {}))
            try:
                loss_hist.update({k: [float(x) for x in v] for k, v in (loaded.get("loss_hist") or {}).items()})
            except Exception:
                pass
        else:
            trail = loaded
        for st in trail.values():
            st.setdefault("side", "long")
            st.setdefault("ext", st.pop("high", st.get("sl_price", 0)))
            st.setdefault("orig_amount", st.get("amount", 0))
            st.setdefault("tp_state", "pending")
            st.setdefault("opened_at", time.time())
        trail_state.update(trail)
        log.info(f"State yuklendi: {list(trail_state.keys())}")
    except Exception:
        pass


# ---------------- ISLEM GUNLUGU (JOURNAL) ----------------
journal_lock = threading.Lock()


def journal(event, symbol, **kw):
    row = {"time": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()), "event": event, "symbol": symbol}
    row.update({k: v for k, v in kw.items() if k in JOURNAL_FIELDS})
    log.info("JURNAL " + json.dumps(row, ensure_ascii=False))
    try:
        with journal_lock:
            new = not os.path.exists(JOURNAL_FILE)
            with open(JOURNAL_FILE, "a", newline="") as f:
                w = csv.DictWriter(f, fieldnames=JOURNAL_FIELDS, extrasaction="ignore")
                if new:
                    w.writeheader()
                w.writerow(row)
    except Exception as e:
        log.warning(f"Gunluk dosyaya yazilamadi: {e}")


def fee_in_usdt(fee):
    cost = float((fee or {}).get("cost") or 0)
    cur = (fee or {}).get("currency") or "USDT"
    if cost == 0 or cur in ("USDT", "USDC", "BNFCR"):
        return cost
    with ws_lock:
        t = tickers.get(f"{cur}USDT")
    price = float(t["price"]) if t else float(ex.fetch_ticker(f"{cur}/USDT:USDT")["last"])
    return cost * price


def note_trade_result(symbol, net):
    if net is None:
        return
    now = time.time()
    with trail_lock:
        hist = [t for t in loss_hist.get(symbol, []) if now - t < LOSS_STREAK_WINDOW]
        hist = hist + [now] if net < 0 else []
        loss_hist[symbol] = hist
        hit = len(hist) >= LOSS_STREAK_N
        if hit:
            cooldown[symbol] = max(cooldown.get(symbol, 0.0), now + LOSS_STREAK_COOLDOWN)
        save_state()
    if hit:
        log.warning(f"{symbol}: {LOSS_STREAK_WINDOW // 3600} saatte {len(hist)} zararli kapanis, "
                    f"{LOSS_STREAK_COOLDOWN // 3600} saat beklemeye alindi.")


def journal_close(symbol, st, reason):
    if not st:
        return
    opened_at = float(st.get("opened_at") or time.time())
    pnl = fee = net = None
    try:
        wait_if_banned()
        trades = ex.fetch_my_trades(symbol, since=int(opened_at * 1000) - 60_000, limit=100)
        pnl = 0.0
        fee = 0.0
        for t in trades:
            info = t.get("info") or {}
            pnl += float(info.get("realizedPnl") or 0)
            fee += fee_in_usdt(t.get("fee"))
        net = pnl - fee
    except Exception as e:
        log.warning(f"{symbol} gunluk icin islem gecmisi okunamadi: {e}")
        note_ban(e)
    journal("close", symbol, side=st.get("side"), lev=st.get("lev"), entry=st.get("entry"),
            pnl_usdt=round(pnl, 4) if pnl is not None else "",
            fee_usdt=round(fee, 4) if fee is not None else "",
            net_usdt=round(net, 4) if net is not None else "",
            hold_min=round((time.time() - opened_at) / 60),
            reason=f"{reason} [tetik={st.get('trigger', 'balina')}]")
    note_trade_result(symbol, net)


# =====================================================================
#     WEBSOCKET VERI KATMANI (RFC 6455 istemcisi)
# =====================================================================
class MiniWS:
    GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    MAX_FRAME = 32 * 1024 * 1024

    def __init__(self, url, proxy_url=None, ssl_context=None, connect_timeout=15.0, read_timeout=1.0):
        self.url = url
        self.proxy_url = proxy_url
        self.ssl_context = ssl_context
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.sock = None
        self.buf = bytearray()
        self.send_lock = threading.Lock()
        self.frag_data = bytearray()

    @staticmethod
    def _read_http_head(sock):
        data = bytearray()
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                raise ConnectionError("sunucu HTTP basligi gelmeden baglantiyi kapatti")
            data += chunk
            if len(data) > 65536:
                raise ConnectionError("HTTP basligi cok buyuk")
        head, _, rest = bytes(data).partition(b"\r\n\r\n")
        return head, rest

    @staticmethod
    def _xor(data, mask):
        n = len(data)
        if n == 0:
            return b""
        full = (mask * (n // 4 + 1))[:n]
        return (int.from_bytes(data, "big") ^ int.from_bytes(full, "big")).to_bytes(n, "big")

    def connect(self):
        u = urlparse(self.url)
        secure = u.scheme == "wss"
        host = u.hostname
        port = u.port or (443 if secure else 80)
        path = (u.path or "/") + (("?" + u.query) if u.query else "")

        proxy = urlparse(self.proxy_url) if self.proxy_url else None
        if proxy is not None and (not proxy.hostname or proxy.scheme.startswith("socks")):
            proxy = None

        if proxy is not None:
            sock = socket.create_connection((proxy.hostname, proxy.port or 8080), timeout=self.connect_timeout)
            req = f"CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n"
            if proxy.username:
                cred = f"{unquote(proxy.username)}:{unquote(proxy.password or '')}".encode()
                req += "Proxy-Authorization: Basic " + base64.b64encode(cred).decode() + "\r\n"
            sock.sendall((req + "\r\n").encode())
            try:
                head, _ = self._read_http_head(sock)
            except Exception:
                sock.close()
                raise
            status = head.split(b"\r\n", 1)[0].decode("latin1")
            if len(status.split()) < 2 or status.split()[1] != "200":
                sock.close()
                raise ConnectionError(f"proxy CONNECT reddetti: {status}")
        else:
            sock = socket.create_connection((host, port), timeout=self.connect_timeout)

        try:
            if secure:
                ctx = self.ssl_context or ssl.create_default_context()
                sock = ctx.wrap_socket(sock, server_hostname=host)
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            key = base64.b64encode(os.urandom(16)).decode()
            host_hdr = host if port in (80, 443) else f"{host}:{port}"
            sock.sendall((
                f"GET {path} HTTP/1.1\r\nHost: {host_hdr}\r\nUpgrade: websocket\r\n"
                f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                f"Sec-WebSocket-Version: 13\r\nUser-Agent: Mozilla/5.0\r\n\r\n"
            ).encode())
            head, rest = self._read_http_head(sock)
            lines = head.decode("latin1").split("\r\n")
            status = lines[0]
            parts = status.split()
            if len(parts) < 2 or parts[1] != "101":
                body = rest[:200].decode("utf-8", "replace").strip()
                raise ConnectionError(f"el sikisma reddedildi: {status} {body}")
            headers = {}
            for ln in lines[1:]:
                if ":" in ln:
                    k, v = ln.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            expect = base64.b64encode(hashlib.sha1(key.encode() + self.GUID).digest()).decode()
            if headers.get("sec-websocket-accept") != expect:
                raise ConnectionError("el sikisma dogrulanamadi (Sec-WebSocket-Accept)")
            self.buf = bytearray(rest)
            sock.settimeout(self.read_timeout)
            self.sock = sock
        except Exception:
            try:
                sock.close()
            except Exception:
                pass
            raise

    def _fill(self):
        try:
            chunk = self.sock.recv(65536)
        except socket.timeout:
            return False
        except ssl.SSLWantReadError:
            return False
        if not chunk:
            raise ConnectionError("sunucu baglantiyi kapatti")
        self.buf += chunk
        return True

    def _frame(self):
        b = self.buf
        if len(b) < 2:
            return None
        b1, b2 = b[0], b[1]
        fin = bool(b1 & 0x80)
        op = b1 & 0x0F
        masked = bool(b2 & 0x80)
        ln = b2 & 0x7F
        pos = 2
        if ln == 126:
            if len(b) < 4:
                return None
            ln = struct.unpack(">H", bytes(b[2:4]))[0]
            pos = 4
        elif ln == 127:
            if len(b) < 10:
                return None
            ln = struct.unpack(">Q", bytes(b[2:10]))[0]
            pos = 10
        mask = b""
        if masked:
            if len(b) < pos + 4:
                return None
            mask = bytes(b[pos:pos + 4])
            pos += 4
        if ln > self.MAX_FRAME:
            raise ConnectionError("cerceve cok buyuk")
        if len(b) < pos + ln:
            return None
        payload = bytes(b[pos:pos + ln])
        del b[:pos + ln]
        if masked:
            payload = self._xor(payload, mask)
        return fin, op, payload

    def _send(self, op, payload=b""):
        n = len(payload)
        hdr = bytearray([0x80 | op])
        if n < 126:
            hdr.append(0x80 | n)
        elif n < 65536:
            hdr.append(0x80 | 126)
            hdr += struct.pack(">H", n)
        else:
            hdr.append(0x80 | 127)
            hdr += struct.pack(">Q", n)
        mask = os.urandom(4)
        data = bytes(hdr) + mask + self._xor(payload, mask)
        with self.send_lock:
            self.sock.sendall(data)

    def send_pong(self):
        self._send(0xA, b"")

    def send_text(self, text):
        self._send(0x1, text.encode())

    def recv(self):
        while True:
            fr = self._frame()
            if fr is None:
                if not self._fill():
                    return None
                continue
            fin, op, payload = fr
            if op == 0x9:
                self._send(0xA, payload)
                continue
            if op == 0xA:
                continue
            if op == 0x8:
                try:
                    self._send(0x8, payload[:2])
                except Exception:
                    pass
                raise ConnectionError("sunucu baglantiyi kapatti (close)")
            if op in (0x1, 0x2):
                self.frag_data = bytearray(payload)
            elif op == 0x0:
                self.frag_data += payload
            else:
                continue
            if fin:
                data = bytes(self.frag_data)
                self.frag_data = bytearray()
                return data.decode("utf-8", "replace")

    def close(self):
        s = self.sock
        self.sock = None
        if s is None:
            return
        try:
            self.sock = s
            self._send(0x8, b"")
        except Exception:
            pass
        self.sock = None
        try:
            s.close()
        except Exception:
            pass


ws_lock = threading.Lock()
tickers = {}          # "BTCUSDT" -> {"price": float, "vol": float}
tick_hist = {}        # "BTCUSDT" -> deque([(zaman, fiyat, 24s_hacim), ...])
funding = {}          # "BTCUSDT" -> funding orani
funding_ts = 0.0
hot_ts = {}
tickers_ts = 0.0
first_tick_ts = 0.0
klines = {}           # "BTCUSDT" -> [[t, o, h, l, c, v, kapandi_mi], ...]
kline_ts = {}
dirty = set()
subscribed = set()
ws_connected = False
rest_ticker_ts = 0.0
last_scan = {"time": 0.0, "kaynak": "-", "adaylar": [], "hareketli": []}
COLS = ["timestamp", "open", "high", "low", "close", "volume", "closed"]
STABLE_BASES = {"USDC", "BUSD", "FDUSD", "TUSD", "USDP", "DAI", "EUR", "AEUR", "EURI", "USD1", "XUSD"}
START_TS = time.time()
HIST_MAXLEN = int((SPEED_VOL_BASE_WINDOW + 600) / HIST_SAMPLE_SECONDS) + 20


def to_raw(symbol):
    return symbol.split("/")[0] + "USDT"


def to_ccxt(raw):
    return f"{raw[:-4]}/USDT:USDT"


def ws_healthy():
    return (time.time() - tickers_ts) < WS_STALE_SECONDS


def wait_for_ws(timeout=30):
    if time.time() - START_TS > 300:
        return
    t0 = time.time()
    while time.time() - t0 < timeout:
        if ws_healthy() and first_tick_ts and time.time() - first_tick_ts >= 8:
            return
        time.sleep(1)


def ws_on_message(text):
    global tickers_ts, first_tick_ts, funding_ts
    try:
        msg = json.loads(text)
    except Exception:
        return
    if not isinstance(msg, dict):
        return
    data = msg.get("data")
    if data is None:
        return
    stream = msg.get("stream", "")

    if stream == "!miniTicker@arr":
        now = time.time()
        with ws_lock:
            for it in data:
                try:
                    raw = it["s"]
                    price = float(it["c"])
                    vol = float(it["q"])
                except (KeyError, ValueError, TypeError):
                    continue
                tickers[raw] = {"price": price, "vol": vol}
                h = tick_hist.get(raw)
                if h is None:
                    h = tick_hist[raw] = deque(maxlen=HIST_MAXLEN)
                if not h or now - h[-1][0] >= HIST_SAMPLE_SECONDS:
                    h.append((now, price, vol))
            tickers_ts = now
            if not first_tick_ts:
                first_tick_ts = now

    elif stream.startswith("!markPrice@arr"):
        now = time.time()
        with ws_lock:
            for it in data:
                try:
                    funding[it["s"]] = float(it["r"])
                except (KeyError, ValueError, TypeError):
                    continue
            funding_ts = now

    elif "@kline_" in stream:
        try:
            k = data["k"]
            raw = data["s"]
            row = [int(k["t"]), float(k["o"]), float(k["h"]), float(k["l"]),
                   float(k["c"]), float(k["v"]), bool(k["x"])]
        except (KeyError, ValueError, TypeError):
            return
        with ws_lock:
            arr = klines.setdefault(raw, [])
            if not arr:
                arr.append(row)
            elif arr[-1][0] == row[0]:
                arr[-1] = row
            elif row[0] > arr[-1][0]:
                if row[0] - arr[-1][0] > TF_MS * 1.5 or not arr[-1][6]:
                    dirty.add(raw)
                arr[-1][6] = True
                arr.append(row)
                if len(arr) > KLINE_KEEP:
                    del arr[0]
            kline_ts[raw] = time.time()


def ws_build_url(base):
    with ws_lock:
        syms = sorted(subscribed)
    streams = ["!miniTicker@arr"]
    if FUNDING_ENABLED:
        streams.append("!markPrice@arr")
    streams += [f"{r.lower()}@kline_{TIMEFRAME}" for r in syms]
    return f"{base}?streams={'/'.join(streams)}", set(syms)


def ws_thread():
    global ws_connected
    idx = 0
    fails = 0
    while True:
        base = WS_URLS[idx % len(WS_URLS)]
        url, conn_syms = ws_build_url(base)
        started = time.time()
        got_data = False
        client = None
        try:
            client = MiniWS(url, proxy_url=PROXY_URL)
            client.connect()
            ws_connected = True
            log.info(f"WebSocket baglandi: {base} ({len(conn_syms)} mum akisi)")
            last_rx = time.time()
            last_pong = last_rx
            while True:
                msg = client.recv()
                now = time.time()
                if msg is not None:
                    last_rx = now
                    if not got_data:
                        got_data = True
                        log.info("WebSocket veri akisi basladi.")
                    ws_on_message(msg)
                elif now - last_rx > WS_IDLE_RECONNECT:
                    raise ConnectionError(f"{WS_IDLE_RECONNECT} sn boyunca veri gelmedi")
                if now - last_pong > 60:
                    client.send_pong()
                    last_pong = now
                with ws_lock:
                    missing = len(subscribed - conn_syms)
                if missing and now - started > WS_RESUB_MIN_AGE:
                    log.info(f"WebSocket yeni coin akislari icin yeniden baglaniyor (+{missing} coin).")
                    break
                if now - started > 23 * 3600:
                    break
        except Exception as e:
            log.error(f"WebSocket hatasi ({base}): {type(e).__name__}: {e}")
        finally:
            ws_connected = False
            if client is not None:
                client.close()

        if got_data:
            fails = 0
            time.sleep(1)
        else:
            fails += 1
            idx += 1
            time.sleep(min(3 * fails, 30))


# ---------------- COIN LISTESI VE HIZ SIRALAMASI ----------------
def symbols_from_cache():
    with ws_lock:
        snap = dict(tickers)
    valid = {}
    for raw, t in snap.items():
        if not raw.endswith("USDT"):
            continue
        if raw[:-4] in STABLE_BASES:
            continue
        if 0 < t["price"] <= MAX_COIN_PRICE and MIN_VOLUME <= t["vol"] <= MAX_VOLUME:
            valid[to_ccxt(raw)] = t["vol"]
    return sorted(valid, key=valid.get, reverse=True)


def is_tradfi(symbol):
    try:
        info = ((ex.markets or {}).get(symbol) or {}).get("info") or {}
        ctype = str(info.get("contractType", "")).upper()
        utype = str(info.get("underlyingType", "")).upper()
        subs = [str(x).upper() for x in (info.get("underlyingSubType") or [])]
        if "TRADIFI" in ctype or "TRADFI" in ctype:
            return True
        if utype in ("EQUITY", "COMMODITY", "TRADFI", "TRADIFI", "FX", "FOREX"):
            return True
        return any("TRADFI" in s or "TRADIFI" in s for s in subs)
    except Exception:
        return False


def refresh_tickers_rest():
    global rest_ticker_ts
    wait_if_banned()
    data = ex.fetch_tickers()
    with ws_lock:
        for t in data.values():
            info = t.get("info") or {}
            try:
                tickers[info["symbol"]] = {
                    "price": float(info["lastPrice"]),
                    "vol": float(info["quoteVolume"]),
                }
            except (KeyError, ValueError, TypeError):
                continue
    rest_ticker_ts = time.time()


def get_dynamic_symbols():
    if not ws_healthy() and time.time() - rest_ticker_ts > REST_TICKER_MIN_GAP:
        try:
            refresh_tickers_rest()
        except Exception as e:
            log.error(f"Semboller (REST yedek) cekilirken hata: {e}")
            note_ban(e)
    return symbols_from_cache()


def _sample_at(h, target_ts):
    """target_ts veya sonrasindaki ilk ornegi dondurur."""
    for smp in h:
        if smp[0] >= target_ts:
            return smp
    return None


def coin_speed_metrics(raw):
    """
    Hiz siralamasi ve gec kalma metrikleri (sadece WS gecmisinden):
      - vol_mult: son 5 dk hacmi / son 1 saatlik ortalama 5 dk hacmi (>= 3.0)
      - move_5m_pct: son 5 dk % fiyat degisimi (mutlak deger >= %1.0)
      - move_15m_pct: son 15 dk % fiyat degisimi (mutlak deger <= %4.0 gec kalma limiti)
      - speed_score: siralama puani
    """
    with ws_lock:
        h = list(tick_hist.get(raw, ()))
    if len(h) < 2:
        return None
    t_now, p_now, v_now = h[-1]

    # 15 dk gec kalma kontrolu
    ref_15 = _sample_at(h, t_now - LATE_WINDOW)
    if ref_15 is None or (t_now - ref_15[0]) < PRESCREEN_WARMUP or ref_15[1] <= 0:
        return None
    move_15m_pct = (p_now / ref_15[1] - 1.0) * 100.0

    # 5 dk fiyat hizi kontrolu
    ref_5 = _sample_at(h, t_now - SPEED_MOVE_WINDOW)
    if ref_5 is None or (t_now - ref_5[0]) < 180 or ref_5[1] <= 0:
        return None
    move_5m_pct = (p_now / ref_5[1] - 1.0) * 100.0

    # 5 dk hacim patlamasi (son 1 saatlik ortalamaya gore; gecmis henuz 1 saate ulasmadiysa mevcut pencere oranlanir)
    ref_1h = _sample_at(h, t_now - SPEED_VOL_BASE_WINDOW) or h[0]
    span_5 = max(t_now - ref_5[0], 1.0)
    span_base = max(t_now - ref_1h[0], span_5)
    vol_5 = max(v_now - ref_5[2], 0.0)
    vol_base_total = max(v_now - ref_1h[2], 0.0)

    # 24 saatlik rolling hacimde nadir dusus olursa gercekci baz olarak 24s ortalamasini kullan
    rate_5 = vol_5 / span_5
    rate_base = (vol_base_total / span_base) if vol_base_total > 0 else (v_now / 86400.0)
    vol_mult = (rate_5 / rate_base) if rate_base > 0 else 0.0

    speed_score = abs(move_5m_pct) * min(max(vol_mult, 0.5), 10.0)
    return {
        "vol_mult": vol_mult,
        "move_5m_pct": move_5m_pct,
        "move_15m_pct": move_15m_pct,
        "speed_score": speed_score,
    }


def screen_fast_coins(symbols):
    """
    Tum coinleri hiz kriterlerine gore suzer ve en hizlidan yavasa siralar:
      1) Son 5 dk hacmi, son 1 saatlik ortalamanin en az SPEED_VOL_MIN_MULT (3x) kati
      2) Son 5 dk fiyat hareketi en az %SPEED_MIN_MOVE_PCT (%1)
      3) Son 15 dk fiyat hareketi %LATE_MAX_MOVE_PCT (%4) altinda (gec kalmamis)
    """
    ready_count = 0
    passed = []
    for s in symbols:
        m = coin_speed_metrics(to_raw(s))
        if m is None:
            continue
        ready_count += 1
        if m["vol_mult"] < SPEED_VOL_MIN_MULT:
            continue
        if abs(m["move_5m_pct"]) < SPEED_MIN_MOVE_PCT:
            continue
        if abs(m["move_15m_pct"]) > LATE_MAX_MOVE_PCT:
            continue
        passed.append({"symbol": s, **m})
    if ready_count == 0:
        return None
    passed.sort(key=lambda x: x["speed_score"], reverse=True)
    return passed[:BALINA_WATCH]


def mark_hot(symbols):
    now = time.time()
    with ws_lock:
        for s in symbols:
            hot_ts[to_raw(s)] = now


def window_change_pct(raw, win_sec=BTC_WINDOW, min_span=BTC_MIN_SPAN):
    with ws_lock:
        h = list(tick_hist.get(raw, ()))
    if len(h) < 2:
        return None
    t_now, p_now, _ = h[-1]
    ref = _sample_at(h, t_now - win_sec)
    if ref is None or ref[1] <= 0 or (t_now - ref[0]) < min_span:
        return None
    return (p_now / ref[1] - 1.0) * 100.0


def btc_change_pct():
    return window_change_pct("BTCUSDT")


def funding_rate(raw):
    if not FUNDING_ENABLED:
        return None
    with ws_lock:
        if time.time() - funding_ts > FUNDING_STALE_SECONDS:
            return None
        return funding.get(raw)


oi_cache = {}


def oi_change_pct(symbol):
    now = time.time()
    cached = oi_cache.get(symbol)
    if cached and now - cached[0] < OI_CACHE_SECONDS:
        return cached[1]
    if ban_until > now:
        return None
    chg = None
    try:
        rows = ex.fetch_open_interest_history(symbol, OI_PERIOD, None, OI_BARS)
        rows = sorted(rows or [], key=lambda r: r.get("timestamp") or 0)
        vals = []
        for r in rows:
            v = r.get("openInterestValue")
            if v is None:
                v = r.get("openInterestAmount")
            if v is not None:
                vals.append(float(v))
        if len(vals) >= 2 and vals[0] > 0:
            chg = (vals[-1] / vals[0] - 1.0) * 100.0
    except Exception as e:
        log.warning(f"{symbol} OI okunamadi: {e}")
        note_ban(e)
    oi_cache[symbol] = (now, chg)
    return chg


# ---------------- MUM VERISI (ATR ICIN) ----------------
def is_fresh(raw):
    with ws_lock:
        arr = klines.get(raw)
        return (
            bool(arr)
            and len(arr) >= 30
            and raw not in dirty
            and (time.time() - kline_ts.get(raw, 0)) < KLINE_STALE_SECONDS
        )


def ensure_streams(symbols):
    with trail_lock:
        protect = {to_raw(s) for s in trail_state}
    with ws_lock:
        new = [to_raw(s) for s in symbols if to_raw(s) not in subscribed]
        room = MAX_STREAMS - len(subscribed)
        if len(new) > room:
            need = len(new) - room
            cands = sorted((r for r in subscribed if r not in protect and r not in new),
                           key=lambda r: hot_ts.get(r, 0.0))
            for r in cands[:need]:
                subscribed.discard(r)
                klines.pop(r, None)
                kline_ts.pop(r, None)
                dirty.discard(r)
            room = MAX_STREAMS - len(subscribed)
        new = new[:max(0, room)]
        subscribed.update(new)
    if new:
        log.info(f"{len(new)} aday coin icin mum akisi isteniyor.")


def seed_symbol(symbol):
    raw = to_raw(symbol)
    ohlcv = ex.fetch_ohlcv(symbol, timeframe=TIMEFRAME, limit=SEED_LIMIT)
    rows = [[int(r[0]), r[1], r[2], r[3], r[4], r[5], True] for r in ohlcv]
    if rows:
        rows[-1][6] = False
    with ws_lock:
        existing = klines.get(raw, [])
        if rows:
            last_t = rows[-1][0]
            same = [r for r in existing if r[0] == last_t]
            if same:
                rows[-1] = same[-1]
            rows = rows + [r for r in existing if r[0] > last_t]
        klines[raw] = rows[-KLINE_KEEP:]
        kline_ts[raw] = time.time()
        dirty.discard(raw)


def prepare_data(symbols, skip):
    ensure_streams(symbols)
    need = [s for s in symbols if s not in skip and not is_fresh(to_raw(s))]
    if not need:
        return
    need = need[:SEED_PER_CYCLE]
    for s in need:
        wait_if_banned()
        try:
            seed_symbol(s)
        except Exception as e:
            log.error(f"{s} gecmis mum hatasi: {e}")
            if note_ban(e):
                break
        time.sleep(SEED_SLEEP)


def get_df(symbol):
    raw = to_raw(symbol)
    with ws_lock:
        rows = [r[:] for r in klines.get(raw, [])]
    if len(rows) < 20:
        return None
    df = pd.DataFrame(rows, columns=COLS)
    if not rows[-1][6]:
        df = df.iloc[:-1]
    prev_close = df["close"].shift()
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev_close).abs(),
        (df["low"] - prev_close).abs(),
    ], axis=1).max(axis=1)
    df["atr"] = tr.rolling(14).mean()
    return df


def fetch_df_rest(symbol, timeframe, limit=60):
    ohlcv = ex.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
    df = pd.DataFrame(ohlcv, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df = df.iloc[:-1].copy()
    prev_close = df["close"].shift()
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev_close).abs(),
        (df["low"] - prev_close).abs(),
    ], axis=1).max(axis=1)
    df["atr"] = tr.rolling(14).mean()
    return df


# ---------------- KORUMA EMIRLERI ----------------
def sl_distance(price, atr, lev):
    cap = price * (SL_MAX_MARGIN_PCT / 100.0) / max(float(lev), 1.0)
    return min(SL_ATR * atr, cap)


def tp_price_for(symbol, entry, atr, side, lev, dist=None):
    dist = (dist or sl_distance(entry, atr, lev)) * TP1_RR
    raw = entry + dist if side == "long" else entry - dist
    return float(ex.price_to_precision(symbol, raw))


def calc_tp_amount(symbol, amount):
    try:
        tp_amount = float(ex.amount_to_precision(symbol, amount * TP1_CLOSE_PCT))
    except Exception as e:
        log.warning(f"{symbol} kar-al miktari hesaplanamadi: {e}")
        return 0.0
    if tp_amount <= 0 or tp_amount > amount * (TP1_CLOSE_PCT + 0.10):
        return 0.0
    return tp_amount


def cancel_safe(order_id, symbol):
    last_err = None
    for params in ({}, {"trigger": True}):
        try:
            ex.cancel_order(order_id, symbol, params)
            return True
        except Exception as e:
            last_err = e
            continue
    log.warning(f"{symbol} emir iptal edilemedi (id={order_id}): {last_err}")
    return False


def cancel_all_safe(symbol):
    for params in ({}, {"trigger": True}):
        try:
            ex.cancel_all_orders(symbol, params)
        except Exception:
            pass


def _raw_type(o):
    info = o.get("info") or {}
    for k in ("orderType", "origType", "type"):
        v = info.get(k)
        if v:
            return str(v).upper()
    return str(o.get("type") or "").upper()


class OrderReadError(Exception):
    pass


def scan_exit_orders(symbol, exit_side):
    stops, tps, amounts = {}, {}, {}
    for params in ({}, {"trigger": True}):
        try:
            orders = ex.fetch_open_orders(symbol, params=params)
        except Exception as e:
            log.warning(f"{symbol} acik emirler okunamadi {params}: {e}")
            note_ban(e)
            raise OrderReadError(f"{symbol}: {e}") from e
        for o in orders:
            if o.get("side") != exit_side:
                continue
            info = o.get("info") or {}
            raw = _raw_type(o)
            is_tp = raw.startswith("TAKE_PROFIT")
            if not (is_tp or raw.startswith("STOP") or o.get("stopLossPrice")):
                continue
            price = (o.get("stopLossPrice") or o.get("stopPrice") or o.get("triggerPrice")
                     or info.get("stopPrice") or info.get("triggerPrice"))
            try:
                price = float(price)
            except (TypeError, ValueError):
                continue
            if price <= 0 or o.get("id") is None:
                continue
            (tps if is_tp else stops)[o["id"]] = price
            try:
                amt = o.get("amount")
                if amt is None:
                    amt = info.get("origQty") or info.get("quantity")
                if amt is not None:
                    amounts[o["id"]] = float(amt)
            except (TypeError, ValueError):
                pass
    return list(stops.items()), list(tps.items()), amounts


def enforce_single_tp(symbol, exit_side):
    tps = scan_exit_orders(symbol, exit_side)[1]
    if not tps:
        return None
    tps.sort(key=lambda x: str(x[0]).zfill(20))
    keep_id = tps[-1][0]
    if len(tps) > 1:
        removed = sum(1 for oid, _ in tps[:-1] if cancel_safe(oid, symbol))
        log.warning(f"{symbol}: {len(tps)} kar-al emri bulundu, {removed} fazla iptal edildi.")
    return keep_id


def place_tp_once(symbol, exit_side, tp_amount, tp_price):
    try:
        existing = scan_exit_orders(symbol, exit_side)[1]
    except OrderReadError:
        log.warning(f"{symbol}: emirler okunamadi, kar-al simdilik konmadi.")
        return None
    if existing:
        try:
            return enforce_single_tp(symbol, exit_side)
        except OrderReadError:
            return existing[-1][0]

    new_id = None
    try:
        order = ex.create_order(symbol, "TAKE_PROFIT_MARKET", exit_side, tp_amount, None,
                                {"stopPrice": tp_price, "reduceOnly": True})
        new_id = order.get("id")
    except Exception as e:
        log.error(f"{symbol} TP gonderilirken hata: {e}")
        note_ban(e)
        time.sleep(2)
        try:
            if not scan_exit_orders(symbol, exit_side)[1]:
                return None
        except OrderReadError:
            return None

    time.sleep(1)
    try:
        return enforce_single_tp(symbol, exit_side) or new_id
    except OrderReadError:
        return new_id


def place_protection(symbol, entry, amount, atr, side="long", lev=1):
    exit_side = "sell" if side == "long" else "buy"
    sl_dist = sl_distance(entry, atr, lev)
    sl_raw = entry - sl_dist if side == "long" else entry + sl_dist
    sl_price = float(ex.price_to_precision(symbol, sl_raw))
    tp_price = tp_price_for(symbol, entry, atr, side, lev, sl_dist)
    tp_amount = calc_tp_amount(symbol, amount)

    try:
        sl_order = ex.create_order(symbol, "STOP_MARKET", exit_side, amount, None,
                                   {"stopPrice": sl_price, "reduceOnly": True})
        log.info(f"SL kondu: {symbol} @ {sl_price}")
    except Exception as e:
        log.error(f"{symbol} SL konamadi: {e}")
        return None

    tp_id = None
    if tp_amount > 0:
        tp_id = place_tp_once(symbol, exit_side, tp_amount, tp_price)
        if tp_id is not None:
            roi = abs(tp_price - entry) / entry * lev * 100
            log.info(f"TP kondu (%{TP1_CLOSE_PCT*100:.0f} kapanir, marjinde ~%{roi:.1f}): "
                     f"{symbol} @ {tp_price} miktar={tp_amount}")
        else:
            log.error(f"{symbol} TP konamadi")
    return {"sl_id": sl_order.get("id"), "sl_price": sl_price,
            "tp_id": tp_id, "tp_price": tp_price, "tp_amount": tp_amount}


def fetch_position_amount(symbol):
    for p in ex.fetch_positions([symbol]):
        if p.get("symbol") == symbol:
            c = float(p.get("contracts") or 0)
            if c > 0:
                return float(ex.amount_to_precision(symbol, c))
    return 0.0


def restore_missing_tp(symbol):
    with trail_lock:
        st = trail_state.get(symbol)
        if not st:
            return
        st["notp_n"] = st.get("notp_n", 0) + 1
        if st["notp_n"] < 2:
            return
        snap = dict(st)
    side = snap["side"]
    exit_side = "sell" if side == "long" else "buy"
    orig = float(snap.get("orig_amount") or 0)
    try:
        pos_amt = fetch_position_amount(symbol)
        if orig <= 0 or pos_amt <= 0:
            return
        tp_amount = calc_tp_amount(symbol, orig)
        if pos_amt < orig * 0.9 or tp_amount <= 0:
            with trail_lock:
                cur = trail_state.get(symbol)
                if cur:
                    cur["tp_state"] = "done"
                    save_state()
            return
        tp_price = float(snap.get("tp_price") or tp_price_for(
            symbol, float(snap["entry"]), float(snap["atr"]), side, float(snap.get("lev") or LEVERAGE)))
        if place_tp_once(symbol, exit_side, tp_amount, tp_price) is not None:
            with trail_lock:
                cur = trail_state.get(symbol)
                if cur:
                    cur["notp_n"] = 0
                    cur["tp_price"] = tp_price
                    save_state()
            log.info(f"{symbol}: eksik kar-al tekrar kondu @ {tp_price}")
    except Exception as e:
        log.warning(f"{symbol} kar-al yenilenemedi: {e}")
        note_ban(e)


def restore_missing_stop(symbol):
    with trail_lock:
        st = trail_state.get(symbol)
        if not st:
            return
        st["nostop_n"] = st.get("nostop_n", 0) + 1
        n = st["nostop_n"]
        side, entry, atr = st["side"], float(st["entry"]), float(st["atr"])
        lev = float(st.get("lev") or LEVERAGE)
        amount = float(st.get("amount") or 0)
        target = float(st.get("sl_price") or 0)
    if n < 2:
        return
    exit_side = "sell" if side == "long" else "buy"
    try:
        price = float(ex.fetch_ticker(symbol)["last"])
        pos_amt = fetch_position_amount(symbol)
        if target <= 0:
            d = sl_distance(entry, atr, lev)
            target = entry - d if side == "long" else entry + d
        sl_price = float(ex.price_to_precision(symbol, target))
    except Exception as e:
        log.warning(f"{symbol}: eksik stop icin veri okunamadi: {e}")
        note_ban(e)
        return
    if pos_amt <= 0:
        return
    already_past = price <= sl_price if side == "long" else price >= sl_price
    if already_past:
        log.warning(f"{symbol}: stop yoktu ve fiyat stop seviyesini gecmis, kapatiliyor.")
        close_tracked_position(symbol, "stop yok + fiyat gecmis", "stop yoktu, fiyat stopu gecmisti")
        return
    try:
        order = ex.create_order(symbol, "STOP_MARKET", exit_side, pos_amt or amount, None,
                                {"stopPrice": sl_price, "reduceOnly": True})
    except Exception as e:
        log.error(f"{symbol} eksik stop yenilenemedi: {e}")
        if note_ban(e) or isinstance(e, ccxt.NetworkError):
            return
        close_tracked_position(symbol, "stop konamadi", "stop yoktu ve konamadi")
        return
    with trail_lock:
        cur = trail_state.get(symbol)
        if cur:
            cur["sl_id"] = order.get("id")
            cur["sl_price"] = sl_price
            cur["nostop_n"] = 0
            save_state()
    log.warning(f"{symbol}: borsada stop yoktu, yeni SL kondu @ {sl_price}")


def dedupe_stops(symbol):
    with trail_lock:
        st = trail_state.get(symbol)
        if not st:
            return
        exit_side = "sell" if st["side"] == "long" else "buy"
        tp_state = st.get("tp_state", "pending")
        orig = float(st.get("orig_amount") or 0)
        cur = float(st.get("amount") or 0)
    try:
        stops, tps, amounts = scan_exit_orders(symbol, exit_side)
    except OrderReadError:
        return

    if tp_state != "done" and orig > 0 and 0 < cur < orig * 0.9:
        tp_state = "done"
        with trail_lock:
            cu = trail_state.get(symbol)
            if cu:
                cu["tp_state"] = "done"
                save_state()
        log.info(f"{symbol}: ilk kar-al gerceklesti ({orig} -> {cur}).")

    if tp_state == "done":
        if tps:
            sum(1 for oid, _ in tps if cancel_safe(oid, symbol))
    else:
        if len(tps) > 1:
            tps.sort(key=lambda x: str(x[0]).zfill(20))
            sum(1 for oid, _ in tps[:-1] if cancel_safe(oid, symbol))
            tps = tps[-1:]
        if tps and orig > 0:
            oid, tpx = tps[0]
            amt = amounts.get(oid)
            expected = calc_tp_amount(symbol, orig)
            if amt is not None and expected > 0 and amt > expected * 1.2:
                if cancel_safe(oid, symbol):
                    place_tp_once(symbol, exit_side, expected, tpx)

    if tp_state != "done":
        if tps:
            with trail_lock:
                ct = trail_state.get(symbol)
                if ct:
                    ct["notp_n"] = 0
        elif stops:
            restore_missing_tp(symbol)

    if not stops:
        restore_missing_stop(symbol)
        return
    with trail_lock:
        cs = trail_state.get(symbol)
        if cs:
            cs["nostop_n"] = 0
    if len(stops) <= 1:
        return
    keep_id, keep_price = (max if exit_side == "sell" else min)(stops, key=lambda x: x[1])
    for oid, _ in stops:
        if oid != keep_id:
            cancel_safe(oid, symbol)
    with trail_lock:
        cur_st = trail_state.get(symbol)
        if cur_st:
            cur_st["sl_id"] = keep_id
            cur_st["sl_price"] = keep_price
            save_state()


def adopt_position(symbol, pos):
    side = pos.get("side")
    size = float(pos.get("contracts") or 0)
    entry = float(pos.get("entryPrice") or 0)
    if side not in ("long", "short") or size <= 0 or entry <= 0:
        return False
    df = fetch_df_rest(symbol, TIMEFRAME)
    atr = float(df.iloc[-1]["atr"]) if len(df) else 0.0
    if not atr or atr != atr:
        return False
    price = float(ex.fetch_ticker(symbol)["last"])
    exit_side = "sell" if side == "long" else "buy"
    stops, tps, _ = scan_exit_orders(symbol, exit_side)
    sl_id, sl_price = None, None
    if stops:
        sl_id, sl_price = (max if exit_side == "sell" else min)(stops, key=lambda x: x[1])
        for oid, _ in stops:
            if oid != sl_id:
                cancel_safe(oid, symbol)
    if sl_id is None:
        try:
            lev_pos = float(pos.get("leverage") or LEVERAGE)
        except (TypeError, ValueError):
            lev_pos = float(LEVERAGE)
        d = sl_distance(price, atr, lev_pos)
        raw = price - d if side == "long" else price + d
        sl_price = float(ex.price_to_precision(symbol, raw))
        amount = float(ex.amount_to_precision(symbol, size))
        order = ex.create_order(symbol, "STOP_MARKET", exit_side, amount, None,
                                {"stopPrice": sl_price, "reduceOnly": True})
        sl_id = order.get("id")
        log.warning(f"{symbol} stop'suz pozisyon bulundu, SL kondu @ {sl_price}")
    ext = max(entry, price) if side == "long" else min(entry, price)
    opened_at = time.time()
    try:
        ut = (pos.get("info") or {}).get("updateTime")
        if ut:
            opened_at = min(opened_at, float(ut) / 1000.0)
    except (TypeError, ValueError):
        pass
    with trail_lock:
        try:
            lev = float(pos.get("leverage") or LEVERAGE)
        except (TypeError, ValueError):
            lev = float(LEVERAGE)
        size_amt = float(ex.amount_to_precision(symbol, size))
        trail_state[symbol] = {
            "side": side, "atr": atr, "ext": ext, "entry": entry, "sl_price": sl_price,
            "sl_id": sl_id, "amount": size_amt, "lev": lev,
            "orig_amount": size_amt, "tp_state": "pending" if tps else "done",
            "tp_price": tps[-1][1] if tps else None,
            "opened_at": opened_at,
            "r_dist": abs(entry - sl_price) if abs(entry - sl_price) > 0 else sl_distance(entry, atr, lev),
        }
        save_state()
    log.info(f"{symbol} ({side}) pozisyonu sahiplenildi. SL: {sl_price}")
    return True


# ---------------- GECIKMELI GEZEN STOP (TRAILING) ----------------
def trail_multiplier(profit_r):
    for limit, mult in TRAIL_TIERS:
        if profit_r < limit:
            return mult
    return TRAIL_TIGHT_ATR


def update_trailing_stop_logic(symbol, price):
    """
    Gecikmeli trailing stop:
      - Fiyat, ilk stop mesafesi (r_dist = 1R) kadar lehine gitmeden (profit_r < TRAIL_DELAY_R)
        trailing stop devreye girmez; ilk SL borsada sabit durur.
      - profit_r >= TRAIL_DELAY_R oldugunda trailing baslar.
    """
    with trail_lock:
        st = trail_state.get(symbol)
        if not st:
            return

        is_long = st["side"] == "long"
        exit_side = "sell" if is_long else "buy"
        entry = float(st["entry"])
        atr = float(st["atr"])
        lev = float(st.get("lev") or LEVERAGE)
        r_dist = float(st.get("r_dist") or sl_distance(entry, atr, lev))
        if r_dist <= 0 or atr <= 0:
            return

        if is_long:
            st["ext"] = max(st["ext"], price)
            profit_r = (st["ext"] - entry) / r_dist
            if profit_r < TRAIL_DELAY_R:
                return
            mult = trail_multiplier(profit_r)
            dist = max(mult * atr, st["ext"] * TRAIL_MIN_DIST_PCT / 100.0)
            raw_sl = st["ext"] - dist
            if profit_r >= BREAKEVEN_AT_R:
                raw_sl = max(raw_sl, entry * (1 + FEE_BUFFER_PCT / 100.0))
            new_sl = float(ex.price_to_precision(symbol, raw_sl))
            move_ok = new_sl > st["sl_price"] + TRAIL_MIN_STEP_ATR * atr and new_sl < price
        else:
            st["ext"] = min(st["ext"], price)
            profit_r = (entry - st["ext"]) / r_dist
            if profit_r < TRAIL_DELAY_R:
                return
            mult = trail_multiplier(profit_r)
            dist = max(mult * atr, st["ext"] * TRAIL_MIN_DIST_PCT / 100.0)
            raw_sl = st["ext"] + dist
            if profit_r >= BREAKEVEN_AT_R:
                raw_sl = min(raw_sl, entry * (1 - FEE_BUFFER_PCT / 100.0))
            new_sl = float(ex.price_to_precision(symbol, raw_sl))
            move_ok = new_sl < st["sl_price"] - TRAIL_MIN_STEP_ATR * atr and new_sl > price

        if not move_ok or time.time() - st.get("last_move_ts", 0) < TRAIL_MIN_INTERVAL:
            return
        st["last_move_ts"] = time.time()
        old_sl_id = st["sl_id"]
        old_sl_price = st["sl_price"]
        amount_now = st.get("amount")

    wait_if_banned()
    try:
        try:
            amount_now = fetch_position_amount(symbol) or amount_now
        except Exception as e:
            log.warning(f"{symbol} guncel pozisyon miktari okunamadi: {e}")
            note_ban(e)

        new_order = ex.create_order(symbol, "STOP_MARKET", exit_side, amount_now, None,
                                    {"stopPrice": new_sl, "reduceOnly": True})
        cancel_safe(old_sl_id, symbol)
        log.info(f"{symbol} gecikmeli gezen stop: {old_sl_price} -> {new_sl} (kar {profit_r:.2f}R, takip {mult} ATR)")
        with trail_lock:
            cur = trail_state.get(symbol)
            if cur is st:
                cur["sl_id"] = new_order.get("id")
                cur["sl_price"] = new_sl
                cur["amount"] = amount_now
                save_state()
    except Exception as e:
        log.error(f"{symbol} gezen stop guncelleme hatasi: {e}")
        note_ban(e)


def sync_positions(symbols):
    wait_if_banned()
    positions = ex.fetch_positions()
    open_map = {}
    for p in positions:
        c = float(p.get("contracts") or 0)
        if c > 0:
            open_map[p["symbol"]] = c
    for symbol in symbols:
        if symbol in open_map:
            with trail_lock:
                st = trail_state.get(symbol)
                if st:
                    st["amount"] = float(ex.amount_to_precision(symbol, open_map[symbol]))
            try:
                dedupe_stops(symbol)
            except Exception as e:
                log.warning(f"{symbol} fazla emir temizligi hatasi: {e}")
                note_ban(e)
        else:
            cancel_all_safe(symbol)
            with trail_lock:
                closed_st = trail_state.pop(symbol, None)
                cooldown[symbol] = time.time() + COOLDOWN_SECONDS
                save_state()
            log.info(f"{symbol} kapandi, {COOLDOWN_SECONDS // 60} dk bekleme basladi.")
            journal_close(symbol, closed_st, "borsada kapandi (stop / kar-al / gezen stop)")


def close_tracked_position(symbol, neden, journal_reason):
    with trail_lock:
        st0 = trail_state.get(symbol)
        if not st0:
            return False
        side = st0["side"]
    wait_if_banned()
    try:
        amount = fetch_position_amount(symbol) or None
    except Exception as e:
        log.error(f"{symbol} {neden}: pozisyon miktari okunamadi: {e}")
        note_ban(e)
        return False
    if not amount:
        return False
    if not emergency_close(symbol, side, amount, neden=neden):
        return False
    cancel_all_safe(symbol)
    with trail_lock:
        closed_st = trail_state.pop(symbol, None)
        cooldown[symbol] = time.time() + COOLDOWN_SECONDS
        save_state()
    journal_close(symbol, closed_st, journal_reason)
    return True


def backup_stop_check(symbol, price):
    with trail_lock:
        st = trail_state.get(symbol)
        if not st:
            return
        side = st["side"]
        sl = float(st["sl_price"])
        if time.time() - st.get("backup_ts", 0) < 20:
            return
    gap = BACKUP_STOP_GAP_PCT / 100.0
    breach = price <= sl * (1 - gap) if side == "long" else price >= sl * (1 + gap)
    if not breach:
        return
    with trail_lock:
        st["backup_ts"] = time.time()
    log.warning(f"{symbol} fiyat stopu gecti ({price} / SL {sl}), yedek stop kapatiyor.")
    close_tracked_position(symbol, "yedek stop", "yedek stop (borsa stopu calismadi)")


def time_stop_check(symbol, price):
    if not TIME_STOP_ENABLED:
        return
    now = time.time()
    with trail_lock:
        st = trail_state.get(symbol)
        if not st:
            return
        if now - float(st.get("opened_at") or now) < TIME_STOP_MINUTES * 60:
            return
        if now - st.get("time_stop_ts", 0) < 60:
            return
        entry = float(st["entry"])
        r_dist = float(st.get("r_dist") or sl_distance(entry, float(st["atr"]), float(st.get("lev") or LEVERAGE)))
        if r_dist <= 0:
            return
        if st["side"] == "long":
            best = max(float(st["ext"]), price) - entry
        else:
            best = entry - min(float(st["ext"]), price)
        progress_r = best / r_dist
        if progress_r >= TIME_STOP_MIN_R:
            return
        st["time_stop_ts"] = now
    log.warning(f"{symbol} zaman stopu: {TIME_STOP_MINUTES} dk doldu, en iyi kar {progress_r:.2f}R, kapatiliyor.")
    close_tracked_position(symbol, "zaman stopu",
                           f"zaman stopu ({TIME_STOP_MINUTES} dk, en iyi kar {progress_r:.2f}R)")


adopt_needed = threading.Event()
adopt_needed.set()


def adopt_untracked():
    all_ok = True
    for p in ex.fetch_positions():
        if float(p.get("contracts") or 0) <= 0:
            continue
        symbol = p["symbol"]
        with trail_lock:
            known = symbol in trail_state
        if known:
            continue
        with open_lock:
            opening = symbol in opening_symbols
        if opening:
            all_ok = False
            continue
        try:
            if not adopt_position(symbol, p):
                all_ok = False
        except Exception as e:
            log.error(f"{symbol} sahiplenme hatasi: {e}")
            note_ban(e)
            all_ok = False
    return all_ok


def trail_loop():
    log.info("Gecikmeli gezen stop dongusu basladi.")
    last_sync = 0.0
    last_adopt = 0.0
    while True:
        interval = TRAIL_TICK_SECONDS
        try:
            wait_if_banned()
            if adopt_needed.is_set() and time.time() - last_adopt >= POSITION_SYNC_SECONDS:
                last_adopt = time.time()
                adopt_needed.clear()
                try:
                    if not adopt_untracked():
                        adopt_needed.set()
                except Exception:
                    adopt_needed.set()
                    raise
            with trail_lock:
                symbols = list(trail_state.keys())

            if symbols:
                prices = {}
                if ws_healthy():
                    with ws_lock:
                        for s in symbols:
                            t = tickers.get(to_raw(s))
                            if t:
                                prices[s] = t["price"]
                else:
                    interval = TRAIL_CHECK_SECONDS
                    tk = ex.fetch_tickers(symbols)
                    for s in symbols:
                        if s in tk and tk[s].get("last"):
                            prices[s] = float(tk[s]["last"])

                for symbol, price in prices.items():
                    try:
                        backup_stop_check(symbol, price)
                        update_trailing_stop_logic(symbol, price)
                        time_stop_check(symbol, price)
                    except Exception as e:
                        log.error(f"{symbol} gezen stop hatasi: {e}")
                        note_ban(e)

                if time.time() - last_sync >= POSITION_SYNC_SECONDS:
                    last_sync = time.time()
                    sync_positions(symbols)
        except Exception as e:
            log.error(f"Gezen stop dongu hatasi: {e}")
            note_ban(e)
            interval = TRAIL_CHECK_SECONDS

        time.sleep(interval)


# ---------------- KAGIT MODU SAYACI ----------------
paper_lock = threading.Lock()
paper_open_trades = {}
paper_cool = {}
paper_stats = {}
PAPER_TRIGGERS = ("balina",)


def _paper_save():
    try:
        tmp = PAPER_STATE_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"open": paper_open_trades, "cool": paper_cool, "stats": paper_stats}, f)
        os.replace(tmp, PAPER_STATE_FILE)
    except Exception as e:
        log.warning(f"Kagit modu sayaci kaydedilemedi: {e}")


def paper_load():
    try:
        with open(PAPER_STATE_FILE) as f:
            d = json.load(f)
        with paper_lock:
            paper_open_trades.update(d.get("open", {}))
            paper_cool.update(d.get("cool", {}))
            paper_stats.update(d.get("stats", {}))
    except Exception:
        pass


def paper_record(cand):
    symbol, side, trigger = cand["symbol"], cand["side"], cand.get("trigger", "balina")
    key = f"{symbol}|{trigger}"
    now = time.time()
    with ws_lock:
        t = tickers.get(to_raw(symbol))
    price = float(t["price"]) if t else float(cand["price"])
    d = sl_distance(price, cand["atr"], LEVERAGE)
    sgn = 1 if side == "long" else -1
    with paper_lock:
        if key in paper_open_trades or paper_cool.get(key, 0) > now or d <= 0 or price <= 0:
            return False
        tr = {"symbol": symbol, "side": side, "trigger": trigger, "entry": price,
              "sl": price - sgn * d, "tp": price + sgn * d * TP1_RR, "opened": now, "checked": now}
        paper_open_trades[key] = tr
        _paper_save()
    log.info(f"[KAGIT] {side.upper()} {symbol} fiyat={price} SL={tr['sl']:.8g} TP1={tr['tp']:.8g}")
    journal("signal", symbol, side=side, confirm=cand["confirm"], lev=LEVERAGE, entry=price,
            sl=round(tr["sl"], 10), tp=round(tr["tp"], 10), reason=f"kagit modu tetik={trigger}")
    return True


def paper_check(prices, now=None):
    now = time.time() if now is None else now
    done = []
    with paper_lock:
        for key, tr in list(paper_open_trades.items()):
            gap = now - tr["checked"]
            price = prices.get(tr["symbol"])
            if gap > PAPER_MAX_GAP:
                paper_open_trades.pop(key)
                done.append((tr, "veri_boslugu", None, None))
                continue
            if price is None:
                continue
            tr["checked"] = now
            sgn = 1 if tr["side"] == "long" else -1
            if (price - tr["sl"]) * sgn <= 0:
                result, exit_price = "stop", price
            elif (price - tr["tp"]) * sgn >= 0:
                result, exit_price = "kar_al", tr["tp"]
            elif now - tr["opened"] >= PAPER_MAX_HOURS * 3600:
                result, exit_price = "sure_doldu", price
            else:
                continue
            paper_open_trades.pop(key)
            paper_cool[key] = now + COOLDOWN_SECONDS
            move = (exit_price - tr["entry"]) / tr["entry"] * sgn * 100.0
            net = move - PAPER_FEE_PCT
            r = net / (abs(tr["entry"] - tr["sl"]) / tr["entry"] * 100.0)
            st = paper_stats.setdefault(tr["trigger"], {"n": 0, "kar_al": 0, "stop": 0, "sure_doldu": 0,
                                                       "net_pct": 0.0, "net_r": 0.0})
            st["n"] += 1
            st[result] += 1
            st["net_pct"] += net
            st["net_r"] += r
            done.append((tr, result, net, r))
        if done:
            _paper_save()
    for tr, result, net, r in done:
        if net is not None:
            log.info(f"[KAGIT SONUC] {tr['symbol']} {tr['side'].upper()} {result} net=%{net:+.2f} ({r:+.2f}R)")
    return done


def paper_summary():
    out = {}
    with paper_lock:
        for trig in PAPER_TRIGGERS:
            st = paper_stats.get(trig) or {}
            n = st.get("n", 0)
            out[trig] = {
                "kapanan": n,
                "kar_al": st.get("kar_al", 0),
                "stop": st.get("stop", 0),
                "sure_doldu": st.get("sure_doldu", 0),
                "kar_al_orani_yuzde": round(st["kar_al"] / n * 100, 1) if n else None,
                "net_toplam_R": round(st["net_r"], 2) if n else None,
                "islem_basi_R": round(st["net_r"] / n, 3) if n else None,
                "net_toplam_fiyat_yuzde": round(st["net_pct"], 2) if n else None,
                "acik": sum(1 for t in paper_open_trades.values() if t["trigger"] == trig),
                "yeterli_veri": n >= PAPER_MIN_SAMPLE,
            }
    return out


def paper_loop():
    last_report = time.time()
    while True:
        try:
            if ws_healthy():
                with paper_lock:
                    syms = {t["symbol"] for t in paper_open_trades.values()}
                with ws_lock:
                    prices = {s: tickers[to_raw(s)]["price"] for s in syms if to_raw(s) in tickers}
                paper_check(prices)
            if time.time() - last_report >= 3600:
                last_report = time.time()
                for trig, v in paper_summary().items():
                    log.info(f"[KAGIT OZET] {trig}: kapanan={v['kapanan']} kar-al={v['kar_al']} stop={v['stop']} "
                             f"net={v['net_toplam_R']}R acik={v['acik']}")
        except Exception as e:
            log.error(f"Kagit modu sayaci hatasi: {e}")
        time.sleep(2)


# ---------------- ISLEM ACMA ----------------
def get_open_symbols():
    positions = ex.fetch_positions()
    return [p["symbol"] for p in positions if float(p.get("contracts") or 0) > 0]


last_loss_log = 0.0


def daily_loss_hit():
    global last_loss_log
    try:
        total = float(ex.fetch_balance()["USDT"]["total"])
    except Exception as e:
        log.error(f"Bakiye cekilemedi: {e}")
        note_ban(e)
        return False
    today = time.strftime("%Y-%m-%d", time.gmtime())
    with trail_lock:
        if day_state.get("day") != today or not day_state.get("start"):
            day_state["day"] = today
            day_state["start"] = total
            save_state()
        start = float(day_state["start"])
    loss_pct = (start - total) / start * 100 if start > 0 else 0.0
    if loss_pct >= DAILY_LOSS_LIMIT_PCT:
        if time.time() - last_loss_log > LOSS_LOG_EVERY:
            log.warning(f"Gunluk zarar limiti doldu (%{loss_pct:.1f}).")
            last_loss_log = time.time()
        return True
    return False


last_limit_log = 0.0


def trades_today():
    with trail_lock:
        if day_state.get("trade_day") != time.strftime("%Y-%m-%d", time.gmtime()):
            return 0
        return int(day_state.get("trade_count", 0))


def count_trade():
    with trail_lock:
        today = time.strftime("%Y-%m-%d", time.gmtime())
        if day_state.get("trade_day") != today:
            day_state["trade_day"] = today
            day_state["trade_count"] = 0
        day_state["trade_count"] = int(day_state.get("trade_count", 0)) + 1
        save_state()


def daily_trade_limit_hit():
    global last_limit_log
    if MAX_TRADES_PER_DAY <= 0 or trades_today() < MAX_TRADES_PER_DAY:
        return False
    if time.time() - last_limit_log > LOSS_LOG_EVERY:
        log.info(f"Gunluk islem siniri doldu ({MAX_TRADES_PER_DAY}).")
        last_limit_log = time.time()
    return True


def emergency_close(symbol, side, amount, neden="korumasiz pozisyon"):
    close_side = "sell" if side == "long" else "buy"
    for attempt in range(1, 4):
        try:
            wait_if_banned()
            ex.create_order(symbol, "market", close_side, amount, None, {"reduceOnly": True})
            log.warning(f"{symbol} kapatildi ({neden}, deneme {attempt}).")
            return True
        except Exception as e:
            log.error(f"{symbol} kapatma hatasi ({neden}, deneme {attempt}/3): {e}")
            note_ban(e)
            time.sleep(2)
    return False


def min_notional(symbol):
    try:
        m = (ex.markets or {}).get(symbol) or {}
        c = ((m.get("limits") or {}).get("cost") or {}).get("min")
        return float(c) if c else 5.0
    except Exception:
        return 5.0


def open_trade(cand, open_symbols):
    symbol, side, atr = cand["symbol"], cand["side"], cand["atr"]
    lev = LEVERAGE

    if not TRADING_ENABLED:
        paper_record(cand)
        return False

    risk_pct = BALINA_RISK_PCT
    margin_max = MAX_MARGIN_USDT
    risk_limit = BALINA_RISK_PCT

    with open_lock:
        opening_symbols.add(symbol)
    try:
        cancel_all_safe(symbol)
        try:
            ex.set_margin_mode("isolated", symbol)
        except Exception:
            pass

        lev_ok = None
        for try_lev in (lev,) + LEV_FALLBACKS:
            try:
                ex.set_leverage(try_lev, symbol)
                lev_ok = try_lev
                break
            except Exception as e:
                log.warning(f"{symbol} {try_lev}x kaldirac ayarlanamadi: {e}")
                note_ban(e)
        if lev_ok is None:
            log.warning(f"{symbol}: kaldirac ayarlanamadi, islem atlandi.")
            return False
        lev = lev_ok

        bal = ex.fetch_balance()["USDT"]
        usdt_free = float(bal["free"])
        usdt_total = float(bal["total"])
        sl_dist = sl_distance(cand["price"], atr, lev)
        if sl_dist <= 0 or usdt_total <= 0:
            return False
        risk_usdt = usdt_total * risk_pct / 100.0
        amount_risk = risk_usdt / sl_dist
        amount_cap = min(usdt_free * MARGIN_PCT, margin_max) * lev / cand["price"]
        amount = float(ex.amount_to_precision(symbol, min(amount_risk, amount_cap)))
        if amount <= 0:
            return False
        min_cost = min_notional(symbol)
        if amount * cand["price"] < min_cost * 1.02:
            bumped = float(ex.amount_to_precision(symbol, min_cost * 1.05 / cand["price"]))
            if bumped * sl_dist <= usdt_total * risk_limit / 100.0 and bumped <= amount_cap:
                amount = bumped
        if amount * cand["price"] < min_cost * 1.02:
            log.warning(f"{symbol}: hesaplanan pozisyon degeri borsa alt sinirinin altinda ({min_cost:.0f} USDT), atlandi.")
            return False

        real_risk = amount * sl_dist
        log.info(f"{symbol} boyut: risk hedefi {risk_usdt:.2f} USDT, stop mesafesi %{sl_dist / cand['price'] * 100:.2f}, "
                 f"stop olursa ~{real_risk:.2f} USDT kayip, marjin ~{amount * cand['price'] / lev:.2f} USDT")

        if side == "long":
            order = ex.create_market_buy_order(symbol, amount)
        else:
            order = ex.create_market_sell_order(symbol, amount)
        count_trade()
        entry = float(order.get("average") or order.get("price") or cand["price"])
        log.info(f"ISLEM ACILDI ({side.upper()}): {symbol} | Miktar: {amount} | Kaldirac: {lev}x | "
                 f"Giris: {entry} | HizSkor: {cand.get('speed_score', 0):.2f}")
        open_symbols.append(symbol)

        prot = place_protection(symbol, entry, amount, atr, side, lev)
        if prot:
            r_dist = abs(entry - prot["sl_price"])
            if r_dist <= 0:
                r_dist = sl_dist
            with trail_lock:
                trail_state[symbol] = {
                    "side": side, "atr": atr, "ext": entry, "entry": entry,
                    "sl_price": prot["sl_price"], "sl_id": prot["sl_id"], "amount": amount,
                    "lev": lev,
                    "orig_amount": amount,
                    "tp_state": "pending" if prot.get("tp_amount", 0) > 0 else "done",
                    "tp_price": prot["tp_price"],
                    "opened_at": time.time(), "trigger": "balina",
                    "r_dist": r_dist,
                }
                save_state()
            journal("open", symbol, side=side, confirm=cand["confirm"], lev=lev, entry=entry, amount=amount,
                    sl=prot["sl_price"], tp=prot["tp_price"],
                    risk_usdt=round(amount * r_dist, 4),
                    reason=f"balina+hiz (5dk=%{cand.get('move_5m_pct', 0):+.2f}, hacim={cand.get('vol_mult', 0):.1f}x)")
        else:
            log.error(f"{symbol} SL yok, pozisyon kapatiliyor!")
            if emergency_close(symbol, side, amount):
                if symbol in open_symbols:
                    open_symbols.remove(symbol)
            else:
                try:
                    adopt_position(symbol, {"side": side, "contracts": amount, "entryPrice": entry, "leverage": lev})
                except Exception as e:
                    log.critical(f"{symbol} sahiplenme de basarisiz: {e} -> ELLE KAPAT!")
                with trail_lock:
                    if symbol not in trail_state:
                        adopt_needed.set()
        return True
    finally:
        with open_lock:
            opening_symbols.discard(symbol)


# =====================================================================
#     BALINA KATMANI: aggTrade akisi + HIZ SIRALAMASI
# =====================================================================
whale_lock = threading.Lock()
whale = {}
whale_watch = {}
whale_last_refresh = 0.0
whale_last_log = 0.0


def whale_add(raw, price, qty, buyer_is_maker, now=None):
    now = time.time() if now is None else now
    usdt = price * qty
    with whale_lock:
        w = whale.get(raw)
        if w is None:
            w = whale[raw] = {"sec": deque(maxlen=900), "sample": deque(maxlen=2000),
                              "esik": float(BALINA_MIN_USDT), "esik_ts": now, "bas": now}
        w["sample"].append(usdt)
        if now - w["esik_ts"] >= 30 and len(w["sample"]) >= 200:
            big = sorted(w["sample"])
            w["esik"] = max(float(BALINA_MIN_USDT), big[int(len(big) * 0.99)])
            w["esik_ts"] = now
        sec = int(now)
        if not w["sec"] or w["sec"][-1][0] != sec:
            w["sec"].append([sec, 0.0, 0.0, 0.0, 0.0, 0, 0, price])
        b = w["sec"][-1]
        sell = bool(buyer_is_maker)
        b[2 if sell else 1] += usdt
        b[7] = price
        if usdt >= w["esik"]:
            b[4 if sell else 3] += usdt
            b[6 if sell else 5] += 1


def whale_signal(raw, now=None):
    now = time.time() if now is None else now
    with whale_lock:
        w = whale.get(raw)
        if not w or not w["sec"]:
            return None, "veri_yok"
        if now - w["bas"] < BALINA_ISINMA:
            return None, "isinma"
        rows = [r[:] for r in w["sec"] if r[0] >= now - 900]
        bas = w["bas"]
    if not rows or now - rows[-1][0] > 10:
        return None, "veri_bayat"
    cut = now - BALINA_PENCERE
    recent = [r for r in rows if r[0] >= cut]
    if not recent:
        return None, "balina_yok"
    wb, ws_ = sum(r[3] for r in recent), sum(r[4] for r in recent)
    d = 1 if wb >= ws_ else -1
    top, main = wb + ws_, max(wb, ws_)
    adet = sum(r[5 if d == 1 else 6] for r in recent)
    if adet < BALINA_MIN_ADET:
        return None, "balina_yok"
    span = min(now - bas, 900) - BALINA_PENCERE
    base = sum(r[3] + r[4] for r in rows if r[0] < cut) * BALINA_PENCERE / max(span, BALINA_PENCERE)
    if base > 0 and top < BALINA_ARTIS * base:
        return None, "balina_artmadi"
    if main / top < BALINA_ORAN:
        return None, "balina_kararsiz"
    buy, sell = sum(r[1] for r in recent), sum(r[2] for r in recent)
    cvd = (buy - sell) / (buy + sell) * d if buy + sell > 0 else 0.0
    if cvd < BALINA_CVD_MIN:
        return None, "cvd_ters"
    if (recent[-1][7] - recent[0][7]) * d <= 0:
        return None, "fiyat_gitmiyor"
    return {"side": "long" if d == 1 else "short", "adet": adet, "usdt": main, "oran": main / top,
            "kat": min(main / base, 20.0) if base > 0 else 5.0, "cvd": cvd, "price": recent[-1][7]}, "ok"


def whale_thread():
    idx = 0
    while True:
        base = WS_URLS[idx % len(WS_URLS)]
        client, got, active, msg_id = None, False, {"BTCUSDT"}, 0
        try:
            client = MiniWS(f"{base}?streams=btcusdt@aggTrade", proxy_url=PROXY_URL)
            client.connect()
            started = last_rx = last_pong = time.time()
            last_sub = 0.0
            while True:
                text = client.recv()
                now = time.time()
                if text is not None:
                    last_rx = now
                    try:
                        data = json.loads(text).get("data")
                        if data and data.get("e") == "aggTrade":
                            raw = data["s"]
                            if raw in whale_watch:
                                got = True
                                whale_add(raw, float(data["p"]), float(data["q"]), data["m"])
                    except (ValueError, KeyError, TypeError, AttributeError):
                        pass
                elif now - last_rx > WS_IDLE_RECONNECT:
                    raise ConnectionError("balina akisinda veri yok")
                if now - last_sub >= 5:
                    last_sub = now
                    want = set(whale_watch) | {"BTCUSDT"}
                    for method, syms in (("SUBSCRIBE", want - active), ("UNSUBSCRIBE", active - want)):
                        if syms:
                            msg_id += 1
                            client.send_text(json.dumps({"method": method, "id": msg_id,
                                                         "params": [f"{r.lower()}@aggTrade" for r in sorted(syms)]}))
                    active = want
                if now - last_pong > 60:
                    client.send_pong()
                    last_pong = now
                if now - started > 23 * 3600:
                    break
        except Exception as e:
            log.error(f"Balina akisi hatasi: {type(e).__name__}: {e}")
        finally:
            if client is not None:
                client.close()
            with whale_lock:
                whale.clear()
        if not got:
            idx += 1
        time.sleep(3)


def whale_refresh(skip):
    """30 sn'de bir hiz kriterlerini gecen coinleri bulur ve en hizli BALINA_WATCH coini izlemeye alir."""
    global whale_last_refresh
    now = time.time()
    if now - whale_last_refresh < 30:
        return []
    whale_last_refresh = now
    symbols = [s for s in get_dynamic_symbols() if not is_tradfi(s)]
    if not symbols:
        return []

    fast = screen_fast_coins(symbols)
    fast_list = fast if fast is not None else []
    hot = [m["symbol"] for m in fast_list] if fast is not None else symbols

    keep = {r: t for r, t in whale_watch.items() if now - t < 1800 and to_ccxt(r) in symbols}
    for s in hot:
        if len(keep) >= BALINA_WATCH:
            break
        if s not in skip:
            keep.setdefault(to_raw(s), now)
    for r in [r for r in whale_watch if r not in keep]:
        whale_watch.pop(r, None)
        with whale_lock:
            whale.pop(r, None)
    for r, t in keep.items():
        whale_watch.setdefault(r, t)
    watched = [to_ccxt(r) for r in list(whale_watch)]
    mark_hot(watched)
    prepare_data(watched, skip)
    return fast_list


def balina_scan(skip):
    global whale_last_log, last_scan
    if not ws_healthy():
        wait_for_ws()
    fast_list = whale_refresh(skip)
    reasons, out = {}, []

    def no(why):
        reasons[why] = reasons.get(why, 0) + 1

    for raw in list(whale_watch):
        symbol = to_ccxt(raw)
        if symbol in skip:
            continue

        # 1) Hiz siralamasi ve gec kalma filtresi (hem hiz hem balina sart)
        spd = coin_speed_metrics(raw)
        if spd is None:
            no("hiz_isinma")
            continue
        if spd["vol_mult"] < SPEED_VOL_MIN_MULT:
            no("hacim_yavas")
            continue
        if abs(spd["move_5m_pct"]) < SPEED_MIN_MOVE_PCT:
            no("fiyat_yavas")
            continue
        if abs(spd["move_15m_pct"]) > LATE_MAX_MOVE_PCT:
            no("gec_kalmis_15dk")
            continue

        # 2) Balina yuklenmesi kontrolu
        sig, why = whale_signal(raw)
        if sig is None:
            no(why)
            continue

        side, d, price = sig["side"], (1 if sig["side"] == "long" else -1), sig["price"]
        if (side == "long" and not ALLOW_LONG) or (side == "short" and not ALLOW_SHORT):
            continue

        # 5 dk fiyat hareketi balina yonu ile uyumlu olmali
        if spd["move_5m_pct"] * d < SPEED_MIN_MOVE_PCT:
            no("yon_uyumsuz")
            continue

        df = get_df(symbol) if is_fresh(raw) else None
        if df is None or len(df) < 20:
            no("mum_yok")
            continue
        atr = float(df["atr"].iloc[-1])
        if not atr > 0 or atr / price < BALINA_MIN_ATR_PCT:
            no("durgun")
            continue

        stop_pct = sl_distance(price, atr, LEVERAGE) / price * 100.0
        if MIN_STOP_PCT > 0 and stop_pct < MIN_STOP_PCT:
            no("stop_dar")
            continue

        f = funding_rate(raw)
        if f is not None and f * d > FUNDING_MAX:
            no("funding_kalabalik")
            continue
        btc = btc_change_pct()
        if BTC_FILTER_ENABLED and btc is not None and btc * d <= -BTC_BLOCK_PCT:
            no("btc_ters")
            continue
        oi = oi_change_pct(symbol) if OI_ENABLED else None
        if oi is not None and oi <= -OI_DROP_PCT:
            no("oi_dusuyor")
            continue

        cand = {
            "symbol": symbol,
            "side": side,
            "atr": atr,
            "atr_pct": atr / price,
            "price": price,
            "rv": sig["kat"],
            "cvd": sig["cvd"],
            "funding": f,
            "oi": oi,
            "vol_mult": spd["vol_mult"],
            "move_5m_pct": spd["move_5m_pct"],
            "move_15m_pct": spd["move_15m_pct"],
            "speed_score": spd["speed_score"],
            "confirm": 1 + int(oi is not None and oi >= OI_RISE_PCT),
            "trigger": "balina",
        }
        log.info(
            f"BALINA+HIZ {symbol} {side.upper()}: 5dk=%{spd['move_5m_pct']:+.2f} "
            f"15dk=%{spd['move_15m_pct']:+.2f} hacim={spd['vol_mult']:.1f}x | "
            f"{sig['adet']} balina ({sig['usdt']/1000:.0f}K USDT, %{sig['oran']*100:.0f}), cvd={sig['cvd']:+.2f}"
        )
        out.append(cand)

    # En yuksek hiz skoruna gore sirala
    out.sort(key=lambda c: (c["speed_score"], c["confirm"], c["rv"]), reverse=True)

    if time.time() - whale_last_log >= SUMMARY_LOG_SECONDS:
        whale_last_log = time.time()
        log.info(f"Balina+Hiz taramasi: {len(whale_watch)} coin izleniyor | sebepler: {reasons} | aday: {len(out)}")

    movers_view = [
        {
            "coin": m["symbol"],
            "degisim_5dk_yuzde": round(m["move_5m_pct"], 2),
            "degisim_15dk_yuzde": round(m["move_15m_pct"], 2),
            "hacim_5dk_x": round(m["vol_mult"], 1),
            "hiz_skoru": round(m["speed_score"], 2),
        }
        for m in fast_list[:15]
    ]
    last_scan = {
        "time": time.time(),
        "kaynak": "Balina+Hiz",
        "hareketli": movers_view,
        "adaylar": [
            {
                "coin": c["symbol"],
                "yon": c["side"],
                "tetik": "balina",
                "hiz_skoru": round(c["speed_score"], 2),
                "degisim_5dk_yuzde": round(c["move_5m_pct"], 2),
                "hacim_5dk_x": round(c["vol_mult"], 1),
            }
            for c in out
        ],
    }
    return out


def bot_loop():
    log.info("Bot arkaplan dongusu basladi (Balina + Hiz + Gecikmeli Trailing Stop).")
    if not TRADING_ENABLED:
        log.warning("KAGIT MODU: bot yeni emir vermeyecek (/paper).")
    open_symbols = []
    last_account = 0.0
    loss_hit = False
    while True:
        wait_if_banned()
        try:
            account_due = False
            if TRADING_ENABLED:
                account_due = time.time() - last_account >= ACCOUNT_CHECK_SECONDS
                if account_due:
                    try:
                        open_symbols = get_open_symbols()
                    except Exception as e:
                        log.error(f"Pozisyonlar cekilemedi: {e}")
                        note_ban(e)
                        time.sleep(30)
                        continue
                    last_account = time.time()

                if len(open_symbols) >= MAX_OPEN:
                    if account_due:
                        log.info(f"Pozisyon limiti dolu ({len(open_symbols)}/{MAX_OPEN}), yeni tarama yapilmadi.")
                    time.sleep(BALINA_LOOP)
                    continue

                if account_due:
                    loss_hit = daily_loss_hit()
                if loss_hit or daily_trade_limit_hit():
                    time.sleep(BALINA_LOOP)
                    continue
            else:
                open_symbols = []

            now = time.time()
            with trail_lock:
                for s in [s for s, t in cooldown.items() if t <= now]:
                    cooldown.pop(s, None)
                skip = set(open_symbols) | set(cooldown.keys()) if TRADING_ENABLED else set()

            candidates = balina_scan(skip)

            if candidates and TRADING_ENABLED:
                open_symbols = get_open_symbols()
                last_account = time.time()
                if len(open_symbols) >= MAX_OPEN or daily_loss_hit():
                    candidates = []

            for cand in candidates:
                if len(open_symbols) >= MAX_OPEN or (TRADING_ENABLED and daily_trade_limit_hit()):
                    break
                symbol = cand["symbol"]
                with trail_lock:
                    cooling = TRADING_ENABLED and symbol in cooldown
                if symbol in open_symbols or cooling:
                    continue
                try:
                    opened = open_trade(cand, open_symbols)
                    if TRADING_ENABLED:
                        if not opened:
                            with trail_lock:
                                cooldown[symbol] = time.time() + FAILED_OPEN_COOLDOWN
                                save_state()
                        time.sleep(2)
                except Exception as inner_err:
                    log.error(f"{symbol} islem hatasi: {inner_err}")
                    tradfi_err = "-4411" in str(inner_err)
                    with trail_lock:
                        cooldown[symbol] = time.time() + (24 * 3600 if tradfi_err else FAILED_OPEN_COOLDOWN)
                        save_state()
                    if tradfi_err:
                        continue
                    if note_ban(inner_err):
                        break

        except Exception as e:
            log.error(f"Dongu hatasi: {e}")
            note_ban(e)

        time.sleep(BALINA_LOOP)


_started = False
_start_lock = threading.Lock()


def start_bot_once():
    global _started
    with _start_lock:
        if not _started:
            _started = True
            load_state()
            _load_ban()
            paper_load()
            threading.Thread(target=paper_loop, daemon=True).start()
            threading.Thread(target=ws_thread, daemon=True).start()
            threading.Thread(target=whale_thread, daemon=True).start()
            threading.Thread(target=bot_loop, daemon=True).start()
            threading.Thread(target=trail_loop, daemon=True).start()


start_bot_once()


def position_pnl_margin_pct(st, price):
    try:
        entry = float(st.get("entry") or 0)
        if entry <= 0 or price <= 0:
            return None
        lev = float(st.get("lev") or LEVERAGE)
        move = (price - entry) / entry if st["side"] == "long" else (entry - price) / entry
        return move * lev * 100.0
    except (TypeError, ValueError, KeyError):
        return None


@app.route("/")
def index():
    with ws_lock:
        funding_n = len(funding)
    return jsonify({
        "status": "running",
        "emir_veriyor": TRADING_ENABLED,
        "websocket": ws_healthy(),
        "websocket_bagli": ws_connected,
        "fiyat_yasi_sn": round(time.time() - tickers_ts, 1) if tickers_ts else None,
        "funding_yasi_sn": round(time.time() - funding_ts, 1) if funding_ts else None,
        "funding_coin_sayisi": funding_n,
        "izlenen_balina_coin": len(whale_watch),
        "takip_edilen": list(trail_state.keys()),
        "bekleyen_coin": len(cooldown),
    })


@app.route("/scan")
def scan_view():
    now = time.time()
    with trail_lock:
        snap = {s: dict(st) for s, st in trail_state.items()}
    pozisyonlar = []
    for s, st in snap.items():
        with ws_lock:
            t = tickers.get(to_raw(s))
        pnl = position_pnl_margin_pct(st, t["price"]) if t else None
        pozisyonlar.append({
            "coin": s,
            "yon": st.get("side"),
            "kar_marjin_yuzde": round(pnl, 2) if pnl is not None else None,
            "yas_dk": round((now - float(st.get("opened_at") or now)) / 60),
        })
    btc = btc_change_pct()
    return jsonify({
        "son_tarama_sn_once": round(now - last_scan["time"]) if last_scan["time"] else None,
        "tarama_kaynagi": last_scan["kaynak"],
        "btc_son_15dk_yuzde": round(btc, 2) if btc is not None else None,
        "hareketli": last_scan.get("hareketli", []),
        "adaylar": last_scan["adaylar"],
        "pozisyonlar": pozisyonlar,
        "zaman_stopu_acik": TIME_STOP_ENABLED,
    })


@app.route("/paper")
def paper_view():
    return jsonify({"kagit_modu": not TRADING_ENABLED, "en_az_ornek": PAPER_MIN_SAMPLE,
                    "tetikler": paper_summary()})


@app.route("/journal")
def journal_view():
    rows = []
    try:
        with open(JOURNAL_FILE, newline="") as f:
            rows = list(csv.DictReader(f))
    except Exception:
        pass
    nets = []
    for r in rows:
        if r.get("event") == "close" and r.get("net_usdt") not in (None, ""):
            try:
                nets.append(float(r["net_usdt"]))
            except ValueError:
                pass
    wins = [n for n in nets if n > 0]
    losses = [n for n in nets if n <= 0]
    return jsonify({
        "kapanan_islem": len(nets),
        "kazanan": len(wins),
        "kazanma_orani_yuzde": round(len(wins) / len(nets) * 100, 1) if nets else None,
        "net_toplam_usdt": round(sum(nets), 3) if nets else None,
        "islem_basi_net_usdt": round(sum(nets) / len(nets), 4) if nets else None,
        "ort_kazanc_usdt": round(sum(wins) / len(wins), 4) if wins else None,
        "ort_kayip_usdt": round(sum(losses) / len(losses), 4) if losses else None,
        "son_kayitlar": rows[-30:],
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
