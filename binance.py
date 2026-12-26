"""Публичные данные Binance (ключи не нужны)."""
import time, threading
from concurrent.futures import ThreadPoolExecutor
import requests

BASE = "https://data-api.binance.vision"  # работает и с серверов GitHub (США)
TF_MS = {"5m": 300_000, "15m": 900_000, "30m": 1_800_000, "1h": 3_600_000,
         "2h": 7_200_000, "4h": 14_400_000, "1d": 86_400_000}
STABLE = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "EUR", "GBP", "TRY", "BRL", "AEUR",
          "EURI", "USD1", "USDE", "XUSD", "RLUSD", "BFUSD", "PAXG"}
_local = threading.local()
_cache = {}


def get(path, **params):
    if not hasattr(_local, "s"):
        _local.s = requests.Session()
    for attempt in range(6):
        try:
            r = _local.s.get(BASE + path, params=params, timeout=20)
            if r.status_code in (429, 418):
                time.sleep(int(r.headers.get("Retry-After", 30)))
                continue
            r.raise_for_status()
            return r.json()
        except requests.RequestException:
            if attempt == 5:
                raise
            time.sleep(2 ** attempt)
    raise RuntimeError("Binance: лимит запросов, попробуйте позже")


def top_symbols(n):
    rows = []
    for t in get("/api/v3/ticker/24hr"):
        s = t["symbol"]
        if not s.endswith("USDT") or float(t["quoteVolume"]) <= 0 or not t.get("count"):
            continue
        base = s[:-4]
        if base in STABLE:
            continue
        rows.append((float(t["quoteVolume"]), s))
    return [s for _, s in sorted(rows, reverse=True)[:n]]


def _rows(data):
    now = int(time.time() * 1000)
    return [[k[0], float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5])]
            for k in data if k[6] < now]  # только закрытые свечи


def recent(symbol, tf, limit=1000):
    return _rows(get("/api/v3/klines", symbol=symbol, interval=tf, limit=limit))


def history(symbol, tf, start_ms):
    """История с кэшем в памяти (живёт до перезапуска workflow)."""
    key = (symbol, tf)
    cached = _cache.get(key)
    have = cached and cached[0] <= start_ms
    rows = cached[1] if have else []
    cursor = rows[-1][0] + 1 if rows else start_ms
    while True:
        data = get("/api/v3/klines", symbol=symbol, interval=tf, startTime=cursor, limit=1000)
        rows = rows + _rows(data)
        if len(data) < 1000:
            break
        cursor = data[-1][0] + 1
    _cache[key] = (cached[0] if have else start_ms, rows)
    return rows


def parallel(fn, items, workers=8):
    def safe(x):
        try:
            return x, fn(x)
        except Exception as e:  # одна монета не должна ронять всё
            print("skip", x, e)
            return x, None
    with ThreadPoolExecutor(workers) as ex:
        yield from ex.map(safe, items)
