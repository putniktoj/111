#!/usr/bin/env python3
"""
Sweep + RR screener bot (Binance USDT, Telegram, GitHub Actions).

Стратегия:
  Свеча снимает ликвидность (прокол реального уровня: свинг, равные хаи/лои,
  хай/лой вчера и прошлой недели) и закрывается обратно -> вход,
  SL строго за экстремумом свечи sweep, TP по выбранному RR.
  Фильтры качества, тренд старшего ТФ, режимы входа, безубыток, бэктест.
"""
import os, io, json, csv, time, math, subprocess, traceback, threading
from collections import deque
from bisect import bisect_left, bisect_right
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle

TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
ENV_CHAT = os.environ.get("CHAT_ID", "").strip()
TD_KEY = os.environ.get("TWELVEDATA_KEY", "").strip()
RUN_MIN = float(os.environ.get("RUN_MINUTES", "340"))
STATE_FILE = os.environ.get("STATE_FILE", "state.json")
TZ = timezone(timedelta(hours=5))  # Таджикистан

DAY = 86_400_000
TF_MS = {"1m": 60_000, "5m": 300_000, "15m": 900_000, "30m": 1_800_000, "1h": 3_600_000,
         "2h": 7_200_000, "4h": 14_400_000, "1d": 86_400_000}
HTF = {"1m": "15m", "5m": "1h", "15m": "4h", "30m": "4h", "1h": "4h", "2h": "1d", "4h": "1d", "1d": "1w"}
HTF_MS = {"15m": 900_000, "1h": 3_600_000, "4h": 14_400_000, "1d": DAY, "1w": 7 * DAY}
GOLD = "XAUUSD"          # золото как в MetaTrader 5 (данные Twelve Data, XAU/USD)
TD_CAP = 750            # свой потолок запросов в сутки (бесплатный лимит 800)
ALL_MS = {**TF_MS, "1m": 60_000, "1d": DAY, "1w": 7 * DAY}
FRESH_MS = 300_000  # сигнал только если свеча закрылась не позже 5 мин назад

# ----------------------------------------------------------------- настройки
DEFAULTS = {
    "tfs": ["15m"], "dir": "both", "rr": 2.0, "entry": "close", "sl_buf": 0.0,
    "be_at": 0, "min_risk": 0.15, "max_risk": 3.0,
    "levels": ["swing", "equal", "day", "week"], "pivot": 3, "lvl_back": 100,
    "lvl_age": 5, "eq_tol": 0.1, "liq": 20,
    "closeback": True, "min_pierce": 0.05, "wick_min": 0.4, "vol_mult": 1.0,
    "trend": "with*", "trend_ema": 50, "min_room": 1.0,
    "top": 100, "min_vol": 5, "max_open": 15, "expiry": 6,
    "chart": True, "n_close": True, "n_fill": True, "bt_coins": 20,
    "tz": False,  # цель-зона (тумблер в главном меню)
    "gold": False,
}
MULTI = {"tfs", "levels"}
# (key, подпись, варианты, группа)
SPEC = [
    ("tfs", "Таймфреймы", ["5m", "15m", "30m", "1h", "2h", "4h"], "strat"),
    ("dir", "Направление", ["both", "long", "short"], "strat"),
    ("rr", "Тейк (RR)", [1.0, 1.5, 2.0, 3.0, 4.0, 5.0], "strat"),
    ("entry", "Вход", ["close", "mid", "confirm"], "strat"),
    ("sl_buf", "Буфер SL за свечой %", [0.0, 0.02, 0.05, 0.1], "strat"),
    ("be_at", "Безубыток после", [0, 1.0, 1.5], "strat"),
    ("min_risk", "Мин. стоп %", [0.1, 0.15, 0.3, 0.5, 1.0], "strat"),
    ("max_risk", "Макс. стоп %", [1.0, 2.0, 3.0, 5.0, 10.0], "strat"),
    ("levels", "Типы ликвидности", ["swing", "equal", "day", "week", "range"], "lvl"),
    ("pivot", "Сила свинга (свечей)", [2, 3, 4, 5], "lvl"),
    ("lvl_back", "Глубина поиска (свечей)", [50, 100, 150, 200], "lvl"),
    ("lvl_age", "Мин. возраст уровня", [3, 5, 10, 20], "lvl"),
    ("eq_tol", "Допуск равных %", [0.05, 0.1, 0.15, 0.2, 0.3], "lvl"),
    ("liq", "Окно «Диапазон»", [10, 20, 30, 50], "lvl"),
    ("closeback", "Sweep с возвратом", [True, False], "filt"),
    ("min_pierce", "Мин. прокол %", [0, 0.03, 0.05, 0.1, 0.2], "filt"),
    ("wick_min", "Мин. тень свечи", [0, 0.3, 0.4, 0.5, 0.6], "filt"),
    ("vol_mult", "Объём выше среднего", [0, 1.0, 1.5, 2.0], "filt"),
    ("trend", "Фильтр тренда", ["off", "with", "with*"], "filt"),
    ("trend_ema", "EMA тренда", [20, 50, 100], "filt"),
    ("min_room", "Мин. место до уровня", [0, 1.0, 1.5, 2.0], "filt"),
    ("top", "Монет в живом сканере", [30, 50, 100, 150, 200], "bot"),
    ("min_vol", "Мин. объём 24ч $M", [1, 5, 20, 50], "bot"),
    ("max_open", "Макс. активных", [5, 10, 15, 30], "bot"),
    ("expiry", "Жизнь лимитки (свечей)", [3, 6, 12, 24], "bot"),
    ("chart", "График в сигнале", [True, False], "bot"),
    ("n_close", "Увед. о закрытии", [True, False], "bot"),
    ("n_fill", "Увед. об исполнении", [True, False], "bot"),
    ("bt_coins", "Монет в бэктесте", [10, 20, 30, 50, 100], "bot"),
]
SPEC_D = {k: (lbl, opts, grp) for k, lbl, opts, grp in SPEC}
# Золото: отдельная стратегия order flow (absorption / exhaustion) со своими настройками
GOLD_TFS = ["1m", "5m", "15m", "30m", "1h", "2h", "4h", "1d"]
GGROUPS = {"strat": "📐 Основное", "flow": "🌊 Поток", "prof": "📊 Профиль", "filt": "🔎 Свип/CVD", "bot": "🤖 Бот"}
GSPEC = [
    ("tfs", "Таймфреймы", GOLD_TFS, "strat"),
    ("dir", "Направление", ["both", "long", "short"], "strat"),
    ("mode", "Режим сигнала", ["full", "abs", "exh"], "strat"),
    ("entry", "Вход (режимы со свипом)", ["close", "confirm"], "strat"),
    ("tp_mode", "Тейк", ["poc", "rr"], "strat"),
    ("rr", "RR (если тейк по RR)", [1.0, 1.5, 2.0, 3.0, 4.0, 5.0], "strat"),
    ("min_rr", "Мин. RR до POC", [0, 1.0, 1.5, 2.0], "strat"),
    ("sl_buf", "Буфер SL за low %", [0.0, 0.02, 0.05, 0.1], "strat"),
    ("be_at", "Безубыток после", [0, 1.0, 1.5], "strat"),
    ("min_risk", "Мин. стоп %", [0.02, 0.05, 0.1, 0.2], "strat"),
    ("max_risk", "Макс. стоп %", [0.3, 0.5, 1.0, 2.0, 5.0], "strat"),
    ("abs_n", "Свечей в кластере", [2, 3, 4, 5, 6], "flow"),
    ("vol_k", "Объём кластера (×средний)", [1.2, 1.5, 2.0, 2.5, 3.0], "flow"),
    ("flat_atr", "«Нет движения»: диапазон ≤ ×ATR", [0.6, 0.8, 1.0, 1.5], "flow"),
    ("delta_min", "Мин. перекос delta", [0.05, 0.1, 0.15, 0.2, 0.3], "flow"),
    ("exh_k", "Истощение: объём ≤ ×средний", [0.5, 0.6, 0.7, 0.8], "flow"),
    ("exh_fade", "Истощение: delta ≤ доля слива", [0.5, 0.6, 0.7, 0.8], "flow"),
    ("flush_n", "Слив: свечей до кластера", [5, 8, 12, 20], "flow"),
    ("flush_atr", "Слив: мин. ход (×ATR)", [1.0, 1.5, 2.0, 3.0], "flow"),
    ("vp_back", "Профиль: свечей", [50, 100, 200, 300], "prof"),
    ("vp_bins", "Профиль: уровней цены", [24, 36, 48, 72], "prof"),
    ("va_pct", "Value Area %", [60, 70, 80], "prof"),
    ("need_val", "Требовать зону VAL/VAH", [True, False], "prof"),
    ("val_tol", "Допуск до VAL (×ATR)", [0.25, 0.5, 1.0, 1.5], "prof"),
    ("closeback", "Свип с возвратом", [True, False], "filt"),
    ("sweep_vol", "Объём свипа (макс. ×средний)", [0.6, 0.8, 1.0, 1.5], "filt"),
    ("need_cvd", "Требовать CVD higher-low", [True, False], "filt"),
    ("setup_back", "Окно сетапа (свечей)", [6, 10, 15, 20], "filt"),
    ("chart", "График в сигнале", [True, False], "bot"),
    ("n_close", "Увед. о закрытии", [True, False], "bot"),
]
GSPEC_D = {k: (lbl, opts, grp) for k, lbl, opts, grp in GSPEC}


def spec_d(scope):
    return GSPEC_D if scope == "g" else SPEC_D


GOLD_DEFAULTS = {
    "tfs": ["15m", "1h"], "dir": "both", "mode": "full", "entry": "close", "tp_mode": "poc", "rr": 2.0,
    "min_rr": 1.0, "sl_buf": 0.0, "be_at": 0, "min_risk": 0.02, "max_risk": 1.0,
    "abs_n": 3, "vol_k": 1.5, "flat_atr": 1.0, "delta_min": 0.1, "exh_k": 0.7, "exh_fade": 0.7,
    "flush_n": 8, "flush_atr": 1.5, "vp_back": 100, "vp_bins": 48, "va_pct": 70, "need_val": True,
    "val_tol": 0.5, "closeback": True, "sweep_vol": 1.0, "need_cvd": True, "setup_back": 10,
    "chart": True, "n_close": True,
}
GROUPS = {"strat": "📐 Основное", "lvl": "🧱 Уровни", "filt": "🔎 Фильтры", "bot": "🤖 Бот"}
DIR_RU = {"both": "LONG+SHORT", "long": "только LONG", "short": "только SHORT"}
RU = {
    "entry": {"close": "по закрытию", "mid": "50% свечи (лимитка)", "confirm": "после подтверждения"},
    "trend": {"off": "выкл", "with": "по тренду", "with*": "по тренду (D/W искл.)"},
    "mode": {"full": "поглощение+свип+CVD", "abs": "только поглощение", "exh": "истощение+свип+CVD"},
    "tp_mode": {"poc": "POC (Point of Control)", "rr": "по RR"},
    "levels": {"swing": "свинг", "equal": "равные", "day": "вчера D", "week": "неделя W", "range": "диапазон"},
}
LVL_NAME = {  # (для LONG, для SHORT)
    "swing": ("свинг-лой", "свинг-хай"), "equal": ("равные лои", "равные хаи"),
    "day": ("лой вчерашнего дня", "хай вчерашнего дня"),
    "week": ("лой прошлой недели", "хай прошлой недели"),
    "range": ("минимум диапазона", "максимум диапазона"),
}


def fval(k, v):
    if isinstance(v, bool):
        return "✅" if v else "❌"
    if isinstance(v, list):
        return ", ".join(RU.get(k, {}).get(x, str(x)) for x in v)
    if k in RU:
        return RU[k].get(v, str(v))
    if k == "dir":
        return DIR_RU[v]
    if k == "rr":
        return f"1:{v:g}"
    if k in ("be_at", "min_room"):
        return "выкл" if not v else f"{v:g}R"
    if k == "vol_mult":
        return "выкл" if not v else f"×{v:g}"
    if k == "wick_min":
        return "выкл" if not v else f"{int(round(v * 100))}%"
    if k in ("min_pierce", "sl_buf", "min_risk", "max_risk", "eq_tol", "gold_min_risk", "gold_max_risk"):
        return f"{v:g}%"
    if k in ("delta_min", "exh_fade"):
        return f"{int(round(v * 100))}%"
    if k in ("vol_k", "flat_atr", "val_tol", "flush_atr", "sweep_vol", "exh_k"):
        return f"×{v:g}"
    if k == "min_rr":
        return "выкл" if not v else f"1:{v:g}"
    if k == "va_pct":
        return f"{v}%"
    return str(v)


# ----------------------------------------------------------------- состояние
S = {"settings": dict(DEFAULTS), "owner": None, "trades": [], "seen": {},
     "offset": 0, "next_id": 1, "scan_on": True, "last_candle": {}, "stats_from": {},
     "watch": [], "gset": dict(GOLD_DEFAULTS)}
_last_saved = ""
_last_commit = 0.0
_univ = {"t": 0, "key": None, "syms": []}
_bt_running = False
_td_calls = deque()
_td_lock = threading.Lock()
_gold_track_ts = 0.0
_gold_maps = {"t": 0, "m": None}


def load_state():
    global S, _last_saved
    if os.path.exists(STATE_FILE):
        try:
            d = json.load(open(STATE_FILE, encoding="utf-8"))
            S.update(d)
            old = d.get("settings", {})
            S["settings"] = {**DEFAULTS, **old}
            g = dict(GOLD_DEFAULTS)
            if "gset" not in d:  # перенос со старых настроек золота
                for ok_, nk in (("gold_tfs", "tfs"), ("gold_min_risk", "min_risk"), ("gold_max_risk", "max_risk")):
                    if ok_ in old:
                        g[nk] = old[ok_]
            g.update({k: v for k, v in d.get("gset", {}).items() if k in GOLD_DEFAULTS})
            if g.get("entry") not in ("close", "confirm"):
                g["entry"] = "close"
            S["gset"] = g
        except Exception:
            traceback.print_exc()
    _last_saved = json.dumps(S, sort_keys=True)


def save_state():
    global _last_saved
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        f.write(json.dumps(S, sort_keys=True, ensure_ascii=False))
    _last_saved = json.dumps(S, sort_keys=True)


def maybe_commit(force=False):
    """Сохраняет state.json и пушит в репозиторий (раз в 3 мин, если были изменения)."""
    global _last_commit
    dirty = json.dumps(S, sort_keys=True) != _last_saved
    if not dirty and not force:
        return
    if not force and time.time() - _last_commit < 180:
        return
    save_state()
    _last_commit = time.time()
    if not os.environ.get("GITHUB_ACTIONS"):
        return
    try:
        sh = lambda *a: subprocess.run(a, check=False, capture_output=True, timeout=60)
        sh("git", "add", STATE_FILE)
        if subprocess.run(["git", "diff", "--cached", "--quiet"]).returncode != 0:
            sh("git", "commit", "-m", "state update")
            sh("git", "pull", "--rebase", "-q")
            sh("git", "push", "-q")
    except Exception:
        traceback.print_exc()


def request_commit():
    """Следующая итерация цикла сохранит state.json сразу, а не через 3 минуты."""
    global _last_commit
    _last_commit = 0.0


def owner():
    if ENV_CHAT:
        return int(ENV_CHAT)
    return S.get("owner")


# ----------------------------------------------------------------- форматирование
def fp(p):
    if p == 0:
        return "0"
    dec = min(8, max(2, 5 - int(math.floor(math.log10(abs(p))))))
    return f"{p:.{dec}f}"


def fdt(ms):
    return datetime.fromtimestamp(ms / 1000, TZ).strftime("%d.%m %H:%M")


# ----------------------------------------------------------------- Binance
BASES = ["https://data-api.binance.vision", "https://api.binance.com",
         "https://api1.binance.com", "https://api2.binance.com", "https://api3.binance.com"]
_bi = 0


def bget(path, params=None):
    global _bi
    err = None
    for k in range(len(BASES)):
        i = (_bi + k) % len(BASES)
        try:
            r = requests.get(BASES[i] + path, params=params, timeout=15)
            if r.status_code == 200:
                _bi = i
                return r.json()
            if r.status_code in (418, 429):
                time.sleep(2)
            err = r.status_code
        except Exception as e:
            err = e
    raise RuntimeError(f"binance {path}: {err}")


def td_state():
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    td = S.setdefault("td", {})
    if td.get("day") != day:
        td.update(day=day, n=0)
    return td


def td_get(path, params):
    """Запрос к Twelve Data с защитой от лимитов: 8 в минуту и TD_CAP в сутки."""
    if not TD_KEY:
        raise RuntimeError("нет секрета TWELVEDATA_KEY")
    with _td_lock:
        td = td_state()
        if td["n"] >= TD_CAP:
            raise RuntimeError("суточный лимит Twelve Data исчерпан")
        while True:
            now = time.time()
            while _td_calls and now - _td_calls[0] > 60:
                _td_calls.popleft()
            if len(_td_calls) < 7:
                break
            time.sleep(max(0.5, 60 - (now - _td_calls[0]) + 0.5))
        _td_calls.append(time.time())
        td["n"] += 1
    r = requests.get("https://api.twelvedata.com" + path, params={**params, "apikey": TD_KEY}, timeout=20)
    j = r.json()
    if isinstance(j, dict) and j.get("status") == "error":
        raise RuntimeError(f"twelvedata: {j.get('message')}")
    return j


TD_INT = {"1m": "1min", "5m": "5min", "15m": "15min", "30m": "30min", "1h": "1h",
          "2h": "2h", "4h": "4h", "1d": "1day", "1w": "1week"}


def td_klines(tf, limit=300, start=None):
    ms = ALL_MS[tf]
    if start:
        limit = int((time.time() * 1000 - start) / ms) + 3
    j = td_get("/time_series", {"symbol": "XAU/USD", "interval": TD_INT[tf],
                                "outputsize": max(2, min(limit, 5000)), "timezone": "UTC", "order": "ASC"})
    now = time.time() * 1000
    out = {"t": [], "o": [], "h": [], "l": [], "c": [], "v": [], "gold": True}
    for v in j.get("values", []):
        dts = v["datetime"] if len(v["datetime"]) > 10 else v["datetime"] + " 00:00:00"
        ts = int(datetime.strptime(dts[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000)
        if ts + ms > now:
            continue  # свеча ещё формируется
        out["t"].append(ts)
        for k, f in (("o", "open"), ("h", "high"), ("l", "low"), ("c", "close")):
            out[k].append(float(v[f]))
        out["v"].append(float(v.get("volume") or 0))
    return out


def _td_parse(vals, ms):
    now = time.time() * 1000
    out = {"t": [], "o": [], "h": [], "l": [], "c": [], "v": [], "gold": True}
    for v in vals:
        dts = v["datetime"] if len(v["datetime"]) > 10 else v["datetime"] + " 00:00:00"
        ts = int(datetime.strptime(dts[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000)
        if ts + ms > now:
            continue
        out["t"].append(ts)
        for k, f in (("o", "open"), ("h", "high"), ("l", "low"), ("c", "close")):
            out[k].append(float(v[f]))
        out["v"].append(float(v.get("volume") or 0))
    return out


def td_history(tf, max_bars, pause=9.0):
    """История золота постранично (до 5000 свечей за запрос). Пауза держит нас под лимитом 8 запросов/мин."""
    ms = ALL_MS[tf]
    out = {"t": [], "o": [], "h": [], "l": [], "c": [], "v": [], "gold": True}
    end = None
    while len(out["t"]) < max_bars:
        n = min(5000, max_bars - len(out["t"]))
        p = {"symbol": "XAU/USD", "interval": TD_INT[tf], "outputsize": n, "timezone": "UTC", "order": "ASC"}
        if end:
            p["end_date"] = end
        try:
            j = td_get("/time_series", p)
        except RuntimeError:
            if out["t"]:
                break  # данных глубже нет или упёрлись в лимит — берём что есть
            raise
        vals = j.get("values", [])
        page = _td_parse(vals, ms)
        if not page["t"] or (out["t"] and page["t"][-1] >= out["t"][0]):
            break
        for k in ("t", "o", "h", "l", "c", "v"):
            out[k] = page[k] + out[k]
        if len(vals) < n:
            break
        end = datetime.fromtimestamp(page["t"][0] / 1000 - 1, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        time.sleep(pause)
    return out


def td_price():
    return float(td_get("/price", {"symbol": "XAU/USD"})["price"])


def klines(sym, tf, limit=300, start=None):
    if sym == GOLD:
        return td_klines(tf, limit, start)
    p = {"symbol": sym, "interval": tf, "limit": limit}
    if start:
        p["startTime"] = int(start)
    now = time.time() * 1000
    rows = [r for r in bget("/api/v3/klines", p) if r[6] < now]  # только закрытые
    return {"t": [int(r[0]) for r in rows], "o": [float(r[1]) for r in rows],
            "h": [float(r[2]) for r in rows], "l": [float(r[3]) for r in rows],
            "c": [float(r[4]) for r in rows], "v": [float(r[5]) for r in rows],
            "dl": [2 * float(r[9]) - float(r[5]) for r in rows]}  # delta = покупки тейкеров − продажи


STABLE = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "EUR", "AEUR", "USDE", "XUSD", "PYUSD", "USD1", "UST"}


def fetch_universe(min_vol_m):
    """Все USDT-пары с объёмом >= порога ($M за 24ч), по убыванию объёма."""
    out = []
    for x in bget("/api/v3/ticker/24hr"):
        s = x["symbol"]
        if not s.endswith("USDT") or s[:-4] in STABLE:
            continue
        qv = float(x["quoteVolume"])
        if qv >= min_vol_m * 1e6:
            out.append((qv, s))
    out.sort(reverse=True)
    return [s for _, s in out]


def universe_all():
    """Список для живого сканера (с учётом «Мин. объём»), кэш на час."""
    cfg = S["settings"]
    if _univ["key"] == cfg["min_vol"] and time.time() - _univ["t"] < 3600:
        return _univ["syms"]
    syms = fetch_universe(cfg["min_vol"])
    _univ.update(t=time.time(), key=cfg["min_vol"], syms=syms)
    return syms


_bt_univ = {"t": 0, "syms": []}


def bt_universe(n):
    """Монеты для бэктеста: просто топ-N по объёму, без порога «Мин. объём»."""
    if time.time() - _bt_univ["t"] > 3600 or len(_bt_univ["syms"]) < n:
        _bt_univ.update(t=time.time(), syms=fetch_universe(0))
    return _bt_univ["syms"][:n]


def universe():
    """Монеты для живого сканера: топ по объёму, размер задаёт «Монет в сканере»."""
    return universe_all()[:S["settings"]["top"]]


# ----------------------------------------------------------------- дневные/недельные уровни, тренд
_dw = {}
_htf = {}


def get_dw(sym):
    c = _dw.get(sym)
    if c and time.time() - c[0] < 3600:
        return c[1], c[2]
    d = klines(sym, "1d", limit=10)
    w = klines(sym, "1w", limit=6)
    dm = dict(zip(d["t"], zip(d["h"], d["l"])))
    wm = dict(zip(w["t"], zip(w["h"], w["l"])))
    _dw[sym] = (time.time(), dm, wm)
    return dm, wm


def dw_levels(dm, wm, t):
    """Хай/лой предыдущего дня и предыдущей недели (UTC) относительно времени t."""
    ex = {}
    p = dm.get(t // DAY * DAY - DAY)
    if p:
        ex["pdh"], ex["pdl"] = p
    ws = ((t // DAY - 4) // 7 * 7 + 4) * DAY  # понедельник 00:00 UTC
    q = wm.get(ws - 7 * DAY)
    if q:
        ex["pwh"], ex["pwl"] = q
    return ex


NY = ZoneInfo("America/New_York")


def gold_trade_date(t):
    return (datetime.fromtimestamp(t / 1000, NY) + timedelta(hours=7)).date()  # новый «день» в 17:00 NY


def _ny17(d):
    return datetime(d.year, d.month, d.day, 17, 0, tzinfo=NY) - timedelta(days=1)


def gold_day_start(t):
    return int(_ny17(gold_trade_date(t)).timestamp() * 1000)


def gold_week_start(t):
    d0 = gold_trade_date(t)
    return int(_ny17(d0 - timedelta(days=d0.weekday())).timestamp() * 1000)


def dstart(d, t):
    return gold_day_start(t) if d.get("gold") else t // DAY * DAY


def wstart(d, t):
    return gold_week_start(t) if d.get("gold") else ((t // DAY - 4) // 7 * 7 + 4) * DAY


def gold_build_maps(k):
    """Хай/лой торговых дней и недель из часовых свечей золота."""
    dm, wm = {}, {}
    for t, h, l in zip(k["t"], k["h"], k["l"]):
        d0 = gold_trade_date(t)
        for m, key in ((dm, d0), (wm, d0 - timedelta(days=d0.weekday()))):
            if key in m:
                m[key] = (max(m[key][0], h), min(m[key][1], l))
            else:
                m[key] = (h, l)
    return dm, wm


def gold_maps(hours=400):
    c = _gold_maps
    if c["m"] is not None and time.time() - c["t"] < 3600 and c.get("h", 0) >= hours:
        return c["m"]
    m = gold_build_maps(td_klines("1h", limit=hours))
    c.update(t=time.time(), m=m, h=hours)
    return m


def gold_levels(maps, t):
    dm, wm = maps
    d0 = gold_trade_date(t)
    ex = {}
    for k in range(1, 6):  # предыдущий торговый день (пропуская выходные)
        p = dm.get(d0 - timedelta(days=k))
        if p:
            ex["pdh"], ex["pdl"] = p
            break
    q = wm.get(d0 - timedelta(days=d0.weekday() + 7))
    if q:
        ex["pwh"], ex["pwl"] = q
    return ex


def gold_cfg(cfg=None):
    """Полные настройки золота: общие значения + собственный набор золота (приоритет у золота)."""
    c = dict(S["settings"])
    c.update(S["gset"])
    return c


def ema_series(vals, n):
    a = 2 / (n + 1)
    out, e = [], None
    for x in vals:
        e = x if e is None else e + a * (x - e)
        out.append(e)
    return out


def htf_state(sym, h, n):
    key = (sym, h, n)
    c = _htf.get(key)
    if c and time.time() - c[0] < 300:
        return c[1], c[2]
    k = klines(sym, h, limit=min(1000, max(150, n * 3)))
    em = ema_series(k["c"], n)
    _htf[key] = (time.time(), k["c"][-1], em[-1])
    return k["c"][-1], em[-1]


def trend_check(sym, tf, dr, ltype, cfg):
    mode = cfg["trend"]
    if mode == "off":
        return True, "фильтр выключен"
    if mode == "with*" and ltype in ("day", "week"):
        return True, "уровень D/W — без фильтра тренда"
    cl, em = htf_state(sym, HTF[tf], cfg["trend_ema"])
    ok = cl > em if dr == "long" else cl < em
    return ok, f"{HTF[tf]}: цена {'выше' if cl > em else 'ниже'} EMA{cfg['trend_ema']}"


# ----------------------------------------------------------------- стратегия
def to_long(df, dr):
    """SHORT считаем зеркалом LONG (цены с обратным знаком)."""
    if dr == "long":
        return df
    ng = lambda a: [-x for x in a]
    return {"t": df["t"], "o": ng(df["o"]), "h": ng(df["l"]), "l": ng(df["h"]),
            "c": ng(df["c"]), "v": df["v"], "gold": df.get("gold")}


def ex_long(ex, dr):
    if dr == "long":
        return ex
    m = {"pdh": "pdl", "pdl": "pdh", "pwh": "pwl", "pwl": "pwh"}
    return {m[k]: -v for k, v in ex.items()}


def from_long(st, dr):
    if dr == "long":
        return dict(st)
    st = dict(st)
    for k in ("ref", "ext", "sl", "entry", "tp", "c_sw"):
        if k in st:
            st[k] = -st[k]
    if "tz_lo" in st:
        st["tz_lo"], st["tz_hi"] = -st["tz_hi"], -st["tz_lo"]
    for k in ("poc", "cl_hi"):
        if k in st:
            st[k] = -st[k]
    if "val_p" in st:
        st["val_p"], st["vah_p"] = -st["vah_p"], -st["val_p"]
    return st


def pivots(h, l, n):
    ph, pl = [], []
    for i in range(n, len(h) - n):
        if h[i] == max(h[i - n:i + n + 1]) and h[i] > max(h[i - n:i]):
            ph.append(i)
        if l[i] == min(l[i - n:i + n + 1]) and l[i] < min(l[i - n:i]):
            pl.append(i)
    return ph, pl


def next_break(arr, kind):
    """Для каждого i — первый j>i, где low<low[i] (kind='low') или high>high[i] ('high')."""
    n = len(arr)
    res, st = [n] * n, []
    for j in range(n):
        while st and ((arr[j] < arr[st[-1]]) if kind == "low" else (arr[j] > arr[st[-1]])):
            res[st.pop()] = j
        st.append(j)
    return res


def make_pv(d, pn):
    ph, pl = pivots(d["h"], d["l"], pn)
    return ph, pl, next_break(d["l"], "low"), next_break(d["h"], "high")


LRANK = {"week": 4, "day": 3, "equal": 2, "swing": 1, "range": 0}


def sweep_long(d, s, pv, ex, cfg):
    """Sweep ликвидности (лои) свечой s. SL — за её экстремумом."""
    o, h, l, c, v, t = d["o"], d["h"], d["l"], d["c"], d["v"], d["t"]
    _, pl, nxl, _ = pv
    pn, back, kinds = cfg["pivot"], cfg["lvl_back"], set(cfg["levels"])
    tol, cb = cfg["eq_tol"] / 100, cfg["closeback"]
    ls = l[s]
    cand = []
    if kinds & {"swing", "equal"}:
        win = pl[bisect_left(pl, s - back):bisect_right(pl, s - pn)]
        for p in win:
            pr = l[p]
            if pr <= ls or s - p < cfg["lvl_age"] or nxl[p] < s:
                continue  # не проколот / слишком молодой / уже снят раньше
            if cb and not c[s] > pr:
                continue
            touches = sum(1 for q in win if pr <= l[q] <= pr + abs(pr) * tol)
            typ = "equal" if touches >= 2 else "swing"
            if typ in kinds:
                cand.append((pr, typ, touches, p))
    if "day" in kinds and "pdl" in ex:
        pr = ex["pdl"]
        i0 = bisect_left(t, dstart(d, t[s]))
        if ls < pr and (i0 >= s or min(l[i0:s]) >= pr) and (not cb or c[s] > pr):
            cand.append((pr, "day", 1, i0))
    if "week" in kinds and "pwl" in ex:
        pr = ex["pwl"]
        i0 = bisect_left(t, wstart(d, t[s]))
        if ls < pr and (i0 >= s or min(l[i0:s]) >= pr) and (not cb or c[s] > pr):
            cand.append((pr, "week", 1, i0))
    if "range" in kinds and s >= cfg["liq"]:
        pr = min(l[s - cfg["liq"]:s])
        if ls < pr and (not cb or c[s] > pr):
            cand.append((pr, "range", 1, s - cfg["liq"]))
    if not cand:
        return None
    pr, typ, tc, lf = max(cand, key=lambda x: (LRANK[x[1]], x[2]))
    # качество sweep
    rng = h[s] - l[s]
    if rng <= 0:
        return None
    pierce = (pr - ls) / abs(pr) * 100
    if pierce < cfg["min_pierce"]:
        return None
    wick = (min(o[s], c[s]) - ls) / rng
    if wick < cfg["wick_min"]:
        return None
    vx = 0.0
    if s >= 20:
        avg = sum(v[s - 20:s]) / 20
        vx = v[s] / avg if avg > 0 else 0.0
        if avg > 0 and cfg["vol_mult"] and vx < cfg["vol_mult"]:
            return None
    sl = ls - abs(ls) * cfg["sl_buf"] / 100  # строго за свечой sweep
    return dict(s=s, ref=pr, ltype=typ, touches=tc, lvl_t=t[lf], ext=ls, sl=sl,
                c_sw=c[s], pierce=pierce, wick=wick, vx=vx)


def room_r(d, s, pv, ex, entry, risk, cfg):
    """Расстояние (в R) до ближайшей непроколотой ликвидности сверху; None — препятствий нет."""
    h = d["h"]
    ph, _, _, nxh = pv
    pn, back = cfg["pivot"], cfg["lvl_back"]
    best = None
    for p in ph[bisect_left(ph, s - back):bisect_right(ph, s - pn)]:
        pr = h[p]
        if pr > entry and nxh[p] > s:
            best = pr if best is None else min(best, pr)
    for k in ("pdh", "pwh"):
        if ex.get(k) and ex[k] > entry:
            best = ex[k] if best is None else min(best, ex[k])
    return None if best is None else (best - entry) / risk


TZ_LO, TZ_HI = 0.8, 1.5   # «зона тейка»: от 80% до 150% пути entry -> TP
TZ_NAME = {  # (для LONG, для SHORT)
    "eqh": ("равные хаи", "равные лои"), "range": ("максимум диапазона", "минимум диапазона"),
    "pdh": ("хай вчерашнего дня", "лой вчерашнего дня"),
    "pwh": ("хай прошлой недели", "лой прошлой недели"),
    "fvg": ("имбаланс (FVG) выше", "имбаланс (FVG) ниже"),
}


def target_zone(d, s, pv, ex, entry, tp, cfg):
    """Значимая зона, к которой тянется цена, в области тейка (LONG-пространство).
    Это внешняя ликвидность выше (равные хаи, хай дня/недели, максимум диапазона)
    или нечищенный медвежий FVG (цена возвращается закрыть имбаланс). Зона должна быть
    нетронутой: уровень не снят, цена в FVG ещё не заходила."""
    h, l, t = d["h"], d["l"], d["t"]
    ph, _, _, nxh = pv
    pn, back, tol = cfg["pivot"], cfg["lvl_back"], cfg["eq_tol"] / 100
    dist = tp - entry
    lo_a, hi_a = entry + TZ_LO * dist, entry + TZ_HI * dist
    zones = []  # (ранг, тип, низ, верх)
    win = ph[bisect_left(ph, s - back):bisect_right(ph, s - pn)]
    for p in win:
        pr = h[p]
        if nxh[p] <= s:
            continue  # уровень уже снят
        if sum(1 for q in win if pr - abs(pr) * tol <= h[q] <= pr) >= 2:
            zones.append((3, "eqh", pr, pr))
    m = max(range(max(0, s - back), s + 1), key=lambda i: h[i])
    if m in win and nxh[m] > s:
        zones.append((2, "range", h[m], h[m]))
    for key, rank in (("pdh", 4), ("pwh", 5)):
        v = ex.get(key)
        if v:
            start = dstart(d, t[s]) if key == "pdh" else wstart(d, t[s])
            if max(h[bisect_left(t, start):s + 1]) <= v:
                zones.append((rank, key, v, v))
    k0 = max(0, s - 20)
    avg = sum(h[i] - l[i] for i in range(k0, s + 1)) / (s + 1 - k0)
    for k in range(max(2, s - back), s):
        if h[k] < l[k - 2]:  # медвежий FVG: цена ушла вниз, оставив дыру выше
            b, top = h[k], l[k - 2]
            if top - b < 0.5 * avg or max(h[k + 1:s + 1]) >= b:
                continue  # слишком мелкий или цена уже заходила в зону
            zones.append((1, "fvg", b, top))
    cand = [z for z in zones if z[3] >= lo_a and z[2] <= hi_a]
    if not cand:
        return None
    z = max(cand, key=lambda z: (z[0], -abs((z[2] + z[3]) / 2 - tp)))
    return {"tz_kind": z[1], "tz_lo": z[2], "tz_hi": z[3]}


def finish(d, s, st, pv, ex, cfg, entry):
    risk = entry - st["sl"]
    if risk <= 0:
        return None
    rp = risk / abs(entry) * 100
    if rp < cfg["min_risk"] or rp > cfg["max_risk"]:
        return None
    room = room_r(d, s, pv, ex, entry, risk, cfg)
    if cfg["min_room"] and room is not None and room < cfg["min_room"]:
        return None
    out = dict(st)
    out.update(entry=entry, tp=entry + risk * cfg["rr"], risk_pct=rp, room=room, confirm=False)
    if cfg.get("tz"):
        z = target_zone(d, s, pv, ex, entry, out["tp"], cfg)
        if not z:
            return None  # в зоне тейка нет значимой цели — сделку не берём
        out.update(z)
    return out


def analyze(d, s, pv, ex, cfg):
    st = sweep_long(d, s, pv, ex, cfg)
    if not st:
        return None
    if cfg["entry"] == "confirm":
        st["confirm"] = True
        return st
    c, h, l = d["c"], d["h"], d["l"]
    entry = c[s] if cfg["entry"] == "close" else min(c[s], l[s] + 0.5 * (h[s] - l[s]))
    return finish(d, s, st, pv, ex, cfg, entry)


def confirm_long(d, k, w, pv, ex, cfg):
    """Подтверждающая свеча k: бычья, закрытие выше закрытия sweep, экстремум sweep не сломан."""
    if not (d["c"][k] > d["o"][k] and d["c"][k] > w["c_sw"] and d["l"][k] >= w["ext"]):
        return None
    return finish(d, k, w, pv, ex, cfg, d["c"][k])


# ----------------------------------------------------------------- ЗОЛОТО: order flow (absorption / exhaustion)
GOLDX = "PAXGUSDT"   # золото на споте Binance: у XAU/USD объёма нет, а здесь есть реальный объём и delta
GOLD_PRICE_KEYS = ("ref", "ext", "sl", "entry", "tp", "poc", "cl_hi", "val_p", "vah_p")


def atr_at(h, l, c, i, n=14):
    i0 = max(1, i - n + 1)
    return sum(max(h[k] - l[k], abs(h[k] - c[k - 1]), abs(l[k] - c[k - 1])) for k in range(i0, i + 1)) / (i - i0 + 1)


def flow_view(df, dr):
    """LONG-вид данных. Для SHORT зеркалим цену и знак delta/CVD (объём не меняется)."""
    if "cvd" not in df:
        acc, cv = 0.0, []
        for x in df["dl"]:
            acc += x
            cv.append(acc)
        df["cvd"] = cv
    if dr == "long":
        return df
    ng = lambda a: [-x for x in a]
    return {"t": df["t"], "o": ng(df["o"]), "h": ng(df["l"]), "l": ng(df["h"]), "c": ng(df["c"]),
            "v": df["v"], "dl": ng(df["dl"]), "cvd": ng(df["cvd"])}


def vprofile(h, l, v, a, b, bins, va_pct):
    """Профиль объёма по свечам [a, b): объём свечи равномерно распределяется по её диапазону.
    Возвращает (POC, VAL, VAH): POC — уровень с макс. объёмом, VA — зона va_pct% объёма вокруг POC."""
    if b - a < 5:
        return None
    lo, hi = min(l[a:b]), max(h[a:b])
    if hi <= lo:
        return None
    step = (hi - lo) / bins
    vol = [0.0] * bins
    for i in range(a, b):
        if v[i] <= 0:
            continue
        i0 = max(0, min(bins - 1, int((l[i] - lo) / step)))
        i1 = max(0, min(bins - 1, int((h[i] - lo) / step)))
        share = v[i] / (i1 - i0 + 1)
        for k in range(i0, i1 + 1):
            vol[k] += share
    tot = sum(vol)
    if tot <= 0:
        return None
    p = max(range(bins), key=lambda k: vol[k])
    lo_i = hi_i = p
    acc = vol[p]
    while acc < tot * va_pct / 100:
        up = vol[hi_i + 1] if hi_i + 1 < bins else -1.0
        dn = vol[lo_i - 1] if lo_i - 1 >= 0 else -1.0
        if up < 0 and dn < 0:
            break
        if up >= dn:
            hi_i += 1
            acc += up
        else:
            lo_i -= 1
            acc += dn
    return lo + (p + 0.5) * step, lo + lo_i * step, lo + (hi_i + 1) * step


def cluster_ok(d, ca, cb, kind, cfg):
    """Кластер свечей [ca, cb] после слива: цена стоит. abs — объём высокий, delta сильно в минус
    (продавцы бьют по bid, но цена не идёт). exh — объём низкий, delta затухает."""
    h, l, c, v, dl = d["h"], d["l"], d["c"], d["v"], d["dl"]
    fn = cfg["flush_n"]
    if ca < fn + 22:
        return None
    avg = sum(v[ca - 20:ca]) / 20
    atr = atr_at(h, l, c, ca - 1)
    if avg <= 0 or atr <= 0:
        return None
    lo, hi = min(l[ca:cb + 1]), max(h[ca:cb + 1])
    if hi - lo > cfg["flat_atr"] * atr:
        return None                                    # «нет движения»
    f0 = ca - fn
    flush = max(h[f0:ca]) - c[ca - 1]
    if flush < cfg["flush_atr"] * atr or sum(dl[f0:ca]) >= 0:
        return None                                    # до этого был слив на продажах
    n_ = cb - ca + 1
    vs = sum(v[ca:cb + 1])
    vk = vs / n_ / avg
    dr_ = sum(dl[ca:cb + 1]) / vs if vs > 0 else 0.0
    if kind == "abs":
        if vk < cfg["vol_k"] or dr_ > -cfg["delta_min"]:
            return None
    else:
        fa = sum(abs(x) for x in dl[f0:ca]) / fn
        if vk > cfg["exh_k"] or fa <= 0 or sum(abs(x) for x in dl[ca:cb + 1]) / n_ > cfg["exh_fade"] * fa:
            return None
    return {"ca": ca, "cb": cb, "lo": lo, "hi": hi, "vk": vk, "dr": dr_, "atr": atr,
            "rng": (hi - lo) / atr, "flush": flush / atr}


def flow_detect(d, s, cfg):
    """Сетап LONG по последней закрытой свече s (SHORT — через зеркальный вид).
    full: слив в VAL -> поглощение -> свип лоя на малых принтах -> CVD higher-low -> вход; SL под low, TP в POC.
    exh : то же, но вместо поглощения — истощение (низкий объём, delta затухает).
    abs : поглощение у VAL + подтверждающая бычья свеча."""
    o, h, l, c, v, t, cvd = d["o"], d["h"], d["l"], d["c"], d["v"], d["t"], d["cvd"]
    mode = cfg["mode"]
    kind = "exh" if mode == "exh" else "abs"
    gap, an = cfg["setup_back"], cfg["abs_n"]
    if s < cfg["vp_back"] + gap + an + cfg["flush_n"] + 25:
        return None
    sv = None
    if mode == "abs":
        if not c[s] > o[s]:
            return None
        cb = s - 1
        cl = cluster_ok(d, cb - an + 1, cb, "abs", cfg)
        if not cl or c[s] <= (cl["lo"] + cl["hi"]) / 2:
            return None
        j, ext, entry, cvd_ok = s, min(cl["lo"], l[s]), c[s], None
    else:
        j = s if cfg["entry"] == "close" else s - 1
        if cfg["entry"] == "confirm" and not (c[s] > o[s] and c[s] > c[j]):
            return None
        if not l[j] < min(l[j - gap - an:j]):
            return None                                # быстрый отсев: нет прокола локальных минимумов
        cl = None
        for cb in range(j - 1, j - gap - 1, -1):
            x = cluster_ok(d, cb - an + 1, cb, kind, cfg)
            if x and l[j] < x["lo"] and (not cfg["closeback"] or c[j] > x["lo"]):
                cl = x
                break
        if not cl:
            return None
        avg = sum(v[j - 20:j]) / 20
        if avg <= 0 or v[j] > cfg["sweep_vol"] * avg:
            return None                                # свип должен идти на «мелких принтах»
        sv = v[j] / avg
        cvd_ok = cvd[j] > min(cvd[cl["ca"]:cl["cb"] + 1])   # CVD higher low при lower low цены
        if cfg["need_cvd"] and not cvd_ok:
            return None
        ext, entry = l[j], c[s]
    a0 = max(0, cl["ca"] - cfg["vp_back"])
    prof = vprofile(h, l, v, a0, cl["ca"], cfg["vp_bins"], cfg["va_pct"])
    if not prof:
        return None
    poc, val, vah = prof
    if cfg["need_val"] and cl["lo"] > val + cfg["val_tol"] * cl["atr"]:
        return None                                    # кластер должен быть у нижней границы зоны стоимости
    sl = ext - abs(ext) * cfg["sl_buf"] / 100
    risk = entry - sl
    if risk <= 0:
        return None
    rp = risk / abs(entry) * 100
    if rp < cfg["min_risk"] or rp > cfg["max_risk"]:
        return None
    if cfg["tp_mode"] == "poc":
        if poc <= entry:
            return None
        tp = poc
    else:
        tp = entry + risk * cfg["rr"]
    rr_eff = (tp - entry) / risk
    if cfg["tp_mode"] == "poc" and rr_eff < cfg["min_rr"]:
        return None
    return dict(s=s, j=j, ca=cl["ca"], cb=cl["cb"], ref=cl["lo"], cl_hi=cl["hi"], ext=ext, sl=sl,
                entry=entry, tp=tp, poc=poc, val_p=val, vah_p=vah, risk_pct=rp, rr_eff=rr_eff,
                kind=kind, mode=mode, vk=cl["vk"], dr=cl["dr"], rng=cl["rng"], flush=cl["flush"],
                sv=sv, cvd_ok=cvd_ok, t_sweep=t[j])


def shift_df(df, sh):
    out = dict(df)
    for k in ("o", "h", "l", "c"):
        out[k] = [x + sh for x in df[k]]
    return out


def xau_shift():
    """Разница цены XAUUSD (Twelve Data, как в MT5) и PAXG (Binance) в моменте: переводим уровни на XAUUSD."""
    xau = td_price()
    pax = float(bget("/api/v3/ticker/price", {"symbol": GOLDX})["price"])
    return xau - pax


def gold_signal_text(t):
    long = t["dir"] == "long"
    ic = "🟢" if long else "🔴"
    pc = lambda x: f"{(x / t['entry'] - 1) * 100:+.2f}%"
    side = "VAL (нижняя граница зоны стоимости)" if long else "VAH (верхняя граница зоны стоимости)"
    pressure = ("продавцы бьют по bid, но цена не падает" if long
                else "покупатели бьют по ask, но цена не растёт")
    sweep_w = "лоя" if long else "хая"
    cvd_w = "higher low (более высокий минимум)" if long else "lower high (более низкий максимум)"
    kind = t["kind"]
    txt = (f"{ic} <b>{'LONG' if long else 'SHORT'}</b> #{t['id']} · <b>{t['sym']}</b> · {t['tf']} · 🌊 order flow\n"
           f"📍 Вход: <code>{fp(t['entry'])}</code>\n"
           f"🛑 SL: <code>{fp(t['sl'])}</code> ({pc(t['sl'])}) — за {'low' if long else 'high'} свипа\n"
           f"🎯 TP: <code>{fp(t['tp'])}</code> ({pc(t['tp'])}) · RR 1:{t['rr']:.2f}"
           f"{' — Point of Control' if t['tp_mode'] == 'poc' else ''}\n\n<b>Почему вход:</b>\n")
    txt += (f"1️⃣ Слив в {side}: <code>{fp(t['val_p'] if long else t['vah_p'])}</code>, "
            f"POC (цель) <code>{fp(t['poc'])}</code>\n")
    if kind == "abs":
        txt += (f"2️⃣ Поглощение (absorption): {t['abs_n']} св., объём ×{t['vk']:.1f} от среднего при почти нулевом "
                f"движении (диапазон {t['rng']:.1f}×ATR), delta {t['dr'] * 100:+.0f}% — {pressure}\n")
    else:
        txt += (f"2️⃣ Истощение (exhaustion): объём всего ×{t['vk']:.1f} от среднего, цена стоит "
                f"({t['rng']:.1f}×ATR), delta затухает — давить на цену некому\n")
    if t["mode"] == "abs":
        txt += "3️⃣ Подтверждение: бычья свеча закрылась выше середины кластера\n" if long else \
               "3️⃣ Подтверждение: медвежья свеча закрылась ниже середины кластера\n"
    else:
        txt += (f"3️⃣ Свип {sweep_w} {fdt(t['t_sweep'])}: объём ×{t['sv']:.1f} (мелкие принты), "
                f"закрытие {'выше' if long else 'ниже'} уровня кластера <code>{fp(t['ref'])}</code>\n")
        if t.get("cvd_ok"):
            txt += f"4️⃣ CVD: {cvd_w} при обновлении экстремума цены — дивергенция\n"
    txt += (f"ℹ️ Поток (объём/delta/CVD) — по PAXG (Binance), цены пересчитаны на XAUUSD "
            f"(поправка {t['shift']:+.2f}$)")
    return txt


def make_gold_chart(dfs, flow, so, tf):
    """Свечи XAUUSD + Value Area/POC + кластер + свип + зоны сделки; снизу volume/delta и CVD."""
    n = len(dfs["c"])
    long = so["dir"] == "long"
    a = max(0, min(so["ca"], so["j"]) - 30)
    a = max(0, min(a, n - 45))
    fig = plt.figure(figsize=(9, 7.2), dpi=110)
    gs = fig.add_gridspec(3, 1, height_ratios=[5, 1.2, 1.8], hspace=0.07)
    ax = fig.add_subplot(gs[0])
    axv = fig.add_subplot(gs[1], sharex=ax)
    axc = fig.add_subplot(gs[2], sharex=ax)
    bg = "#0f1419"
    fig.patch.set_facecolor(bg)
    for x in (ax, axv, axc):
        x.set_facecolor(bg)
        x.grid(color="#1c2530", lw=0.5)
        for sp in x.spines.values():
            sp.set_color("#2a3441")
        x.tick_params(colors="#8a96a3", labelsize=7)
    x0, x1 = n - 1, n + 8
    for i in range(a, n):
        o, h, l, c = dfs["o"][i], dfs["h"][i], dfs["l"][i], dfs["c"][i]
        col = "#26a69a" if c >= o else "#ef5350"
        ax.vlines(i, l, h, color=col, lw=1)
        ax.add_patch(Rectangle((i - 0.35, min(o, c)), 0.7, max(abs(c - o), 1e-9), color=col))
        dcol = "#26a69a" if flow["dl"][i] >= 0 else "#ef5350"
        axv.bar(i, flow["v"][i], color=dcol, width=0.7)
    ax.add_patch(Rectangle((a, so["val_p"]), x1 - a, so["vah_p"] - so["val_p"], color="#5c6bc0", alpha=0.10))
    edge = so["val_p"] if long else so["vah_p"]
    ax.hlines(edge, a, x1, colors="#7986cb", lw=1.1)
    ax.text(a, edge, " VAL" if long else " VAH", color="#9fa8da", fontsize=8, va="top" if long else "bottom")
    ax.hlines(so["poc"], a, x1, colors="#ffd54f", ls="--", lw=1.2)
    ax.text(a, so["poc"], " POC", color="#ffd54f", fontsize=8, va="bottom")
    ca, cb, j = so["ca"], so["cb"], so["j"]
    clo, chi = min(dfs["l"][ca:cb + 1]), max(dfs["h"][ca:cb + 1])
    ax.add_patch(Rectangle((ca - 0.5, clo), cb - ca + 1, chi - clo, fill=False, ec="#ff7043", lw=1.6))
    ax.text(ca - 0.5, chi if long else clo, " ABSORPTION" if so["kind"] == "abs" else " EXHAUSTION",
            color="#ff8a65", fontsize=8, va="bottom" if long else "top")
    if so["mode"] != "abs":
        ax.annotate("SWEEP", (j, dfs["l"][j] if long else dfs["h"][j]), xytext=(0, -22 if long else 22),
                    textcoords="offset points", color="#ffb74d", fontsize=8, ha="center",
                    arrowprops=dict(arrowstyle="->", color="#ffb74d"))
    ax.add_patch(Rectangle((x0, min(so["entry"], so["sl"])), x1 - x0, abs(so["entry"] - so["sl"]),
                           color="#ef5350", alpha=0.14))
    ax.add_patch(Rectangle((x0, min(so["entry"], so["tp"])), x1 - x0, abs(so["entry"] - so["tp"]),
                           color="#66bb6a", alpha=0.14))
    for name, y, col in (("ВХОД", so["entry"], "#42a5f5"), ("SL", so["sl"], "#ef5350"),
                         ("TP (POC)" if so.get("tp_mode") == "poc" else "TP", so["tp"], "#66bb6a")):
        ax.hlines(y, x0, x1, colors=col, lw=1.3)
        ax.text(x1 + 0.3, y, f"{name}  {fp(y)}", color=col, fontsize=8, va="center")
    ys = [so["sl"], so["tp"], so["poc"], so["val_p"], so["vah_p"]] + dfs["l"][a:] + dfs["h"][a:]
    pad = (max(ys) - min(ys)) * 0.05
    ax.set_ylim(min(ys) - pad, max(ys) + pad)
    ax.set_xlim(a - 1, x1 + 14)
    cv = flow["cvd"]
    axc.plot(range(a, n), cv[a:n], color="#e0e0e0", lw=1.3)
    axc.text(a, max(cv[a:n]), " CVD", color="#bdbdbd", fontsize=8, va="top")
    if so["mode"] != "abs":
        seg = cv[ca:cb + 1]
        k = ca + (seg.index(min(seg)) if long else seg.index(max(seg)))
        axc.plot([k, j], [cv[k], cv[j]], color="#ff7043", lw=1.4, marker="o", ms=4)
        axc.text(j, cv[j], "  higher low" if long else "  lower high", color="#ff8a65", fontsize=8,
                 va="top" if long else "bottom")
    ticks = [i for i in range(a, n) if (i - a) % 8 == 0]
    axc.set_xticks(ticks)
    axc.set_xticklabels([fdt(dfs["t"][i])[6:] for i in ticks], color="#8a96a3", fontsize=7)
    plt.setp(ax.get_xticklabels(), visible=False)
    plt.setp(axv.get_xticklabels(), visible=False)
    axv.set_yticks([])
    ax.set_title(f"{GOLD} · {tf} · {'LONG' if long else 'SHORT'} · order flow", color="white", fontsize=11)
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight", facecolor=bg)
    plt.close(fig)
    buf.seek(0)
    return buf


def open_gold_signal(tf, df, dr, st, cfg, sh):
    so = from_long(st, dr)
    so["dir"] = dr
    so["tp_mode"] = cfg["tp_mode"]
    for k in GOLD_PRICE_KEYS:
        so[k] += sh
    dfs = shift_df(df, sh)
    now = int(time.time() * 1000)
    t = {"id": S["next_id"], "sym": GOLD, "tf": tf, "dir": dr, "status": "open",
         "entry": so["entry"], "sl": so["sl"], "sl0": so["sl"], "tp": so["tp"], "rr": round(so["rr_eff"], 2),
         "created": now, "filled": now, "chk": df["t"][-1] + TF_MS[tf], "r": None, "pnl": None,
         "expiry": 0, "be_at": cfg["be_at"], "kind": so["kind"], "mode": so["mode"], "tp_mode": cfg["tp_mode"],
         "abs_n": cfg["abs_n"], "vk": so["vk"], "dr": so["dr"], "rng": so["rng"], "sv": so["sv"],
         "cvd_ok": so["cvd_ok"], "t_sweep": so["t_sweep"], "poc": so["poc"], "val_p": so["val_p"],
         "vah_p": so["vah_p"], "ref": so["ref"], "ext": so["ext"], "risk_pct": so["risk_pct"],
         "shift": sh, "ltype": "flow"}
    S["next_id"] += 1
    S["trades"].append(t)
    try:
        if cfg["chart"]:
            send_photo(owner(), make_gold_chart(dfs, df, so, tf), gold_signal_text(t))
        else:
            send(owner(), gold_signal_text(t))
    except Exception:
        traceback.print_exc()
    return t


def scan_gold(tfs):
    """Живой скан золота: поток по PAXG (Binance), уровни переводятся на XAUUSD (Twelve Data)."""
    if not gold_on():
        return 0
    cfg = gold_cfg()
    dirs = ["long", "short"] if cfg["dir"] == "both" else [cfg["dir"]]
    need = min(1000, cfg["vp_back"] + cfg["setup_back"] + cfg["abs_n"] + cfg["flush_n"] + 80)
    busy = {(t["sym"], t["tf"]) for t in active()}
    new = 0
    for tf in tfs:
        if tf not in S["gset"]["tfs"] or (GOLD, tf) in busy:
            continue
        if len(active()) >= S["settings"]["max_open"]:
            break
        try:
            df = klines(GOLDX, tf, limit=need)
            if not fresh(df, tf):
                continue
            res = []
            for dr in dirs:
                dd = flow_view(df, dr)
                st = flow_detect(dd, len(dd["c"]) - 1, cfg)
                if st:
                    res.append((dr, st))
            if len(res) != 1:
                continue
            dr, st = res[0]
            key = f"G|{tf}|{dr}|{st['t_sweep']}"
            if key in S["seen"]:
                continue
            sh = xau_shift()
            S["seen"][key] = int(time.time())
            open_gold_signal(tf, df, dr, st, cfg, sh)
            new += 1
        except Exception:
            traceback.print_exc()
    return new


# ----------------------------------------------------------------- график
def make_chart(df, st, sym, tf, cfg, pending=False):
    n = len(df["c"])
    s0 = st["s"]
    long = st["dir"] == "long"
    lf = bisect_left(df["t"], st.get("lvl_t", df["t"][s0]))
    a = max(0, n - 111, min(lf, s0) - 4)
    a = max(0, min(a, n - 31))
    fig, ax = plt.subplots(figsize=(9, 5.6), dpi=110)
    bg = "#0f1419"
    fig.patch.set_facecolor(bg)
    ax.set_facecolor(bg)
    for i in range(a, n):
        o, h, l, c = df["o"][i], df["h"][i], df["l"][i], df["c"][i]
        col = "#26a69a" if c >= o else "#ef5350"
        ax.vlines(i, l, h, color=col, lw=1)
        ax.add_patch(Rectangle((i - 0.35, min(o, c)), 0.7, max(abs(c - o), 1e-12), color=col))
    x0, x1 = n - 1, n + 8
    lvl_x = max(a, lf)
    ax.hlines(st["ref"], lvl_x, s0, colors="#b0bec5", ls=":", lw=1.3)
    nm = LVL_NAME[st["ltype"]][0 if long else 1]
    tc = f" ×{st['touches']}" if st["ltype"] == "equal" else ""
    ax.text(lvl_x, st["ref"], f" {nm}{tc}  {fp(st['ref'])}", color="#b0bec5", fontsize=8,
            va="top" if long else "bottom")
    ax.annotate("SWEEP", (s0, st["ext"]), xytext=(0, -22 if long else 22), textcoords="offset points",
                color="#ffb74d", fontsize=8, ha="center",
                arrowprops=dict(arrowstyle="->", color="#ffb74d"))
    if n - 1 > s0:
        ax.annotate("ПОДТВ.", (n - 1, df["h"][n - 1] if long else df["l"][n - 1]),
                    xytext=(0, 16 if long else -16), textcoords="offset points",
                    color="#80cbc4", fontsize=8, ha="center",
                    arrowprops=dict(arrowstyle="->", color="#80cbc4"))
    ax.add_patch(Rectangle((x0, min(st["entry"], st["sl"])), x1 - x0, abs(st["entry"] - st["sl"]),
                           color="#ef5350", alpha=0.13))
    ax.add_patch(Rectangle((x0, min(st["entry"], st["tp"])), x1 - x0, abs(st["entry"] - st["tp"]),
                           color="#66bb6a", alpha=0.13))
    if st.get("tz_kind"):
        zl, zh = st["tz_lo"], st["tz_hi"]
        zn = TZ_NAME[st["tz_kind"]][0 if long else 1]
        if zl == zh:
            ax.hlines(zl, x0, x1, colors="#ab47bc", ls="--", lw=1.4)
        else:
            ax.add_patch(Rectangle((x0, zl), x1 - x0, zh - zl, color="#ab47bc", alpha=0.28))
        ax.text(x0 + 0.3, zh if zl == zh else (zh if long else zl), f" 🧲 {zn}".replace("🧲", "▲" if long else "▼"),
                color="#ce93d8", fontsize=8, va="bottom" if long else "top")
    for name, y, col in (("ЛИМИТКА" if pending else "ВХОД", st["entry"], "#42a5f5"),
                         ("SL", st["sl"], "#ef5350"), (f"TP 1:{cfg['rr']:g}", st["tp"], "#66bb6a")):
        ax.hlines(y, x0, x1, colors=col, lw=1.3)
        ax.text(x1 + 0.3, y, f"{name}  {fp(y)}", color=col, fontsize=8, va="center")
    ax.set_xlim(a - 1, x1 + 14)
    ys = [st["sl"], st["tp"]] + df["l"][a:] + df["h"][a:]
    if st.get("tz_kind"):
        ys += [st["tz_lo"], st["tz_hi"]]
    pad = (max(ys) - min(ys)) * 0.06
    ax.set_ylim(min(ys) - pad, max(ys) + pad)
    ticks = [i for i in range(a, n) if (i - a) % 8 == 0]
    ax.set_xticks(ticks)
    ax.set_xticklabels([fdt(df["t"][i])[6:] for i in ticks], color="#8a96a3", fontsize=7)
    ax.tick_params(axis="y", colors="#8a96a3", labelsize=7)
    for sp in ax.spines.values():
        sp.set_color("#2a3441")
    ax.grid(color="#1c2530", lw=0.5)
    ax.set_title(f"{sym} · {tf} · {'LONG' if long else 'SHORT'}", color="white", fontsize=11)
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight", facecolor=bg)
    plt.close(fig)
    buf.seek(0)
    return buf


# ----------------------------------------------------------------- Telegram
_sess = requests.Session()
_sess.mount("https://", HTTPAdapter(max_retries=Retry(
    total=3, connect=3, read=2, backoff_factor=1, allowed_methods=None,
    status_forcelist=(500, 502, 503, 504))))


def tg(method, data=None, files=None, timeout=30):
    last = None
    for attempt in range(4):
        try:
            for f in (files or {}).values():          # перемотать буфер перед повтором
                if hasattr(f[1], "seek"):
                    f[1].seek(0)
            r = _sess.post(f"https://api.telegram.org/bot{TOKEN}/{method}",
                           data=data, files=files, timeout=timeout)
            j = r.json()
            break
        except (requests.ConnectionError, requests.Timeout, ValueError) as e:
            last = e
            print(f"[tg] {method}: попытка {attempt + 1} не удалась: {e}", flush=True)
            time.sleep(1 + attempt * 2)
    else:
        raise last
    if not j.get("ok"):
        raise RuntimeError(f"tg {method}: {j.get('description')}")
    return j["result"]


def kbd(rows):
    return json.dumps({"inline_keyboard": rows})


def send(chat, text, rows=None):
    d = {"chat_id": chat, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    if rows:
        d["reply_markup"] = kbd(rows)
    return tg("sendMessage", d)


def show(chat, mid, text, rows):
    try:
        tg("editMessageText", {"chat_id": chat, "message_id": mid, "text": text,
                               "parse_mode": "HTML", "reply_markup": kbd(rows)})
    except Exception as e:
        if "not modified" not in str(e):
            send(chat, text, rows)


def send_photo(chat, buf, caption):
    cap = caption if len(caption) <= 1000 else None
    tg("sendPhoto", {"chat_id": chat, "caption": cap or "", "parse_mode": "HTML"},
       files={"photo": ("chart.png", buf, "image/png")}, timeout=60)
    if cap is None:
        send(chat, caption)


def notify(text):
    if owner():
        try:
            send(owner(), text)
        except Exception:
            traceback.print_exc()


# ----------------------------------------------------------------- сделки
def active():
    return [t for t in S["trades"] if t["status"] in ("pending", "open")]


def closed():
    return [t for t in S["trades"] if t["status"] in ("tp", "sl", "be", "manual")]


def signal_text(t):
    long = t["dir"] == "long"
    ic = "🟢" if long else "🔴"
    pc = lambda x: f"{(x / t['entry'] - 1) * 100:+.2f}%"
    pend = t["status"] == "pending"
    mode = {"close": "по закрытию свечи", "mid": "50% свечи sweep", "confirm": "после подтверждающей свечи"}
    head = f"📌 Лимитка ({mode['mid']}): " if pend else f"📍 Вход ({mode.get(t['entry_mode'], '')}): "
    nm = LVL_NAME[t["ltype"]][0 if long else 1]
    tc = f" ×{t['touches']}" if t["ltype"] == "equal" else ""
    side = "ниже" if long else "выше"
    back = "выше" if long else "ниже"
    txt = (
        f"{ic} <b>{'LONG' if long else 'SHORT'}</b> #{t['id']} · <b>{t['sym']}</b> · {t['tf']}\n"
        f"{head}<code>{fp(t['entry'])}</code>\n"
        f"🛑 SL: <code>{fp(t['sl'])}</code> ({pc(t['sl'])}) — за свечой sweep\n"
        f"🎯 TP: <code>{fp(t['tp'])}</code> ({pc(t['tp'])}) · RR 1:{t['rr']:g}\n\n"
        f"<b>Почему вход:</b>\n"
        f"1️⃣ Ликвидность: {nm}{tc} <code>{fp(t['ref'])}</code>\n"
        f"2️⃣ Sweep {fdt(t['t_sweep'])}: прокол {t['pierce']:.2f}% ({side} уровня), "
        f"тень {t['wick'] * 100:.0f}% свечи"
        f"{', объём ×' + format(t['vx'], '.1f') if t.get('vx') else ''}"
        f"{', закрытие ' + back + ' уровня' if t['closeback'] else ''}\n"
        f"3️⃣ Стоп за экстремумом свечи sweep <code>{fp(t['ext'])}</code>\n"
        f"4️⃣ Тренд: {t.get('trend', '-')}")
    if t.get("room") is not None:
        txt += f"\n5️⃣ До ближайшей ликвидности ≈ {t['room']:.1f}R"
    if t.get("tz_kind"):
        zn = TZ_NAME[t["tz_kind"]][0 if long else 1]
        rng = fp(t["tz_lo"]) if t["tz_lo"] == t["tz_hi"] else f"{fp(t['tz_lo'])} – {fp(t['tz_hi'])}"
        txt += f"\n🧲 Цель-зона: {zn} <code>{rng}</code> — цена тянется сюда"
    if pend:
        txt += f"\n⏳ Лимитка живёт {t['expiry']} свечей ({t['tf']})"
    if t.get("be_at"):
        txt += f"\n🔒 SL в безубыток после +{t['be_at']:g}R"
    return txt


def make_trade(sym, tf, df, so, cfg, pending, trend_txt):
    now = int(time.time() * 1000)
    t = {"id": S["next_id"], "sym": sym, "tf": tf, "dir": so["dir"],
         "status": "pending" if pending else "open",
         "entry": so["entry"], "sl": so["sl"], "sl0": so["sl"], "tp": so["tp"],
         "ref": so["ref"], "ltype": so["ltype"], "touches": so["touches"], "ext": so["ext"],
         "rr": cfg["rr"], "closeback": cfg["closeback"], "t_sweep": df["t"][so["s"]],
         "pierce": so["pierce"], "wick": so["wick"], "vx": so["vx"], "room": so.get("room"),
         "risk_pct": so["risk_pct"], "trend": trend_txt, "entry_mode": cfg["entry"],
         "expiry": cfg["expiry"], "be_at": cfg["be_at"],
         "created": now, "chk": df["t"][-1] + TF_MS[tf], "r": None, "pnl": None}
    if so.get("tz_kind"):
        t.update(tz_kind=so["tz_kind"], tz_lo=so["tz_lo"], tz_hi=so["tz_hi"])
    if not pending:
        t["filled"] = now
    S["next_id"] += 1
    S["trades"].append(t)
    return t


def open_signal(sym, tf, df, dr, st, cfg, trend_txt):
    so = from_long(st, dr)
    so["dir"] = dr
    last = df["c"][-1]
    pend = cfg["entry"] == "mid" and ((so["entry"] < last - 1e-12) if dr == "long"
                                      else (so["entry"] > last + 1e-12))
    t = make_trade(sym, tf, df, so, cfg, pend, trend_txt)
    try:
        if cfg["chart"]:
            send_photo(owner(), make_chart(df, {**so, "dir": dr}, sym, tf, cfg, pend), signal_text(t))
        else:
            send(owner(), signal_text(t))
    except Exception:
        traceback.print_exc()
    return t


def close_trade(t, px, status, ts):
    sign = 1 if t["dir"] == "long" else -1
    risk = abs(t["entry"] - t.get("sl0", t["sl"])) or 1e-12
    t.update(status=status, exit=px, closed=ts,
             r=round(sign * (px - t["entry"]) / risk, 3),
             pnl=round(sign * (px / t["entry"] - 1) * 100, 3))


def advance(t, ot, hh, ll, out, step=60000):
    long = t["dir"] == "long"
    if t["status"] == "pending":
        filled = ll <= t["entry"] if long else hh >= t["entry"]
        if filled:
            t["status"], t["filled"] = "open", ot
            if S["settings"].get("n_fill", True):
                out.append(f"✅ #{t['id']} <b>{t['sym']}</b> {t['dir'].upper()} — лимитка исполнена "
                           f"по <code>{fp(t['entry'])}</code> ({fdt(ot)})")
        else:
            missed = hh >= t["tp"] if long else ll <= t["tp"]
            if missed:
                t["status"], t["closed"], t["note"] = "cancelled", ot, "цель без входа"
                out.append(f"⚪ #{t['id']} {t['sym']} — отмена: цена ушла к TP без входа")
                return
    if t["status"] == "open":
        hit_sl = ll <= t["sl"] if long else hh >= t["sl"]
        hit_tp = hh >= t["tp"] if long else ll <= t["tp"]
        if hit_sl:  # консервативно: при обоих касаниях в одной минуте — стоп
            close_trade(t, t["sl"], "be" if t.get("be") else "sl", ot + step)
        elif hit_tp:
            close_trade(t, t["tp"], "tp", ot + step)
        else:
            if t.get("be_at") and not t.get("be"):
                risk = abs(t["entry"] - t["sl0"])
                trig = t["entry"] + risk * t["be_at"] if long else t["entry"] - risk * t["be_at"]
                if (hh >= trig) if long else (ll <= trig):
                    t["be"], t["sl"] = True, t["entry"]
                    out.append(f"🔒 #{t['id']} {t['sym']} — +{t['be_at']:g}R, SL перенесён в безубыток")
            return
        if S["settings"]["n_close"]:
            res = {"tp": ("🏆", "TAKE PROFIT"), "sl": ("❌", "STOP LOSS"), "be": ("➖", "БЕЗУБЫТОК")}[t["status"]]
            out.append(f"{res[0]} #{t['id']} <b>{t['sym']}</b> {t['dir'].upper()} — {res[1]}\n"
                       f"{t['r']:+.2f}R · {t['pnl']:+.2f}% · вход {fp(t['entry'])} → {fp(t['exit'])}")


def track():
    act = active()
    if not act:
        return
    by = {}
    for t in act:
        by.setdefault(t["sym"], []).append(t)
    out = []
    now = time.time() * 1000
    global _gold_track_ts
    for sym, ts in by.items():
        gold = sym == GOLD
        # золото ведём по 5-минуткам (экономим лимит Twelve Data), а если есть сделка на 1m — по минуткам
        step = (60_000 if any(t["tf"] == "1m" for t in ts) else 300_000) if gold else 60_000
        try:
            if gold:
                if time.time() - _gold_track_ts < step / 1000 - 1:
                    continue
                _gold_track_ts = time.time()
            df = klines(sym, ("1m" if step == 60_000 else "5m") if gold else "1m", limit=1000,
                        start=min(t["chk"] for t in ts))
        except Exception:
            continue
        for t in ts:
            for i, ot in enumerate(df["t"]):
                if ot < t["chk"]:
                    continue
                advance(t, ot, df["h"][i], df["l"][i], out, step)
                t["chk"] = ot + step
                if t["status"] not in ("pending", "open"):
                    break
            if t["status"] == "pending" and now - t["created"] > t["expiry"] * TF_MS[t["tf"]]:
                t["status"], t["closed"], t["note"] = "expired", int(now), "время вышло"
                out.append(f"⌛ #{t['id']} {t['sym']} — лимитка не исполнилась за {t['expiry']} свечей, снята")
    for m in out:
        notify(m)


# ----------------------------------------------------------------- скан
def fresh(df, tf):
    tol = max(FRESH_MS, min(TF_MS[tf] // 4, 3 * 3_600_000)) if df.get("gold") else FRESH_MS
    return bool(df["t"]) and time.time() * 1000 - (df["t"][-1] + TF_MS[tf]) <= tol


def gold_on():
    return bool(S["settings"].get("gold")) and bool(TD_KEY)


def get_ex(sym, df, cfg):
    if {"day", "week"} & set(cfg["levels"]) or cfg.get("tz"):
        if sym == GOLD:
            return gold_levels(gold_maps(), df["t"][-1])
        dm, wm = get_dw(sym)
        return dw_levels(dm, wm, df["t"][-1])
    return {}


def process_watch(tfs):
    """Режим «после подтверждения»: проверяем свечу, следующую за sweep."""
    cfg = S["settings"]
    keep, made = [], 0
    for w in S["watch"]:
        if w["tf"] not in tfs:
            keep.append(w)
            continue
        tf, sym, dr = w["tf"], w["sym"], w["dir"]
        k_time = w["t_sweep"] + TF_MS[tf]
        try:
            df = klines(sym, tf, limit=cfg["lvl_back"] + 60)
        except Exception:
            keep.append(w)
            continue
        if not df["t"] or df["t"][-1] < k_time:
            if time.time() * 1000 - k_time < 3 * TF_MS[tf]:
                keep.append(w)
            continue
        if df["t"][-1] != k_time or not fresh(df, tf):
            continue  # подтверждающая свеча уже не последняя — устарело
        dd = to_long(df, dr)
        k = len(dd["c"]) - 1
        s_idx = bisect_left(dd["t"], w["t_sweep"])
        if s_idx >= k or dd["t"][s_idx] != w["t_sweep"]:
            continue
        wl = {kk: vv for kk, vv in w.items() if kk not in ("sym", "tf", "dir", "t_sweep")}
        wl["s"] = s_idx
        pv = make_pv(dd, cfg["pivot"])
        ccfg = gold_cfg(cfg) if sym == GOLD else cfg
        st = confirm_long(dd, k, wl, pv, ex_long(get_ex(sym, df, ccfg), dr), ccfg)
        if st and len(active()) < cfg["max_open"]:
            open_signal(sym, tf, df, dr, st, ccfg, w.get("trend", "-"))
            made += 1
    S["watch"] = keep
    return made


_scan_lock = threading.Lock()


def scan_job(tfs):
    """Скан в фоновом потоке. Если предыдущий ещё идёт, этот ждёт до 50 с, иначе пропускается."""
    if not _scan_lock.acquire(timeout=50):
        print(f"[scan] {tfs}: пропуск, предыдущий скан ещё идёт", flush=True)
        return
    try:
        n = scan(tfs=tfs)
        print(f"[scan] {tfs}: новых сигналов {n}", flush=True)
    except Exception:
        print(f"[scan] ошибка {tfs}", flush=True)
        traceback.print_exc()
    finally:
        _scan_lock.release()


def scan(tfs=None, manual=False):
    cfg = S["settings"]
    tfs = tfs or cfg["tfs"]
    dirs = ["long", "short"] if cfg["dir"] == "both" else [cfg["dir"]]
    new = process_watch(tfs)
    syms = universe()
    busy = {(t["sym"], t["tf"]) for t in active()}
    jobs = [(sym, tf) for tf in tfs if tf in cfg["tfs"] for sym in syms if (sym, tf) not in busy]
    limit = min(1000, cfg["lvl_back"] + 60)

    def work(job):
        sym, tf = job
        try:
            c = gold_cfg(cfg) if sym == GOLD else cfg
            df = klines(sym, tf, limit=limit)
            if not fresh(df, tf):
                return None
            ex = get_ex(sym, df, c)
            res = []
            for dr in (["long", "short"] if c["dir"] == "both" else [c["dir"]]):
                dd = to_long(df, dr)
                st = analyze(dd, len(dd["c"]) - 1, make_pv(dd, c["pivot"]), ex_long(ex, dr), c)
                if st:
                    res.append((dr, st))
            if len(res) != 1:
                return None  # нет сигнала (или внешняя свеча сняла обе стороны)
            dr, st = res[0]
            ok, ttxt = trend_check(sym, tf, dr, st["ltype"], c)
            return (sym, tf, df, dr, st, ttxt) if ok else None
        except Exception:
            return None

    with ThreadPoolExecutor(8) as ex_pool:
        found = [x for x in ex_pool.map(work, jobs) if x]
    for sym, tf, df, dr, st, ttxt in found:
        key = f"{sym}|{tf}|{dr}|{df['t'][st['s']]}"
        if key in S["seen"]:
            continue
        if len(active()) >= cfg["max_open"]:
            break
        S["seen"][key] = int(time.time())
        if st.get("confirm"):
            w = {k: v for k, v in st.items() if k not in ("s", "confirm")}
            w.update(sym=sym, tf=tf, dir=dr, t_sweep=df["t"][st["s"]], trend=ttxt)
            S["watch"].append(w)
            continue
        open_signal(sym, tf, df, dr, st, gold_cfg(cfg) if sym == GOLD else cfg, ttxt)
        new += 1
    new += scan_gold(tfs)
    cut = time.time() - 3 * 86400
    S["seen"] = {k: v for k, v in S["seen"].items() if v > cut}
    if manual and owner():
        send(owner(), f"🔍 Проверено: {len(syms)} монет{' + золото' if gold_on() else ''} × {', '.join(tfs)} · "
                      f"новых сигналов: {new}\n"
                      f"(бот берёт sweep только на свече, закрывшейся за последние 5 минут)")
    return new


# ----------------------------------------------------------------- бэктест
def sim_long(d, i0, st, cfg, pending):
    """Прогон сделки (в LONG-пространстве) по свечам ТФ. SL при совпадении с TP — приоритетнее."""
    h, l, n = d["h"], d["l"], len(d["h"])
    entry, sl, tp = st["entry"], st["sl"], st["tp"]
    risk = entry - sl
    i, be = i0, False
    if pending:
        end = min(n, i0 + cfg["expiry"])
        fill = None
        for j in range(i0, end):
            if l[j] <= entry:
                fill = j
                break
            if h[j] >= tp:
                return "cancel", 0.0, j
        if fill is None:
            return "cancel", 0.0, max(i0, end - 1)
        if l[fill] <= sl:
            return "sl", -1.0, fill
        i = fill + 1
    for j in range(i, n):
        if l[j] <= sl:
            return ("be", 0.0, j) if be else ("sl", -1.0, j)
        if h[j] >= tp:
            return "tp", (tp - entry) / risk, j
        if cfg["be_at"] and not be and h[j] >= entry + cfg["be_at"] * risk:
            be, sl = True, entry
    return "open", 0.0, n - 1


def bt_trend_ok(htf, hms, t_close, dr, ltype, cfg):
    mode = cfg["trend"]
    if mode == "off" or htf is None:
        return True
    if mode == "with*" and ltype in ("day", "week"):
        return True
    ts, cs, em = htf
    i = bisect_right(ts, t_close - hms) - 1
    if i < 0:
        return True
    return cs[i] > em[i] if dr == "long" else cs[i] < em[i]


def bt_tf(df, tf, cfg, dirs, htf, lev, gold):
    """Бэктест одного актива на одном таймфрейме. Возвращает список сделок."""
    rows = []
    n = len(df["t"])
    for dr in dirs:
        dd = to_long(df, dr)
        pv = make_pv(dd, cfg["pivot"])
        busy = -1
        for s in range(max(cfg["lvl_back"], 60), n - 1):
            if s <= busy:
                continue
            ex = ex_long(lev(df["t"][s]), dr) if lev else {}
            st = analyze(dd, s, pv, ex, cfg)
            if not st or not bt_trend_ok(htf, HTF_MS[HTF[tf]], df["t"][s] + TF_MS[tf],
                                         dr, st["ltype"], cfg):
                continue
            if st.get("confirm"):
                k = s + 1
                if k >= n - 1:
                    continue
                ex2 = ex_long(lev(df["t"][k]), dr) if lev else {}
                st2 = confirm_long(dd, k, {**st, "s": s}, pv, ex2, cfg)
                busy = k
                if not st2:
                    continue
                status, r, end = sim_long(dd, k + 1, st2, cfg, False)
            else:
                st2 = st
                pend = cfg["entry"] == "mid" and st2["entry"] < dd["c"][s] - 1e-12
                status, r, end = sim_long(dd, s + 1, st2, cfg, pend)
            busy = end
            if status in ("cancel", "open"):
                continue
            rows.append({"tf": tf, "dir": dr, "ltype": st["ltype"], "status": status,
                         "asset": "🥇 золото" if gold else "🪙 крипта",
                         "r": r, "pnl": r * st2["risk_pct"]})
    return rows


def bt_one(sym, cfg, dirs, need_dw):
    """Бэктест одной монеты. Возвращает (сделки, были_ли_данные)."""
    rows, ok = [], False
    gold = sym == GOLD
    if gold:
        cfg = gold_cfg(cfg)
    tfs = cfg["tfs"]
    try:
        lev = None
        if need_dw:
            span = max(1000 * ALL_MS[tf] for tf in tfs) // DAY
            if gold:
                gm = gold_build_maps(td_klines("1h", limit=min(5000, span * 24 + 200)))
                lev = lambda t: gold_levels(gm, t)
            else:
                d1 = klines(sym, "1d", limit=min(500, span + 10))
                w1 = klines(sym, "1w", limit=min(100, span // 7 + 4))
                dm = dict(zip(d1["t"], zip(d1["h"], d1["l"])))
                wm = dict(zip(w1["t"], zip(w1["h"], w1["l"])))
                lev = lambda t: dw_levels(dm, wm, t)
        for tf in tfs:
            df = klines(sym, tf, limit=1000)
            n = len(df["t"])
            if n < cfg["lvl_back"] + 80:
                continue
            ok = True
            htf = None
            if cfg["trend"] != "off":
                hl = min(1000, int(1000 * TF_MS[tf] / HTF_MS[HTF[tf]]) + cfg["trend_ema"] * 2 + 20)
                hk = klines(sym, HTF[tf], limit=hl)
                htf = (hk["t"], hk["c"], ema_series(hk["c"], cfg["trend_ema"]))
            rows += bt_tf(df, tf, cfg, dirs, htf, lev, gold)
    except Exception:
        traceback.print_exc()
    return rows, ok


def backtest_rows(cfg, syms):
    """Монеты грузятся параллельно (4 потока): вся задержка — в сетевых запросах."""
    dirs = ["long", "short"] if cfg["dir"] == "both" else [cfg["dir"]]
    need_dw = bool({"day", "week"} & set(cfg["levels"])) or bool(cfg.get("tz"))
    with ThreadPoolExecutor(4) as pool:
        res = list(pool.map(lambda sy: bt_one(sy, cfg, dirs, need_dw), syms))
    rows = [r for rs, _ in res for r in rs]
    return rows, sum(1 for _, ok in res if ok)


def bt_line(c):
    pf = "∞" if c["pf"] == float("inf") else f"{c['pf']:.2f}"
    return (f"{c['n']} сд · WR {c['wr']:.0f}% · {c['R']:+.1f}R ({c['pnl']:+.1f}%) · PF {pf}")


def bt_text(rows, head, cfg):
    c = calc(rows)
    if not c:
        return None
    txt = head + f"\n<b>Итого:</b> {bt_line(c)}\n(✅ {c['w']} / ❌ {c['l']} / ➖ {c['be']})\n"
    for key, title in (("tf", "⏱ ТФ"), ("dir", "↕️ Сторона"), ("ltype", "🧱 Уровень")):
        vals = sorted({r[key] for r in rows})
        if len(vals) > 1 or key == "ltype":
            txt += f"\n{title}:\n"
            for v in vals:
                cc = calc([r for r in rows if r[key] == v])
                txt += f"• {RU['levels'].get(v, v) if key == 'ltype' else v}: {bt_line(cc)}\n"
    be_wr = 100 / (1 + cfg["rr"])
    return txt + (f"\nБезубыточный winrate при RR 1:{cfg['rr']:g} ≈ {be_wr:.0f}%. "
                  f"Свеча с касанием и SL, и TP считается стопом, комиссии не учтены.")


def backtest_run(chat):
    global _bt_running
    try:
        cfg = dict(S["settings"])
        syms = bt_universe(cfg["bt_coins"])
        rows, tested = backtest_rows(cfg, syms)
        days = ", ".join(f"{tf}≈{1000 * TF_MS[tf] / DAY:.0f}д" for tf in cfg["tfs"])
        head = (f"🧪 <b>Бэктест крипты</b> · монет: {tested} из {len(syms)} (запрошено: {cfg['bt_coins']}) · "
                f"история: {days}\n"
                f"RR 1:{cfg['rr']:g} · вход: {fval('entry', cfg['entry'])} · "
                f"уровни: {fval('levels', cfg['levels'])} · тренд: {fval('trend', cfg['trend'])}"
                f"{' · цель-зона: вкл' if cfg.get('tz') else ''}\n")
        txt = bt_text(rows, head, cfg)
        if not txt:
            send(chat, head + "\nСигналов на истории не найдено — ослабь фильтры.")
            return
        send(chat, txt, [[{"text": "🏠 Меню", "callback_data": "m"}]])
    except Exception as e:
        traceback.print_exc()
        try:
            send(chat, f"Бэктест упал: {e}")
        except Exception:
            pass
    finally:
        _bt_running = False


BT_MAX = {"1m": 20000, "5m": 40000, "15m": 40000, "30m": 40000, "1h": 40000, "2h": 30000, "4h": 20000, "1d": 3000}


def bn_history(sym, tf, max_bars):
    """История Binance постранично назад (по 1000 свечей): объём и delta включены."""
    out = {k: [] for k in ("t", "o", "h", "l", "c", "v", "dl")}
    end = None
    while len(out["t"]) < max_bars:
        p = {"symbol": sym, "interval": tf, "limit": 1000}
        if end:
            p["endTime"] = end
        raw = bget("/api/v3/klines", p)
        if not raw:
            break
        now = time.time() * 1000
        rows = [r for r in raw if r[6] < now]
        if not rows or (out["t"] and int(rows[-1][0]) >= out["t"][0]):
            break
        page = {"t": [int(r[0]) for r in rows], "o": [float(r[1]) for r in rows],
                "h": [float(r[2]) for r in rows], "l": [float(r[3]) for r in rows],
                "c": [float(r[4]) for r in rows], "v": [float(r[5]) for r in rows],
                "dl": [2 * float(r[9]) - float(r[5]) for r in rows]}
        for k in out:
            out[k] = page[k] + out[k]
        if len(raw) < 1000:
            break
        end = int(raw[0][0]) - 1
        time.sleep(0.15)
    return out


def bt_gold_tf(df, tf, cfg, dirs):
    """Бэктест стратегии золота на одном таймфрейме (данные PAXG, цены без пересчёта)."""
    rows = []
    n = len(df["t"])
    start = cfg["vp_back"] + cfg["setup_back"] + cfg["abs_n"] + cfg["flush_n"] + 25
    for dr in dirs:
        dd = flow_view(df, dr)
        busy = -1
        for s in range(start, n - 1):
            if s <= busy:
                continue
            st = flow_detect(dd, s, cfg)
            if not st:
                continue
            status, r, end = sim_long(dd, s + 1, st, cfg, False)
            busy = end
            if status in ("cancel", "open"):
                continue
            rows.append({"tf": tf, "dir": dr, "ltype": "поглощение" if st["kind"] == "abs" else "истощение",
                         "status": status, "r": r, "pnl": r * st["risk_pct"]})
    return rows


def gold_backtest_run(chat):
    """Бэктест только золота на максимуме истории PAXGUSDT (Binance): с реальным объёмом и delta."""
    global _bt_running
    try:
        cfg = gold_cfg()
        dirs = ["long", "short"] if cfg["dir"] == "both" else [cfg["dir"]]
        rows, info = [], []
        for tf in cfg["tfs"]:
            df = bn_history(GOLDX, tf, BT_MAX[tf])
            n = len(df["t"])
            if n < cfg["vp_back"] + 120:
                info.append(f"• {tf}: данных мало ({n} свечей)")
                continue
            span = df["t"][-1] - df["t"][0]
            tr = bt_gold_tf(df, tf, cfg, dirs)
            rows += tr
            info.append(f"• {tf}: {n} св. ≈ {span / DAY:.0f} дн. (с {datetime.fromtimestamp(df['t'][0] / 1000, TZ).strftime('%d.%m.%Y')})"
                        f" → сделок {len(tr)}")
        tp = "POC" if cfg["tp_mode"] == "poc" else f"1:{cfg['rr']:g}"
        head = (f"🥇 <b>Бэктест золота</b> · максимум истории PAXG (Binance)\n" + "\n".join(info) + "\n"
                f"Режим: {fval('mode', cfg['mode'])} · TP: {tp} · стоп {cfg['min_risk']:g}–{cfg['max_risk']:g}%\n")
        cfg_t = dict(cfg)
        cfg_t["rr"] = 2.0 if cfg["tp_mode"] == "poc" else cfg["rr"]
        txt = bt_text(rows, head, cfg_t)
        if txt and cfg["tp_mode"] == "poc":
            txt = txt.replace("Безубыточный winrate при RR 1:2 ≈ 33%.", "Тейк в POC, RR у каждой сделки свой.")
        send(chat, txt or head + "\nСигналов на истории не найдено: ослабь пороги поглощения или профиля.",
             [[{"text": "🥇 Золото", "callback_data": "gm"}]])
    except Exception as e:
        traceback.print_exc()
        try:
            send(chat, f"Бэктест золота упал: {e}")
        except Exception:
            pass
    finally:
        _bt_running = False


def start_gold_backtest(chat):
    global _bt_running
    if _bt_running:
        send(chat, "🧪 Какой-то бэктест уже идёт, подожди результат.")
        return
    _bt_running = True
    send(chat, "🥇 Бэктест золота запущен: качаю максимум истории PAXG с Binance по каждому таймфрейму. "
               "Обычно 2–5 минут. Бот при этом работает как обычно.")
    threading.Thread(target=gold_backtest_run, args=(chat,), daemon=True).start()


def start_backtest(chat):
    global _bt_running
    if _bt_running:
        send(chat, "🧪 Бэктест уже идёт, подожди результат.")
        return
    _bt_running = True
    send(chat, "🧪 Бэктест запущен с текущими настройками. Обычно 1–2 минуты, бот при этом работает как обычно.")
    threading.Thread(target=backtest_run, args=(chat,), daemon=True).start()


# ----------------------------------------------------------------- статистика
def calc(trs):
    if not trs:
        return None
    w = [t for t in trs if t["r"] > 0]
    lo = [t for t in trs if t["r"] < 0]
    gw, gl = sum(t["r"] for t in w), -sum(t["r"] for t in lo)
    pf = (gw / gl) if gl else (float("inf") if gw > 0 else 0.0)
    return {"n": len(trs), "w": len(w), "l": len(lo), "be": len(trs) - len(w) - len(lo),
            "wr": len(w) / len(trs) * 100, "R": sum(t["r"] for t in trs),
            "avg": sum(t["r"] for t in trs) / len(trs), "pf": pf, "pnl": sum(t["pnl"] for t in trs)}


def resets():
    d = S.get("stats_from")
    if not isinstance(d, dict):
        d = S["stats_from"] = {}
    return d


def stats_text(period):
    now = time.time() * 1000
    since = {"today": now - 86400_000, "7d": now - 7 * 86400_000, "all": 0}[period]
    name = {"today": "24 часа", "7d": "7 дней", "all": "всё время"}[period]
    reset_ts = resets().get(period, 0) if period != "all" else 0
    since = max(since, reset_ts)
    cl = [t for t in closed() if t["closed"] >= since]
    c = calc(cl)
    act = active()
    skipped = sum(1 for t in S["trades"] if t["status"] in ("cancelled", "expired")
                  and t.get("closed", 0) >= since)
    txt = f"📊 <b>Статистика · {name}</b>\n"
    if reset_ts:
        txt += f"🔄 с момента сброса: {fdt(reset_ts)}\n"
    txt += f"\n📈 Активных сделок: {len(act)}\n"
    if not c:
        return txt + "\nЗакрытых сделок пока нет."
    pf = "∞" if c["pf"] == float("inf") else f"{c['pf']:.2f}"
    be = f" / ➖ {c['be']}" if c["be"] else ""
    txt += (f"\n<b>Закрыто: {c['n']}</b>  (✅ {c['w']} / ❌ {c['l']}{be})\n"
            f"🎯 Winrate: <b>{c['wr']:.1f}%</b>\n"
            f"💰 Итого: <b>{c['R']:+.2f}R</b> · {c['pnl']:+.2f}% (без комиссий)\n"
            f"📐 Средняя: {c['avg']:+.2f}R · Profit factor: {pf}\n"
            f"🚫 Не исполнено/отменено: {skipped}\n")
    for d, ic in (("long", "🟢"), ("short", "🔴")):
        cd = calc([t for t in cl if t["dir"] == d])
        if cd:
            txt += f"\n{ic} {d.upper()}: {cd['n']} сд · WR {cd['wr']:.0f}% · {cd['R']:+.2f}R ({cd['pnl']:+.2f}%)"
    for tf in TF_MS:
        ct = calc([t for t in cl if t["tf"] == tf])
        if ct:
            txt += f"\n⏱ {tf}: {ct['n']} сд · WR {ct['wr']:.0f}% · {ct['R']:+.2f}R ({ct['pnl']:+.2f}%)"
    for lt, nm in RU["levels"].items():
        cc = calc([t for t in cl if t.get("ltype") == lt])
        if cc:
            txt += f"\n🧱 {nm}: {cc['n']} сд · WR {cc['wr']:.0f}% · {cc['R']:+.2f}R"
    sy = {}
    for t in cl:
        sy[t["sym"]] = sy.get(t["sym"], 0) + t["r"]
    if sy:
        best = sorted(sy.items(), key=lambda x: -x[1])
        txt += "\n\n🏅 Лучшие: " + ", ".join(f"{s} {r:+.1f}R" for s, r in best[:3])
        txt += "\n💀 Худшие: " + ", ".join(f"{s} {r:+.1f}R" for s, r in best[::-1][:3])
    return txt


def stats_rows(p):
    return [[{"text": ("• " if p == k else "") + n, "callback_data": f"s:{k}"}
             for k, n in (("today", "24ч"), ("7d", "7д"), ("all", "Всё"))],
            *([[{"text": f"🔄 Сбросить статистику за {'24ч' if p == 'today' else '7д'}",
                 "callback_data": f"rq:{p}"}]] if p in ("today", "7d") else []),
            [{"text": "🏠 Меню", "callback_data": "m"}]]


def hist_page(page):
    cl = sorted(closed(), key=lambda t: -t["closed"])
    per = 6
    pages = max(1, math.ceil(len(cl) / per))
    page = max(0, min(page, pages - 1))
    txt = f"📜 <b>История</b> · стр. {page + 1}/{pages} · всего {len(cl)}\n"
    if not cl:
        txt += "\nПока пусто."
    for t in cl[page * per:(page + 1) * per]:
        ic = {"tp": "✅", "sl": "❌", "be": "➖", "manual": "✋"}[t["status"]]
        txt += (f"\n{ic} #{t['id']} <b>{t['sym']}</b> {t['dir'].upper()} {t['tf']}\n"
                f"   {t['r']:+.2f}R · {t['pnl']:+.2f}% · {fp(t['entry'])} → {fp(t['exit'])} · "
                f"{fdt(t['closed'])}\n")
    rows = []
    nav = []
    if page > 0:
        nav.append(("◀️", f"h:{page - 1}"))
    if page < pages - 1:
        nav.append(("▶️", f"h:{page + 1}"))
    if nav:
        rows.append([{"text": a, "callback_data": b} for a, b in nav])
    rows.append([{"text": "📄 CSV", "callback_data": "csv"}, {"text": "🏠 Меню", "callback_data": "m"}])
    return txt, rows


def live_prices():
    try:
        p = {x["symbol"]: float(x["price"]) for x in bget("/api/v3/ticker/price")}
    except Exception:
        p = {}
    if any(t["sym"] == GOLD for t in active()):
        try:
            p[GOLD] = td_price()
        except Exception:
            pass
    return p


def open_page():
    act = sorted(active(), key=lambda t: t["id"])
    prices = live_prices() if act else {}
    txt = f"📂 <b>Активные сделки: {len(act)}</b>\n"
    rows = []
    tot_r = tot_p = 0.0
    n_open = 0
    if not act:
        txt += "\nСейчас нет."
    for t in act:
        sign = 1 if t["dir"] == "long" else -1
        px = prices.get(t["sym"])
        if t["status"] == "pending":
            st = "⏳ лимитка"
            if px:
                dist = (px / t["entry"] - 1) * 100
                st += f" · до входа {dist:+.2f}%"
        else:
            st = "📈 в позиции"
            if px:
                risk = abs(t["entry"] - t.get("sl0", t["sl"])) or 1e-12
                pnl = sign * (px / t["entry"] - 1) * 100
                r = sign * (px - t["entry"]) / risk
                tot_r += r
                tot_p += pnl
                n_open += 1
                st += f" · {'🟢' if pnl >= 0 else '🔴'} <b>{pnl:+.2f}%</b> ({r:+.2f}R)"
            if t.get("be"):
                st += " 🔒"
        rrs = f" · RR 1:{t['rr']:g}" if t.get("rr") else ""
        txt += (f"\n#{t['id']} <b>{t['sym']}</b> {t['dir'].upper()} {t['tf']}{rrs}\n"
                f"   {st}\n"
                f"   вход {fp(t['entry'])} · SL {fp(t['sl'])} · TP {fp(t['tp'])}\n")
        rows.append([{"text": f"❌ Закрыть #{t['id']}", "callback_data": f"x:{t['id']}"}])
    if n_open:
        txt += f"\n💼 Итого по открытым: <b>{tot_p:+.2f}%</b> ({tot_r:+.2f}R)"
    rows.append([{"text": "🔄 Обновить", "callback_data": "o"}, {"text": "🏠 Меню", "callback_data": "m"}])
    return txt, rows


# ----------------------------------------------------------------- меню
def gold_line():
    c = S["settings"]
    if not c.get("gold"):
        return "Золото (XAUUSD): ⚪ выключено"
    if not TD_KEY:
        return "Золото (XAUUSD): ⚠️ нет секрета TWELVEDATA_KEY"
    return (f"Золото (XAUUSD): 🟢 {', '.join(S['gset']['tfs'])} · "
            f"запросов Twelve Data сегодня: {td_state()['n']}/{TD_CAP}")


def main_menu():
    c = S["settings"]
    txt = (f"🤖 <b>Sweep · RR скринер</b>\n\n"
           f"Автоскан: {'🟢 включён' if S['scan_on'] else '⏸ пауза'}\n"
           f"TF: {', '.join(c['tfs'])} · монет: {c['top']} · {DIR_RU[c['dir']]}\n"
           f"Уровни: {fval('levels', c['levels'])}\n"
           f"Вход: {fval('entry', c['entry'])} · SL за sweep · TP 1:{c['rr']:g}\n"
           f"Цель-зона: {'🟢 включена' if c.get('tz') else '⚪ выключена'}\n"
           f"{gold_line()}\n"
           f"Активных сделок: {len(active())}")
    rows = [
        [{"text": "📊 Статистика", "callback_data": "s:all"}, {"text": "📂 Открытые", "callback_data": "o"}],
        [{"text": "📜 История", "callback_data": "h:0"}, {"text": "⚙️ Настройки", "callback_data": "g:strat"}],
        [{"text": "🔍 Скан сейчас", "callback_data": "scan"},
         {"text": "⏸ Пауза" if S["scan_on"] else "▶️ Включить", "callback_data": "tog"}],
        [{"text": "🎯 Цель-зона: " + ("✅ ВКЛ" if c.get("tz") else "❌ ВЫКЛ"), "callback_data": "tz"},
         {"text": "🥇 Золото " + ("✅" if c.get("gold") else "❌"), "callback_data": "gm"}],
        [{"text": "🧪 Бэктест", "callback_data": "bt"}, {"text": "ℹ️ О стратегии", "callback_data": "about"}],
    ]
    return txt, rows


def scfg(scope):
    return S["gset"] if scope == "g" else S["settings"]


def settings_page(group, scope="c"):
    g = scope == "g"
    items = [x for x in (GSPEC if g else SPEC) if x[3] == group]
    txt = f"⚙️ <b>{'🥇 Золото' if g else 'Настройки'} · {(GGROUPS if g else GROUPS)[group]}</b>\nНажми на параметр, чтобы изменить."
    if g:
        txt += "\nЭти настройки касаются только золота."
    pc, pg = ("gc", "gg") if g else ("c", "g")
    btns = [{"text": f"{lbl}: {fval(k, scfg(scope)[k])}", "callback_data": f"{pc}:{k}"}
            for k, lbl, _, _ in items]
    rows = [btns[i:i + 2] for i in range(0, len(btns), 2)]
    nav = [{"text": ("• " if gr == group else "") + n, "callback_data": f"{pg}:{gr}"}
           for gr, n in (GGROUPS if g else GROUPS).items()]
    step = 3 if g else 2
    for i in range(0, len(nav), step):
        rows.append(nav[i:i + step])
    rows.append([{"text": "♻️ По умолчанию", "callback_data": "gdefq" if g else "defq"},
                 {"text": "🥇 Золото" if g else "🏠 Меню", "callback_data": "gm" if g else "m"}])
    return txt, rows


GOLD_HINT = {
    "tfs": "Поток (объём/delta) берётся с Binance, поэтому лимитов на сканирование нет. Twelve Data тратится только "
           "на пересчёт цены в XAUUSD при сигнале и на ведение сделок (5m-свечи, а при сделках на 1m — минутные).",
    "mode": "Поглощение+свип+CVD — полный рецепт. Только поглощение — вход после подтверждающей свечи. "
            "Истощение+свип+CVD — истощение само по себе слабо, поэтому нужны свип и дивергенция CVD.",
    "tp_mode": "POC — цель в уровне максимального объёма профиля. По RR — фиксированное соотношение.",
    "min_rr": "Если до POC слишком близко (RR ниже порога), сделка пропускается.",
    "abs_n": "Сколько свечей подряд считаем кластером «цена стоит».",
    "vol_k": "Поглощение: средний объём кластера во столько раз выше среднего за 20 свечей до него.",
    "flat_atr": "«Нет движения»: весь диапазон кластера не больше ATR × это число.",
    "delta_min": "Поглощение: доля delta от объёма кластера, минимум в сторону продавцов (для SHORT — покупателей).",
    "exh_k": "Истощение: объём кластера не выше среднего × это число.",
    "exh_fade": "Истощение: средняя |delta| в кластере не выше этой доли от |delta| на сливе.",
    "flush_n": "Сколько свечей перед кластером смотрим на слив.",
    "flush_atr": "Минимальный размер слива перед кластером в ATR.",
    "vp_back": "Сколько свечей до кластера берём в профиль объёма (для VAL, VAH и POC).",
    "va_pct": "Какую долю объёма охватывает Value Area вокруг POC.",
    "need_val": "Кластер должен быть у нижней границы зоны стоимости (для SHORT — у верхней).",
    "val_tol": "Насколько выше VAL (в ATR) может быть нижняя точка кластера.",
    "sweep_vol": "Свип идёт на малых принтах: объём свечи свипа не выше среднего × это число.",
    "need_cvd": "CVD должен сделать более высокий минимум, пока цена обновляет минимум (для SHORT зеркально).",
    "setup_back": "Сколько свечей может пройти между концом кластера и свипом.",
}


def option_page(key, scope="c"):
    g = scope == "g"
    lbl, opts, grp = spec_d(scope)[key]
    cur = scfg(scope)[key]
    pt, pv_ = ("gt", "gv") if g else ("t", "v")
    if key in MULTI:
        txt = f"⚙️ <b>{lbl}</b>\nМожно выбрать несколько. Сейчас: {fval(key, cur)}"
        btns = [{"text": ("✅ " if o in cur else "▫️ ") + RU.get(key, {}).get(o, str(o)),
                 "callback_data": f"{pt}:{key}:{i}"} for i, o in enumerate(opts)]
    else:
        txt = f"⚙️ <b>{lbl}</b>\nСейчас: {fval(key, cur)}"
        btns = [{"text": ("✔ " if o == cur else "") + fval(key, o), "callback_data": f"{pv_}:{key}:{i}"}
                for i, o in enumerate(opts)]
    if g:
        txt = txt.replace("⚙️", "🥇", 1)
        if key in GOLD_HINT:
            txt += "\n\n" + GOLD_HINT[key]
    rows = [btns[i:i + 3] for i in range(0, len(btns), 3)]
    rows.append([{"text": "◀️ Назад", "callback_data": f"{'gg' if g else 'g'}:{grp}"}])
    return txt, rows


def gold_menu():
    g, c = S["gset"], S["settings"]
    n_g = sum(1 for t in active() if t["sym"] == GOLD)
    tp = "POC" if g["tp_mode"] == "poc" else f"1:{g['rr']:g}"
    txt = (f"🥇 <b>Золото · XAUUSD (как в MT5) · order flow</b>\n\n{gold_line()}\n"
           f"TF: {', '.join(g['tfs'])} · {DIR_RU[g['dir']]}\n"
           f"Режим: {fval('mode', g['mode'])}\n"
           f"SL за low свипа · TP: {tp} · стоп {g['min_risk']:g}–{g['max_risk']:g}%\n"
           f"Активных сделок по золоту: {n_g}\n\n"
           f"Поток (объём, delta, CVD) — по PAXG (Binance), цены — XAUUSD. Настройки золота не влияют на крипту.")
    rows = [
        [{"text": "🥇 Золото: " + ("✅ ВКЛ" if c.get("gold") else "❌ ВЫКЛ"), "callback_data": "gold"}],
        [{"text": "⚙️ Настройки золота", "callback_data": "gg:strat"}],
        [{"text": "🧪 Бэктест золота (макс. история)", "callback_data": "gbt"}],
        [{"text": "ℹ️ О стратегии золота", "callback_data": "gabout"}, {"text": "🏠 Меню", "callback_data": "m"}],
    ]
    return txt, rows


GOLD_ABOUT = (
    "ℹ️ <b>Золото: absorption / exhaustion (order flow)</b>\n\n"
    "<b>Поглощение</b> — высокий объём при почти неподвижной цене: продавцы бьют по bid, delta глубоко в минус, "
    "но крупный лимитный покупатель всё забирает и ловит агрессивных продавцов.\n"
    "<b>Истощение</b> — низкий объём при неподвижной цене: продавцы перестали приходить, принты мельчают, "
    "delta затухает, толкать цену некому.\n"
    "Поглощение значит «кто-то останавливает движение», истощение — «движение никто не толкает».\n\n"
    "<b>Как торгуем LONG:</b> слив к VAL (нижняя граница зоны стоимости) → поглощение → свип лоя на малых "
    "принтах → CVD higher low → вход, SL под low, цель — POC. SHORT зеркально: VAH, поглощение покупок, "
    "свип хая, CVD lower high, цель POC.\n\n"
    "<b>Данные.</b> У спот-золота XAU/USD нет объёма и delta, поэтому поток считается по PAXG на Binance "
    "(delta = покупки − продажи тейкеров), а уровни пересчитываются на XAUUSD по текущей разнице цен. "
    "Поэтому это приближение к потоку XAUUSD, а не сам поток MT5.")


ABOUT = ("ℹ️ <b>Стратегия</b>\n\n"
         "1. <b>Ликвидность</b> — свинг-хаи/лои, равные хаи/лои, хай/лой вчера и прошлой недели "
         "(типы включаются в настройках). Уровень не должен быть уже снят.\n"
         "2. <b>Sweep</b> — свеча прокалывает уровень и закрывается обратно; фильтры: глубина прокола, "
         "тень, объём.\n"
         "3. <b>Вход</b> — по закрытию, лимитка на 50% свечи или после подтверждающей свечи.\n"
         "4. <b>SL</b> — строго за экстремумом свечи sweep. <b>TP</b> — по RR. "
         "Опционально безубыток после +1R/+1.5R.\n"
         "5. <b>Фильтры</b> — тренд старшего ТФ (EMA) и место до ближайшей ликвидности.\n"
         "6. <b>Цель-зона</b> (кнопка в меню) — в области тейка (80–150% пути до TP) должна быть значимая "
         "цель: равные хаи/лои, хай/лой дня или недели, максимум диапазона либо нечищенный FVG. "
         "Нет цели — сделку не берём.\n\n"
         "Кнопка «Бэктест» прогоняет текущие настройки по истории Binance. Сделки ведутся по минутным "
         "свечам (если в одной минуте задеты и SL и TP — считается стоп).")


def csv_bytes():
    sio = io.StringIO()
    w = csv.writer(sio)
    w.writerow(["id", "symbol", "dir", "tf", "level", "entry", "sl", "tp", "exit", "result", "R",
                "pnl_pct", "closed"])
    for t in sorted(closed(), key=lambda t: t["id"]):
        w.writerow([t["id"], t["sym"], t["dir"], t["tf"], t.get("ltype", ""), t["entry"], t["sl"],
                    t["tp"], t["exit"], t["status"], t["r"], t["pnl"], fdt(t["closed"])])
    return sio.getvalue().encode("utf-8")


# ----------------------------------------------------------------- обработка апдейтов
def on_message(m):
    chat = m["chat"]["id"]
    txt = (m.get("text") or "").strip()
    if not owner() and txt.startswith("/start"):
        S["owner"] = chat
    if chat != owner():
        return
    if txt.startswith(("/start", "/menu")):
        t, r = main_menu()
        send(chat, t, r)
    elif txt.startswith("/stats"):
        send(chat, stats_text("all"))
    elif txt.startswith("/backtest"):
        start_backtest(chat)


def on_callback(q):
    chat = q["message"]["chat"]["id"]
    mid = q["message"]["message_id"]
    if chat != owner():
        return
    d = q.get("data", "")
    note = None
    try:
        if d == "m":
            show(chat, mid, *main_menu())
        elif d.startswith("s:"):
            p = d[2:]
            show(chat, mid, stats_text(p), stats_rows(p))
        elif d.startswith("rq:"):
            p = d[3:]
            if p not in ("today", "7d"):
                show(chat, mid, stats_text("all"), stats_rows("all"))
            else:
                nm = "24 часа" if p == "today" else "7 дней"
                show(chat, mid, f"🔄 <b>Сбросить статистику за {nm}?</b>\n\nОбнулится только этот период. "
                     "Другие периоды, стратегия и настройки, история и открытые сделки не меняются.",
                     [[{"text": "✅ Да, сбросить", "callback_data": f"ry:{p}"},
                       {"text": "↩️ Отмена", "callback_data": f"s:{p}"}]])
        elif d.startswith("ry:"):
            p = d[3:]
            if p in ("today", "7d"):
                resets()[p] = int(time.time() * 1000)
                note = "Статистика сброшена"
            show(chat, mid, stats_text(p), stats_rows(p))
        elif d == "o":
            show(chat, mid, *open_page())
        elif d.startswith("h:"):
            show(chat, mid, *hist_page(int(d[2:])))
        elif d == "csv":
            tg("sendDocument", {"chat_id": chat}, files={"document": ("history.csv", csv_bytes())})
        elif d.startswith(("g:", "gg:")):
            sc, grp = ("g", d[3:]) if d.startswith("gg:") else ("c", d[2:])
            show(chat, mid, *settings_page(grp, sc))
        elif d.startswith(("c:", "gc:")):
            sc, key = ("g", d[3:]) if d.startswith("gc:") else ("c", d[2:])
            show(chat, mid, *option_page(key, sc))
        elif d.startswith(("v:", "gv:")):
            sc = "g" if d.startswith("gv:") else "c"
            _, k, i = d.split(":")
            scfg(sc)[k] = spec_d(sc)[k][1][int(i)]
            _univ["key"] = None
            show(chat, mid, *option_page(k, sc))
            note = "Сохранено"
        elif d.startswith(("t:", "gt:")):
            sc = "g" if d.startswith("gt:") else "c"
            _, k, i = d.split(":")
            o = spec_d(sc)[k][1][int(i)]
            cur = list(scfg(sc)[k])
            if o in cur:
                if len(cur) > 1:
                    cur.remove(o)
                else:
                    note = "Нужен минимум один"
            else:
                cur.append(o)
            scfg(sc)[k] = [x for x in spec_d(sc)[k][1] if x in cur]
            show(chat, mid, *option_page(k, sc))
        elif d in ("defq", "gdefq"):
            g = d == "gdefq"
            show(chat, mid, f"Сбросить {'настройки золота' if g else 'все настройки'} по умолчанию?",
                 [[{"text": "Да", "callback_data": "gdefy" if g else "defy"},
                   {"text": "Нет", "callback_data": "gg:strat" if g else "g:strat"}]])
        elif d == "gdefy":
            S["gset"] = dict(GOLD_DEFAULTS)
            show(chat, mid, *settings_page("strat", "g"))
            note = "Сброшено"
        elif d == "defy":
            keep = {k: S["settings"].get(k, DEFAULTS[k]) for k in ("tz", "gold")}
            S["settings"] = dict(DEFAULTS)
            S["settings"].update(keep)
            _univ["key"] = None
            show(chat, mid, *settings_page("strat"))
            note = "Сброшено"
        elif d == "tz":
            S["settings"]["tz"] = not S["settings"].get("tz", False)
            note = "Цель-зона включена" if S["settings"]["tz"] else "Цель-зона выключена"
            show(chat, mid, *main_menu())
        elif d == "gm":
            show(chat, mid, *gold_menu())
        elif d == "gold":
            S["settings"]["gold"] = not S["settings"].get("gold", False)
            if S["settings"]["gold"] and not TD_KEY:
                note = "Нужен секрет TWELVEDATA_KEY"
            else:
                note = "Золото включено" if S["settings"]["gold"] else "Золото выключено"
            show(chat, mid, *gold_menu())
        elif d == "gabout":
            show(chat, mid, GOLD_ABOUT, [[{"text": "◀️ Назад", "callback_data": "gm"}]])
        elif d == "gbt":
            start_gold_backtest(chat)
        elif d == "tog":
            S["scan_on"] = not S["scan_on"]
            show(chat, mid, *main_menu())
        elif d == "scan":
            tg("answerCallbackQuery", {"callback_query_id": q["id"], "text": "Сканирую…"})
            with _scan_lock:
                scan(manual=True)
        elif d == "bt":
            start_backtest(chat)
        elif d == "about":
            show(chat, mid, ABOUT, [[{"text": "🏠 Меню", "callback_data": "m"}]])
        elif d.startswith("x:"):
            tid = int(d[2:])
            t = next((x for x in S["trades"] if x["id"] == tid), None)
            if t and t["status"] == "pending":
                t.update(status="cancelled", closed=int(time.time() * 1000), note="вручную")
            elif t and t["status"] == "open":
                px = td_price() if t["sym"] == GOLD else float(
                    bget("/api/v3/ticker/price", {"symbol": t["sym"]})["price"])
                close_trade(t, px, "manual", int(time.time() * 1000))
                send(chat, f"✋ #{t['id']} {t['sym']} закрыта вручную: {t['r']:+.2f}R · {t['pnl']:+.2f}%")
            show(chat, mid, *open_page())
    finally:
        request_commit()
        try:
            tg("answerCallbackQuery", {"callback_query_id": q["id"], **({"text": note} if note else {})})
        except Exception:
            pass


# ----------------------------------------------------------------- главный цикл
def main():
    load_state()
    if not TOKEN:
        raise SystemExit("Нет TELEGRAM_TOKEN")
    try:
        me = tg("getMe")
        print(f"[start] бот @{me.get('username')} подключён к Telegram", flush=True)
        tg("deleteWebhook", {"drop_pending_updates": "false"})
    except Exception as e:
        print(f"[start] ОШИБКА подключения к Telegram (проверь секрет TELEGRAM_TOKEN): {e}", flush=True)
    print(f"[start] владелец: {owner()} · таймфреймы: {S['settings']['tfs']}", flush=True)
    deadline = time.time() + RUN_MIN * 60
    next_track = 0
    while time.time() < deadline:
        try:
            ups = tg("getUpdates", {"offset": S["offset"], "timeout": 5,
                                    "allowed_updates": json.dumps(["message", "callback_query"])}, timeout=20)
            for u in ups:
                S["offset"] = u["update_id"] + 1
                try:
                    if "message" in u:
                        on_message(u["message"])
                    elif "callback_query" in u:
                        on_callback(u["callback_query"])
                except Exception:
                    traceback.print_exc()
            now = time.time()
            if now >= next_track:
                track()
                next_track = now + 20
            if S["scan_on"] and owner():
                if not isinstance(S["last_candle"], dict):
                    S["last_candle"] = {}
                lc, due = S["last_candle"], []
                cfg_m = S["settings"]
                all_tfs = [tf for tf in TF_MS if tf in cfg_m["tfs"] or (gold_on() and tf in S["gset"]["tfs"])]
                for tf in all_tfs:
                    cur = int(now * 1000) // TF_MS[tf] * TF_MS[tf]
                    if cur > lc.get(tf, 0) and now * 1000 >= cur + 4000:
                        lc[tf] = cur
                        due.append(tf)
                if due:
                    threading.Thread(target=scan_job, args=(due,), daemon=True).start()
            maybe_commit()
        except Exception as e:
            print(f"[loop] ошибка: {e}", flush=True)
            traceback.print_exc()
            time.sleep(5)
    maybe_commit(force=True)


if __name__ == "__main__":
    main()
