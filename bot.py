"""Скринер «3 свечи»: две свечи одного цвета + третья того же цвета
снимает тенью обе предыдущие. Binance (публичные данные) + Telegram."""
import io, json, os, subprocess, threading, time, traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import numpy as np
import requests
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

API = "https://data-api.binance.vision/api/v3"
TOKEN = os.getenv("TG_TOKEN", "")
CHAT = os.getenv("CHAT_ID", "").strip()
STATE_FILE = "state.json"
RUN_SECONDS = 5.7 * 3600
TZ = timezone(timedelta(hours=5))  # Душанбе

TF = {"3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200,
      "4h": 14400, "6h": 21600, "8h": 28800, "12h": 43200, "1d": 86400,
      "3d": 259200, "1w": 604800}
BT_DAYS = [3, 14, 30, 60, 90, 180, 365, 730, 1000]
BT_MAX_REQUESTS = 25000
STABLE = {"WBTC", "WBETH", "BNSOL", "USDC", "FDUSD", "TUSD", "USDP", "DAI", "EUR", "BUSD", "AEUR", "XUSD",
          "USD1", "USDE", "EURI", "USDS", "PYUSD", "RLUSD", "BFUSD"}

DEFAULT = {
    "settings": {"on": True, "ver": 2, "tfs": ["5m", "15m", "1h"], "coins": 200, "dir": "both",
                 "rr": 2, "wick": 1.5, "quality": "normal", "ema": True,
                 "min_stop": 0.3, "fee": 0.1},
    "offset": 0, "done": {}, "seen": [], "open": [], "closed": [],
    "reset": {"24h": 0, "7d": 0},
}


def load_state():
    st = json.loads(json.dumps(DEFAULT))
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            old = json.load(f)
        cfg = old.pop("settings", {})
        if cfg.get("ver") != 2:  # новые фильтры качества включаются один раз
            cfg = {k: v for k, v in cfg.items() if k in ("on", "coins", "dir", "rr", "fee")}
            old["done"] = {}
        st["settings"].update(cfg)
        st.update(old)
    except FileNotFoundError:
        pass
    return st


S = None
dirty = False
last_commit = time.time()


def save(push=False):
    global dirty, last_commit
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(S, f, ensure_ascii=False)
    dirty = True
    if push or time.time() - last_commit > 300:
        git_push()


def git_push():
    global dirty, last_commit
    if not dirty or not os.getenv("GITHUB_ACTIONS"):
        return
    cmds = [["git", "config", "user.name", "screener"],
            ["git", "config", "user.email", "bot@users.noreply.github.com"],
            ["git", "add", STATE_FILE],
            ["git", "commit", "-m", "state"],
            ["git", "pull", "--rebase", "-X", "theirs"],
            ["git", "push"]]
    for c in cmds:
        r = subprocess.run(c, capture_output=True, text=True)
        if r.returncode and c[1] not in ("commit",):
            print("git:", r.stderr.strip())
    dirty, last_commit = False, time.time()


# ---------- Binance ----------
http = threading.local()
rate_lock = threading.Lock()
next_slot = 0.0


def api(path, params=None, weight=2):
    global next_slot
    if not hasattr(http, "s"):
        http.s = requests.Session()
    for attempt in range(5):
        with rate_lock:  # не больше ~4000 weight в минуту
            wait = max(0, next_slot - time.time())
            next_slot = max(time.time(), next_slot) + weight * 0.015
        time.sleep(wait)
        try:
            r = http.s.get(API + path, params=params, timeout=20)
            if r.status_code in (418, 429):
                time.sleep(int(r.headers.get("Retry-After", 60)))
                continue
            r.raise_for_status()
            return r.json()
        except requests.RequestException:
            if attempt == 4:
                raise
            time.sleep(2 * (attempt + 1))
    raise RuntimeError("Binance: превышен лимит запросов")


def klines(sym, tf, limit=1000, start=None, end=None):
    p = {"symbol": sym, "interval": tf, "limit": limit}
    if start is not None:
        p["startTime"] = int(start)
    if end is not None:
        p["endTime"] = int(end)
    return api("/klines", p)


def arrays(rows):
    """время, o, h, l, c, время закрытия, объём в USDT, число сделок"""
    if not rows:
        return np.empty((8, 0))
    return np.array([[float(r[i]) for i in (0, 1, 2, 3, 4, 6, 7, 8)] for r in rows]).T


def market_cap_ranking(pages):
    """Тикеры по капитализации (CoinGecko), от крупных к мелким."""
    out = []
    for page in range(1, pages + 1):
        for attempt in range(4):
            r = requests.get("https://api.coingecko.com/api/v3/coins/markets",
                             params={"vs_currency": "usd", "order": "market_cap_desc",
                                     "per_page": 250, "page": page}, timeout=30)
            if r.status_code != 429:
                break
            time.sleep(65)
        r.raise_for_status()
        out += [x["symbol"].upper() for x in r.json()]
        time.sleep(3)
    return out


top_lock = threading.Lock()


def top_symbols(n):
    """Топ-N монет по капитализации, которые торгуются на Binance к USDT."""
    with top_lock:
        cache = S.get("top") or {"time": 0, "list": []}
        if time.time() - cache["time"] > 12 * 3600:
            try:
                info = api("/exchangeInfo", {"permissions": "SPOT"}, weight=20)
                live = {x["baseAsset"]: x["symbol"] for x in info["symbols"]
                        if x["quoteAsset"] == "USDT" and x["status"] == "TRADING"}
                found = []
                for base in market_cap_ranking(4):
                    if base in live and base not in STABLE and live[base] not in found:
                        found.append(live[base])
                cache = {"time": time.time(), "list": found[:300]}
                S["top"] = cache
            except Exception as e:
                print("top:", e)  # остаётся прошлый список
        return cache["list"][:n]


# ---------- стратегия ----------
def ema(x, period=200):
    out = np.empty_like(x)
    k = 2 / (period + 1)
    v = x[0]
    for i, p in enumerate(x):
        v += k * (p - v)
        out[i] = v
    return out


# мин. тело к среднему, тело к свече, равенство тел, фитиль сверху, сделок, объём 3-й
QUALITY = {"normal": (0.8, 0.5, 0.4, 0.3, 100, 1.0),
           "strict": (1.2, 0.6, 0.5, 0.2, 300, 1.5)}


def prev_mean(x, period, shift):
    """Среднее period значений, заканчивающихся за shift свечей до текущей."""
    cs = np.concatenate(([0.0], np.cumsum(x, dtype=float)))
    out = np.full(len(x), np.nan)
    first = period + shift - 1
    if len(x) > first:
        hi = np.arange(first, len(x)) - shift + 1
        out[first:] = (cs[hi] - cs[hi - period]) / period
    return out


def signals(a, cfg):
    """Индексы третьей свечи для LONG и SHORT."""
    t, o, h, l, c, _, vol, trades = a
    n = len(t)
    res = []
    if n < 45:
        return res
    k_body, k_full, k_equal, k_top, k_trades, k_vol = QUALITY[cfg["quality"]]
    trend = ema(c, 50) if cfg["ema"] else None
    body = np.abs(c - o)
    full = body >= k_full * (h - l)
    b1, b2, b3 = body[:-2], body[1:-1], body[2:]
    avg_body = prev_mean(body, 20, 3)[2:]
    small = np.minimum(np.minimum(b1, b2), b3)
    big = np.maximum(np.maximum(b1, b2), b3)
    # живой рынок: в большинстве свечей много сделок и почти нет пустых
    busy = prev_mean(trades >= k_trades, 40, 0)[2:] >= 0.5
    flat = prev_mean((h == l) | (trades < 10), 40, 0)[2:] <= 0.05
    volume_ok = vol[2:] >= k_vol * prev_mean(vol, 20, 3)[2:]
    base = (small >= k_body * avg_body) & (small >= k_equal * big) & (small > 0)
    base &= full[:-2] & full[1:-1] & busy & flat & volume_ok
    for side in ("LONG", "SHORT"):
        if cfg["dir"] not in ("both", side.lower()):
            continue
        d = 1 if side == "LONG" else -1
        col = (c - o) * d > 0
        # лесенка: закрытия и края 2-й свечи идут по направлению
        stairs = (((c[1:-1] - c[:-2]) * d > 0) & ((c[2:] - c[1:-1]) * d > 0))
        if side == "LONG":
            stairs &= l[1:-1] > l[:-2]
            sweep = l[2:] < np.minimum(l[1:-1], l[:-2])
            wick, top, stop = np.minimum(o, c) - l, h - np.maximum(o, c), l
        else:
            stairs &= h[1:-1] < h[:-2]
            sweep = h[2:] > np.maximum(h[1:-1], h[:-2])
            wick, top, stop = h - np.maximum(o, c), np.minimum(o, c) - l, h
        m = base & col[:-2] & col[1:-1] & col[2:] & stairs & sweep
        m &= (wick[2:] >= cfg["wick"] * b3) & (top[2:] <= k_top * b3)
        m &= np.abs(c[2:] - stop[2:]) / c[2:] * 100 >= max(cfg["min_stop"], 1e-9)
        if trend is not None:
            slope = np.zeros(n)
            slope[10:] = trend[10:] - trend[:-10]
            m &= ((c[2:] - trend[2:]) * d > 0) & (slope[2:] * d > 0)
        res += [(int(i) + 2, side) for i in np.nonzero(m)[0]]
    return sorted(res)


def levels(a, i, side, rr):
    entry = a[4][i]
    stop = a[3][i] if side == "LONG" else a[2][i]
    return float(entry), float(stop), float(entry + rr * (entry - stop))


def first_hit(a, j, side, stop, tp):
    """(индекс, 'tp'|'sl') начиная со свечи j. Оба в одной свече = стоп."""
    h, l = a[2], a[3]
    step = 256
    while j < len(h):
        hs, ls = h[j:j + step], l[j:j + step]
        sl = ls <= stop if side == "LONG" else hs >= stop
        win = hs >= tp if side == "LONG" else ls <= tp
        any_ = sl | win
        if any_.any():
            k = int(any_.argmax())
            return j + k, "sl" if sl[k] else "tp"
        j += step
        step *= 2
    return None, None


# ---------- Telegram ----------
def tg(method, files=None, **data):
    if "reply_markup" in data:
        data["reply_markup"] = json.dumps(data["reply_markup"])
    for _ in range(3):
        try:
            r = requests.post(f"https://api.telegram.org/bot{TOKEN}/{method}",
                              data=data, files=files, timeout=40).json()
        except (requests.RequestException, ValueError) as e:
            print("telegram:", type(e).__name__)
            time.sleep(3)
            continue
        if r.get("ok"):
            return r["result"]
        retry = r.get("parameters", {}).get("retry_after")
        if not retry:
            if "not modified" not in r.get("description", ""):
                print("telegram:", r.get("description"))
            return None
        time.sleep(retry + 1)


def send(text, kb=None, chat=None):
    extra = {"reply_markup": {"inline_keyboard": kb}} if kb else {}
    return tg("sendMessage", chat_id=chat or CHAT, text=text[:4000], **extra)


def fmt(p):
    return f"{p:.8f}".rstrip("0").rstrip(".") if p < 1 else f"{p:.6g}" if p < 100000 else f"{p:.2f}"


def dt(ms):
    return datetime.fromtimestamp(ms / 1000, TZ).strftime("%d.%m %H:%M")


def chart(sym, tf, a, i, side, entry, stop, tp):
    lo, n = max(0, i - 29), i + 1
    fig, (ax, vx) = plt.subplots(2, 1, figsize=(10, 7), dpi=110, sharex=True,
                                 gridspec_kw={"height_ratios": [4, 1], "hspace": 0.03})
    for x, k in enumerate(range(lo, n)):
        o, h, l, c = a[1:5, k]
        color = "#26a69a" if c >= o else "#ef5350"
        ax.vlines(x, l, h, color=color, lw=1)
        vx.bar(x, a[6, k], color=color, width=0.7)
        ax.bar(x, max(abs(c - o), (h - l) * 0.01), bottom=min(o, c), color=color, width=0.7)
    last = n - lo - 1
    ax.axvspan(last - 2.5, last + 0.5, color="gold", alpha=0.18)
    for x, k in zip((last - 2, last - 1, last), (i - 2, i - 1, i)):
        y = a[3][k] if side == "LONG" else a[2][k]
        ax.annotate(str(x - last + 3), (x, y), textcoords="offset points",
                    xytext=(0, -14 if side == "LONG" else 6), ha="center", weight="bold")
    for y, name, color in ((entry, "Вход", "#1e88e5"), (stop, "Стоп", "#e53935"),
                           (tp, "Тейк", "#2e7d32")):
        ax.hlines(y, last - 2, last + 8, color=color, ls="--", lw=1.3)
        ax.text(last + 8.3, y, f"{name} {fmt(y)}", color=color, va="center", fontsize=9)
    bottom = min(a[3, lo:n].min(), stop, tp)
    top = max(a[2, lo:n].max(), stop, tp)
    ax.set_ylim(bottom - (top - bottom) * 0.08, top + (top - bottom) * 0.05)
    ax.set_xlim(-1, last + 15)
    vx.set_ylabel("Объём")
    vx.set_yticks([])
    ax.set_title(f"{sym} · {tf} · {side}")
    ax.grid(alpha=0.2)
    vx.set_xticks([])
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight")
    plt.close(fig)
    return buf.getvalue()


# ---------- меню ----------
def btn(text, data):
    return {"text": text, "callback_data": data}


def mark(on, text):
    return ("✅ " if on else "") + text


def rows(items, n):
    return [items[i:i + n] for i in range(0, len(items), n)]


BACK = [btn("⬅️ Меню", "m:main")]


def view(name):
    c = S["settings"]
    if name == "tf":
        kb = rows([btn(mark(t in c["tfs"], t), "tf:" + t) for t in TF], 4)
        kb.append([btn("Все", "tf:all"), btn("Только 1h", "tf:one")])
        return "Таймфреймы (можно несколько):", kb + [BACK]
    if name == "set":
        kb = [[btn(mark(c["coins"] == v, str(v)), f"s:coins:{v}") for v in (50, 100, 200, 300)],
              [btn(mark(c["dir"] == v, t), f"s:dir:{v}") for v, t in
               (("long", "Только LONG"), ("short", "Только SHORT"), ("both", "Оба"))],
              [btn(mark(c["rr"] == v, f"1:{v}"), f"s:rr:{v}") for v in (1, 2, 3, 4, 5)],
              [btn(mark(c["wick"] == v, t), f"s:wick:{v}") for v, t in
               ((1.0, "Тень ≥1x"), (1.5, "≥1.5x"), (2.0, "≥2x"), (3.0, "≥3x"))],
              [btn(mark(c["min_stop"] == v, t), f"s:min_stop:{v}") for v, t in
               ((0.3, "Стоп ≥0.3%"), (0.5, "≥0.5%"), (1.0, "≥1%"))],
              [btn(mark(c["quality"] == v, t), f"s:quality:{v}") for v, t in
               (("normal", "Качество: обычное"), ("strict", "Строгое"))],
              [btn(mark(c["ema"], "Фильтр тренда EMA50"), "t:ema")], BACK]
        return ("Настройки\nРяды: монеты / направление / тейк / длина тени к телу / "
                "минимальный стоп / качество свечей / тренд"), kb
    if name == "bt":
        kb = rows([btn(f"{d} дн.", f"bt:{d}") for d in BT_DAYS], 3)
        return (f"Бэктест по текущим настройкам\nТФ: {', '.join(c['tfs'])}\n"
                f"Монет: {c['coins']}. Выбери период:"), kb + [BACK]
    text = (f"Скринер «3 свечи» — {'🟢 включён' if c['on'] else '🔴 выключен'}\n"
            f"ТФ: {', '.join(c['tfs'])}\nМонет: {c['coins']} · {c['dir']} · тейк 1:{c['rr']}")
    kb = [[btn("⏱ Таймфреймы", "m:tf"), btn("⚙️ Настройки", "m:set")],
          [btn("📊 Статистика", "st:24h"), btn("📂 Открытые", "m:open")],
          [btn("📜 История", "m:hist"), btn("🧪 Бэктест", "m:bt")],
          [btn("⏸ Выключить" if c["on"] else "▶️ Включить", "t:on")]]
    return text, kb


def summary(trades):
    if not trades:
        return "закрытых сделок нет"
    wins = sum(t["result"] == "tp" for t in trades)
    r = sum(t["r"] for t in trades)
    return (f"{len(trades)} сделок · ✅ {wins} / ❌ {len(trades) - wins} · "
            f"винрейт {wins / len(trades) * 100:.1f}% · итог {r:+.2f}R")


def stats_view(period):
    now = time.time() * 1000
    since = {"24h": now - 86400e3, "7d": now - 7 * 86400e3, "all": 0}[period]
    since = max(since, S["reset"].get(period, 0))
    tr = [t for t in S["closed"] if t["closed"] >= since]
    lines = [f"📊 Статистика: {period}", summary(tr), f"Открытых сейчас: {len(S['open'])}"]
    for key, title in (("tf", "По таймфреймам"), ("side", "По направлению")):
        groups = sorted({t[key] for t in tr})
        if groups:
            lines.append(f"\n{title}:")
            lines += [f"{g}: {summary([t for t in tr if t[key] == g])}" for g in groups]
    lines.append("\nR = размер стопа. Комиссия учтена.")
    kb = [[btn(mark(period == p, p), "st:" + p) for p in ("24h", "7d", "all")]]
    if period != "all":
        kb.append([btn(f"🗑 Сбросить {period}", "reset:" + period)])
    return "\n".join(lines), kb + [BACK]


def open_view():
    if not S["open"]:
        return "Открытых сделок нет", [BACK]
    prices = {p["symbol"]: float(p["price"]) for p in api("/ticker/price", weight=4)}
    lines = [f"📂 Открытые: {len(S['open'])}"]
    for t in S["open"][-30:]:
        p = prices.get(t["sym"], t["entry"])
        pnl = (p / t["entry"] - 1) * 100 * (1 if t["side"] == "LONG" else -1)
        lines.append(f"{t['sym']} {t['tf']} {t['side']} 1:{t['rr']} · {pnl:+.2f}%")
    return "\n".join(lines), [[btn("🔄 Обновить", "m:open")], BACK]


def hist_view():
    lines = ["📜 Последние 25 сделок:"]
    for t in reversed(S["closed"][-25:]):
        lines.append(f"{'✅' if t['result'] == 'tp' else '❌'} {dt(t['closed'])} "
                     f"{t['sym']} {t['tf']} {t['side']} {t['r']:+.2f}R")
    return "\n".join(lines) if len(lines) > 1 else "История пуста", [BACK]


def on_update(u):
    cq = u.get("callback_query")
    msg = cq["message"] if cq else u.get("message")
    if not msg:
        return
    chat = str(msg["chat"]["id"])
    if not CHAT:
        send(f"Твой CHAT_ID: {chat}\nДобавь его в GitHub → Secrets и перезапусти workflow.", chat=chat)
        return
    if chat != CHAT:
        return
    if not cq:
        send(*view("main"))
        return
    tg("answerCallbackQuery", callback_query_id=cq["id"])
    kind, _, arg = cq["data"].partition(":")
    c = S["settings"]
    name = "main"
    if kind == "m":
        name = arg
    elif kind == "tf":
        if arg == "all":
            c["tfs"] = list(TF)
        elif arg == "one":
            c["tfs"] = ["1h"]
        else:
            sel = set(c["tfs"]) ^ {arg}
            c["tfs"] = [t for t in TF if t in sel] or c["tfs"]
        name = "tf"
    elif kind == "s":
        key, val = arg.split(":")
        c[key] = val if key in ("dir", "quality") else float(val) if key in ("wick", "min_stop") else int(val)
        name = "set"
    elif kind == "t":
        c[arg] = not c[arg]
        name = "main" if arg == "on" else "set"
    elif kind == "reset":
        S["reset"][arg] = time.time() * 1000
    elif kind == "bt":
        start_backtest(int(arg))
        return
    if kind in ("tf", "s", "t", "reset"):
        save()
    if kind == "st" or kind == "reset":
        text, kb = stats_view(arg)
    elif name == "open":
        text, kb = open_view()
    elif name == "hist":
        text, kb = hist_view()
    else:
        text, kb = view(name)
    tg("editMessageText", chat_id=chat, message_id=msg["message_id"], text=text[:4000],
       reply_markup={"inline_keyboard": kb})


# ---------- сканер ----------
def scan(tf):
    cfg = dict(S["settings"])
    fresh = max(180, min(TF[tf] * 0.5, 3600)) * 1000

    def one(sym):
        try:
            a = arrays(klines(sym, tf, 300))
            if a.shape[1]:
                a = a[:, a[5] < time.time() * 1000]  # только закрытые свечи
            found = []
            for i, side in signals(a, cfg):
                if i == a.shape[1] - 1 and time.time() * 1000 - a[5][i] < fresh:
                    found.append((sym, a, i, side))
            return found
        except Exception as e:
            print("scan", sym, tf, e)
            return []

    with ThreadPoolExecutor(8) as ex:
        results = [x for part in ex.map(one, top_symbols(cfg["coins"])) for x in part]
    for sym, a, i, side in results:
        key = f"{sym}|{tf}|{side}|{int(a[0][i])}"
        busy = any(t["sym"] == sym and t["tf"] == tf and t["side"] == side for t in S["open"])
        if key in S["seen"] or busy:
            continue
        entry, stop, tp = levels(a, i, side, cfg["rr"])
        color = "зелёные" if side == "LONG" else "красные"
        edge = "низы" if side == "LONG" else "максимумы"
        risk = abs(entry - stop) / entry * 100
        text = (f"{'🟢' if side == 'LONG' else '🔴'} {side} {sym} · {tf}\n"
                f"Вход: {fmt(entry)}\nСтоп: {fmt(stop)} ({risk:.2f}%)\n"
                f"Тейк 1:{cfg['rr']}: {fmt(tp)}\n\n"
                f"Почему: 3 плотные {color} свечи лесенкой, третья тенью сняла {edge} двух предыдущих.\n"
                f"Свеча закрылась: {dt(a[5][i] + 1)}")
        png = chart(sym, tf, a, i, side, entry, stop, tp)
        if not tg("sendPhoto", files={"photo": ("chart.png", png)}, chat_id=CHAT, caption=text):
            continue
        S["seen"] = (S["seen"] + [key])[-2000:]
        opened = int(a[5][i]) + 1
        S["open"].append({"sym": sym, "tf": tf, "side": side, "entry": entry, "stop": stop,
                          "tp": tp, "rr": cfg["rr"], "opened": opened, "checked": opened})
        save()


def check_trades():
    def one(t):
        try:
            a = arrays(klines(t["sym"], "1m", 1000, start=t["checked"]))
            if not a.shape[1]:
                return t, None, None
            i, res = first_hit(a, 0, t["side"], t["stop"], t["tp"])
            if res:
                return t, res, int(min(a[5][i], time.time() * 1000))
            done = a[0][a[5] < time.time() * 1000]
            if len(done):
                t["checked"] = int(done[-1]) + 60000
        except Exception as e:
            print("check", t["sym"], e)
        return t, None, None

    with ThreadPoolExecutor(8) as ex:
        results = list(ex.map(one, list(S["open"])))
    for t, res, when in results:
        if not res:
            continue
        risk = abs(t["entry"] - t["stop"]) / t["entry"] * 100
        r = (t["rr"] if res == "tp" else -1) - S["settings"]["fee"] / risk
        S["open"].remove(t)
        S["closed"] = (S["closed"] + [dict(t, result=res, r=round(r, 3), closed=when)])[-5000:]
        send(f"{'✅ Тейк' if res == 'tp' else '❌ Стоп'}: {t['sym']} {t['tf']} "
             f"{t['side']} · {r:+.2f}R")
        save()


# ---------- бэктест ----------
bt_thread = None


def history(sym, tf, start_ms):
    parts, cur = [], start_ms
    while True:
        batch = klines(sym, tf, 1000, start=cur)
        if batch:
            parts.append(arrays(batch))
        if len(batch) < 1000:
            break
        cur = batch[-1][0] + 1
    if not parts:
        return np.empty((8, 0))
    a = np.concatenate(parts, axis=1)
    return a[:, a[5] < time.time() * 1000]


def backtest(days, cfg):
    syms = top_symbols(cfg["coins"])
    need = sum(len(syms) * ((days * 86400 // TF[tf] + 200) // 1000 + 1) for tf in cfg["tfs"])
    if need > BT_MAX_REQUESTS:
        send(f"Слишком большой объём (~{need} запросов, предел {BT_MAX_REQUESTS}). "
             "Убери мелкие ТФ, уменьши число монет или период.")
        return
    send(f"🧪 Бэктест {days} дн. запущен: {len(syms)} монет, ТФ {', '.join(cfg['tfs'])}. "
         f"Примерно {max(1, round(need * 0.03 / 60))}+ мин.")
    start = int((time.time() - days * 86400) * 1000)
    # по каждому RR: [сделки, победы, сумма R с комиссией]
    total = {rr: [0, 0, 0.0] for rr in range(1, 6)}
    by_tf = {tf: [0, 0, 0.0] for tf in cfg["tfs"]}
    by_side = {s: [0, 0, 0.0] for s in ("LONG", "SHORT")}
    errors = 0
    for tf in cfg["tfs"]:
        warm = 200 * TF[tf] * 1000

        def one(sym):
            try:
                a = history(sym, tf, start - warm)
                sig = [s for s in signals(a, cfg) if a[0][s[0]] >= start]
                out = []
                for rr in total:
                    free = {"LONG": -1, "SHORT": -1}
                    for i, side in sig:
                        if i < free[side]:
                            continue  # по этой стороне сделка ещё открыта
                        entry, stop, tp = levels(a, i, side, rr)
                        j, res = first_hit(a, i + 1, side, stop, tp)
                        if res is None:
                            free[side] = a.shape[1]
                            continue
                        free[side] = j
                        fee = cfg["fee"] / (abs(entry - stop) / entry * 100)
                        out.append((rr, side, res == "tp", (rr if res == "tp" else -1) - fee))
                return out
            except Exception as e:
                print("bt", sym, tf, e)
                return None

        with ThreadPoolExecutor(4) as ex:
            for out in ex.map(one, syms):
                if out is None:
                    errors += 1
                    continue
                for rr, side, win, r in out:
                    groups = [total[rr]]
                    if rr == cfg["rr"]:
                        groups += [by_tf[tf], by_side[side]]
                    for g in groups:
                        g[0] += 1
                        g[1] += win
                        g[2] += r
        send(f"… {tf} готов")

    def line(name, g):
        if not g[0]:
            return f"{name}: сделок нет"
        return (f"{name}: {g[0]} сд. · винрейт {g[1] / g[0] * 100:.1f}% · "
                f"{g[2]:+.1f}R · {g[2] / g[0]:+.3f}R/сд.")

    lines = [f"🧪 Бэктест {days} дн. · монет {len(syms)}", "", "Сравнение тейков:"]
    lines += [line(f"1:{rr}", g) for rr, g in total.items()]
    lines += ["", f"Для 1:{cfg['rr']} по ТФ:"] + [line(k, g) for k, g in by_tf.items()]
    lines += ["", "По направлению:"] + [line(k, g) for k, g in by_side.items()]
    lines += ["", f"Комиссия {cfg['fee']}% за сделку учтена, проскальзывание нет. "
              "Стоп и тейк в одной свече = стоп. Незакрытые не считаются."]
    if errors:
        lines.append(f"Не загрузилось: {errors}")
    send("\n".join(lines))


def start_backtest(days):
    global bt_thread
    if bt_thread and bt_thread.is_alive():
        send("Бэктест уже идёт, подожди.")
        return
    cfg = json.loads(json.dumps(S["settings"]))

    def run():
        try:
            backtest(days, cfg)
        except Exception as e:
            traceback.print_exc()
            send(f"Ошибка бэктеста: {e}")

    bt_thread = threading.Thread(target=run, daemon=True)
    bt_thread.start()


# ---------- главный цикл ----------
def main():
    global S
    if not TOKEN:
        raise SystemExit("Нет секрета TG_TOKEN")
    S = load_state()
    started, last_check = time.time(), 0
    while time.time() - started < RUN_SECONDS:
        try:
            for u in tg("getUpdates", offset=S["offset"], timeout=5) or []:
                S["offset"] = u["update_id"] + 1
                save()
                on_update(u)
            if CHAT and S["settings"]["on"]:
                for tf in list(S["settings"]["tfs"]):
                    # 3d и 1w проверяем раз в сутки, свежесть решает по времени закрытия
                    mark_ = int((time.time() - 5) // min(TF[tf], 86400))
                    if S["done"].get(tf) != mark_:
                        scan(tf)
                        S["done"][tf] = mark_
                        save()
            if CHAT and time.time() - last_check > 60:
                check_trades()
                last_check = time.time()
        except Exception:
            traceback.print_exc()
            time.sleep(10)
    save(push=True)


if __name__ == "__main__":
    main()
