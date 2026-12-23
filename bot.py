"""Скринер «3 свечи»: две свечи одного цвета + третья того же цвета
снимает тенью обе предыдущие. Binance (публичные данные) + Telegram."""
import io, json, multiprocessing, os, subprocess, threading, time, traceback, zipfile
from concurrent.futures import (FIRST_COMPLETED, ProcessPoolExecutor, ThreadPoolExecutor,
                                wait)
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
STABLE = {"WBTC", "WBETH", "BNSOL", "USDC", "FDUSD", "TUSD", "USDP", "DAI", "EUR", "BUSD", "AEUR", "XUSD",
          "USD1", "USDE", "EURI", "USDS", "PYUSD", "RLUSD", "BFUSD"}

DEFAULT = {
    "settings": {"on": True, "ver": 3, "tfs": ["5m", "15m", "1h"], "coins": 200, "dir": "both",
                 "rr": 2, "wick": 1.0, "quality": "normal", "ema": False,
                 "min_stop": 0.2, "fee": 0.1},
    "offset": 0, "done": {}, "seen": [], "open": [], "closed": [],
    "reset": {"24h": 0, "7d": 0},
}


def load_state():
    st = json.loads(json.dumps(DEFAULT))
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            old = json.load(f)
        cfg = old.pop("settings", {})
        if cfg.get("ver") != 3:  # новые фильтры качества включаются один раз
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
api_calls = [0]
plot_lock = threading.Lock()


def api(path, params=None, weight=2):
    global next_slot
    if not hasattr(http, "s"):
        http.s = requests.Session()
    for attempt in range(5):
        with rate_lock:  # не больше ~5000 weight в минуту
            wait = max(0, next_slot - time.time())
            next_slot = max(time.time(), next_slot) + weight * 0.012
        time.sleep(wait)
        try:
            api_calls[0] += 1
            r = http.s.get(API + path, params=params, timeout=20)
            if r.status_code in (418, 429):
                time.sleep(int(r.headers.get("Retry-After", 60)))
                continue
            r.raise_for_status()
            if int(r.headers.get("x-mbx-used-weight-1m", 0)) > 5500:
                with rate_lock:  # лимит почти выбран: ждём новую минуту
                    next_slot = max(next_slot, (time.time() // 60 + 1) * 60)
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
    k = 2 / (period + 1)
    pw = (1 - k) ** np.arange(1, 501)
    out = np.empty_like(x)
    v = x[0]
    for i in range(0, len(x), 500):
        part = x[i:i + 500]
        p = pw[:len(part)]
        out[i:i + len(part)] = p * (v + k * np.cumsum(part / p))
        v = out[i + len(part) - 1]
    return out


# мин. тело к среднему, тело к свече, равенство тел, фитиль сверху, сделок, объём 3-й
STAGES = ["3 свечи + свип", "лесенка", "длинная тень", "качество свечей", "мин. стоп", "тренд"]
QUALITY = {"off": (0.0, 0.0, 0.0, 9.0, 0, 0.0),
           "normal": (0.5, 0.4, 0.25, 0.5, 30, 0.0),
           "strict": (0.8, 0.5, 0.4, 0.3, 100, 1.0)}


def prev_mean(x, period, shift):
    """Среднее period значений, заканчивающихся за shift свечей до текущей."""
    cs = np.concatenate(([0.0], np.cumsum(x, dtype=float)))
    out = np.full(len(x), np.nan)
    first = period + shift - 1
    if len(x) > first:
        hi = np.arange(first, len(x)) - shift + 1
        out[first:] = (cs[hi] - cs[hi - period]) / period
    return out


def signals(a, cfg, funnel=None, since=0):
    """Индексы третьей свечи для LONG и SHORT."""
    t, o, h, l, c, _, vol, trades = a
    n = len(t)
    res = []
    if n < 45:
        return res
    swept = ((l[2:] < np.minimum(l[1:-1], l[:-2])) & (c[2:] > o[2:])) | \
            ((h[2:] > np.maximum(h[1:-1], h[:-2])) & (c[2:] < o[2:]))
    if not swept.any():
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
        trend_ok = True
        if trend is not None:
            slope = np.zeros(n)
            slope[10:] = trend[10:] - trend[:-10]
            trend_ok = ((c[2:] - trend[2:]) * d > 0) & (slope[2:] * d > 0)
        steps = (col[:-2] & col[1:-1] & col[2:] & sweep, stairs, wick[2:] >= cfg["wick"] * b3,
                 base & (top[2:] <= k_top * b3),
                 np.abs(c[2:] - stop[2:]) / c[2:] * 100 >= max(cfg["min_stop"], 1e-9), trend_ok)
        m = t[2:] >= since
        for k, cond in enumerate(steps):
            m = m & cond  # сколько кандидатов осталось после каждого шага
            if funnel is not None:
                funnel[k] += int(m.sum())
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


def chart(*args):
    with plot_lock:
        return draw_chart(*args)


def draw_chart(sym, tf, a, i, side, entry, stop, tp):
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
        kb = [[btn(mark(c["coins"] == v, str(v)), f"s:coins:{v}") for v in (50, 100, 150, 200, 300)],
              [btn(mark(c["dir"] == v, t), f"s:dir:{v}") for v, t in
               (("long", "Только LONG"), ("short", "Только SHORT"), ("both", "Оба"))],
              [btn(mark(c["rr"] == v, f"1:{v}"), f"s:rr:{v}") for v in (1, 2, 3, 4, 5)],
              [btn(mark(c["wick"] == v, t), f"s:wick:{v}") for v, t in
               ((1.0, "Тень ≥1x"), (1.5, "≥1.5x"), (2.0, "≥2x"), (3.0, "≥3x"))],
              [btn(mark(c["min_stop"] == v, t), f"s:min_stop:{v}") for v, t in
               ((0.2, "Стоп ≥0.2%"), (0.5, "≥0.5%"), (1.0, "≥1%"))],
              [btn(mark(c["quality"] == v, t), f"s:quality:{v}") for v, t in
               (("off", "Фильтр: выкл"), ("normal", "Обычный"), ("strict", "Строгий"))],
              [btn(mark(c["ema"], "Фильтр тренда EMA50"), "t:ema")], BACK]
        return ("Настройки\nРяды: монеты / направление / тейк / длина тени к телу / "
                "минимальный стоп / качество свечей / тренд"), kb
    if name == "bt":
        kb = rows([btn(f"{d} дн.", f"bt:{d}") for d in BT_DAYS], 3)
        est = []
        for d in (3, 30, 180, 1000):
            n, mins = estimate(c, c["coins"], d)
            est.append(f"{d} дн.: ~{mins} мин" if mins else f"{d} дн.: большой объём (архив), долго")
        return (f"🧪 Бэктест по текущим настройкам\nТФ: {', '.join(c['tfs'])}\n"
                f"Монет: {c['coins']}\n" + "\n".join(est) +
                "\nПовторный запуск быстрее: история в памяти.\nВыбери период:"), kb + [BACK]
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
ARCHIVE = "https://data.binance.vision/data/spot"
CACHE_LIMIT = 6 * 1024 ** 3
bt_thread = None
bt_cache = {}  # (монета, тф) -> (с какого времени, времена, значения); живёт до перезапуска


def archive_get(url):
    """zip из архива Binance; None, если такого файла нет."""
    if not hasattr(http, "s"):
        http.s = requests.Session()
    for attempt in range(3):
        try:
            r = http.s.get(url, timeout=60)
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.content
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(2)


def parse_zip(blob):
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        data = z.read(z.namelist()[0])
    if data[:1].isalpha():  # строка заголовка
        data = data.split(b"\n", 1)[1]
    a = np.loadtxt(io.BytesIO(data), delimiter=",", usecols=(0, 1, 2, 3, 4, 6, 7, 8), ndmin=2).T
    for row in (0, 5):  # с 2025 года время в архиве в микросекундах
        a[row] = np.where(a[row] > 1e14, a[row] // 1000, a[row])
    return a


BULK_FROM = 8000  # с такого числа запросов месяцы берём из архива
req_pool = ThreadPoolExecutor(32)


def warmup(tf, cfg):
    return (200 if cfg["ema"] else 60) * TF[tf] * 1000


def request_count(tf, since):
    return int((time.time() * 1000 - since) // (TF[tf] * 1000 * 1000)) + 1


def api_range(sym, tf, since, until):
    """Куски по 1000 свечей запрашиваются одновременно, а не по очереди."""
    step = TF[tf] * 1000 * 1000
    def one(cur):
        return klines(sym, tf, 1000, start=cur, end=min(cur + step, until) - 1)
    rows_ = [r for part in req_pool.map(one, range(int(since), int(until), step)) for r in part]
    return arrays(rows_)


def months(since):
    """Полные месяцы до текущего, начиная с месяца since."""
    d = datetime.fromtimestamp(since / 1000, timezone.utc).date().replace(day=1)
    today = datetime.now(timezone.utc).date()
    while True:
        nxt = (d.replace(day=28) + timedelta(days=4)).replace(day=1)
        if nxt > today:
            return
        yield d, nxt
        d = nxt


def download(sym, tf, since, bulk):
    """Возвращает (файлы архива, данные из кэша, данные из API, число файлов)."""
    now = int(time.time() * 1000) + 1
    hit = bt_cache.get((sym, tf))
    if hit and hit[0] <= since:
        old = unpack(hit[1], hit[2], tf)
        return [], old, api_range(sym, tf, int(old[0][-1]) + 1, now), 0
    blobs, cur, extra = [], since, []
    if bulk and TF[tf] < 86400:
        found = list(months(since))
        urls = [f"{ARCHIVE}/monthly/klines/{sym}/{tf}/{sym}-{tf}-{d:%Y-%m}.zip" for d, _ in found]
        for (d, nxt), blob in zip(found, req_pool.map(archive_get, urls)):
            if blob:
                blobs.append(blob)
            elif (datetime.now(timezone.utc).date() - nxt).days < 10:  # ещё не выложен
                extra.append(api_range(sym, tf, ms(d), ms(nxt)))
            cur = ms(nxt)
    tail = np.concatenate(extra + [api_range(sym, tf, cur, now)], axis=1)
    return blobs, None, tail, len(blobs)


def ms(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp() * 1000)


def estimate(cfg, nsyms, days):
    """Запросы и минуты (по лимиту Binance) без учёта кэша."""
    n = nsyms * sum(request_count(tf, (time.time() - days * 86400) * 1000 - warmup(tf, cfg))
                    for tf in cfg["tfs"])
    minutes = n / 4500
    if n > BULK_FROM:
        return n, None
    return n, max(1, round(minutes + 0.4))


def pack(a):
    return a[0].astype(np.int64), a[[1, 2, 3, 4, 6, 7]].astype(np.float32)


def unpack(t, v, tf):
    v = v.astype(float)
    t = t.astype(float)
    return np.array([t, v[0], v[1], v[2], v[3], t + TF[tf] * 1000 - 1, v[4], v[5]])


def compute(job):
    """Отдельный процесс (ядро): разбор файлов, поиск сетапов и расчёт сделок."""
    sym, tf, blobs, old, tail, start, cfg = job
    parts = [parse_zip(b) for b in blobs] + ([old] if old is not None else []) + [tail]
    a = np.concatenate(parts, axis=1)
    if a.shape[1]:
        a = a[:, a[5] < time.time() * 1000]
        _, first = np.unique(a[0], return_index=True)
        a = a[:, first]
    if not a.shape[1]:
        return sym, tf, None, [], [0] * len(STAGES), 0
    t, v = pack(a)
    a = unpack(t, v, tf)
    funnel = [0] * len(STAGES)
    sig = signals(a, cfg, funnel, start)
    out, unclosed = [], 0
    for rr in range(1, 6):
        free = {"LONG": -1, "SHORT": -1}
        for i, side in sig:
            if i < free[side]:
                continue  # сделка по этой стороне ещё открыта
            entry, stop, tp = levels(a, i, side, rr)
            j, res = first_hit(a, i + 1, side, stop, tp)
            if res is None:
                free[side] = a.shape[1]
                unclosed += rr == cfg["rr"]
                continue
            free[side] = j
            risk = abs(entry - stop) / entry * 100
            r = (rr if res == "tp" else -1) - cfg["fee"] / risk
            out.append((rr, side, res == "tp", r, r * risk, float(a[5][j])))
    return sym, tf, (t, v), out, funnel, unclosed


def cache_put(key, since, t, v):
    bt_cache.pop(key, None)
    bt_cache[key] = (since, t, v)
    total = sum(x[1].nbytes + x[2].nbytes for x in bt_cache.values())
    while total > CACHE_LIMIT:
        x = bt_cache.pop(next(iter(bt_cache)))
        total -= x[1].nbytes + x[2].nbytes


def group(trades):
    n = len(trades)
    wins = sum(x["win"] for x in trades)
    return n, (wins / n * 100 if n else 0), sum(x["r"] for x in trades)


def equity_png(r, days):
    eq = np.concatenate(([0], np.cumsum(r)))
    x = np.arange(len(eq))
    with plot_lock:
        fig, ax = plt.subplots(figsize=(10, 4.5), dpi=130)
        ax.plot(x, eq, color="#4c9a74", lw=1.3)
        ax.fill_between(x, eq, 0, color="#c97b7b", alpha=0.22)
        ax.axhline(0, color="#bbbbbb", lw=1.2)
        ax.set_title(f"Бэктест: кривая капитала в R ({days} дн.)", loc="left")
        ax.set_xlabel("сделки")
        ax.set_ylabel("R")
        ax.spines[["top", "right"]].set_visible(False)
        buf = io.BytesIO()
        fig.savefig(buf, format="png", bbox_inches="tight")
        plt.close(fig)
    return buf.getvalue()


def report(days, cfg, nsyms, trades, took, calls, files, errors, waiting):
    main_ = sorted((x for x in trades if x["rr"] == cfg["rr"]), key=lambda x: x["time"])
    r = np.array([x["r"] for x in main_], dtype=float)
    n, wr, total = group(main_)
    wins = sum(x["win"] for x in main_)
    loss = -r[r < 0].sum()
    eq = np.concatenate(([0], np.cumsum(r)))
    dd = float((np.maximum.accumulate(eq) - eq).max())
    quality = dict(off="выкл", normal="обычный", strict="строгий")[cfg["quality"]]
    lines = ["🧪 <b>Бэктест «3 свечи»</b>",
             f"{days} дн. · топ-{nsyms} монет · TF {', '.join(cfg['tfs'])} · RR 1:{cfg['rr']} · "
             f"фильтр качества: {quality} · " + ("тренд EMA50 · " if cfg["ema"] else "") +
             f"комиссия {cfg['fee']:.2f}% круг", "",
             f"Сделок: <b>{n}</b> · ✅ {wins} · ❌ {n - wins} · ⚖️ 0",
             f"Winrate: <b>{wr:.1f}%</b> · Profit factor: "
             f"<b>{(r[r > 0].sum() / loss if loss else 0):.2f}</b>",
             f"Итого: <b>{total:+.1f}R</b> ({sum(x['pct'] for x in main_):+.1f}%) · "
             f"ср. {total / max(n, 1):+.2f}R/сделка",
             f"Макс. просадка: {dd:.1f}R · лучшая {max(r, default=0):+.1f}R · "
             f"худшая {min(r, default=0):+.1f}R"]
    sides = []
    for side in ("LONG", "SHORT"):
        k, w, s = group([x for x in main_ if x["side"] == side])
        sides.append(f"{side}: {k} (WR {w:.0f}%, {s:+.1f}R)")
    lines.append(" · ".join(sides))
    for tf in cfg["tfs"]:
        k, w, s = group([x for x in main_ if x["tf"] == tf])
        lines.append(f"• {tf}: {k} сд., WR {w:.0f}%, {s:+.1f}R")
    coins = {}
    for x in main_:
        coins[x["sym"][:-4]] = coins.get(x["sym"][:-4], 0) + x["r"]
    if coins:
        rank = sorted(coins.items(), key=lambda kv: kv[1], reverse=True)
        lines.append("🏆 " + ", ".join(f"{k} {v:+.1f}R" for k, v in rank[:3]))
        lines.append("📉 " + ", ".join(f"{k} {v:+.1f}R" for k, v in rank[-3:]))
    lines.append(f"⏱ Занял {took / 60:.1f} мин · запросов к Binance: {calls} "
                 f"({calls / max(took, 1):.1f}/с) · ядер: {os.cpu_count()}")
    if waiting:
        lines.append(f"Ещё открыты (не в статистике): {waiting}")
    if errors:
        lines.append(f"⚠️ Не загрузилось наборов: {errors}")
    lines += ["", "<i>Исторический результат не гарантирует будущий. SL проверяется раньше TP "
              "внутри свечи (консервативно).</i>"]
    return "\n".join(lines), equity_png(r, days)


def backtest(days, cfg):
    began, calls0 = time.time(), api_calls[0]
    syms = top_symbols(cfg["coins"])
    if not syms:
        send("Не удалось получить список монет, повтори через минуту.", [BACK])
        return
    start = int((time.time() - days * 86400) * 1000)
    jobs = [(s, tf) for tf in cfg["tfs"] for s in syms]
    bulk = estimate(cfg, len(syms), days)[0] > BULK_FROM
    msg = send(f"⏳ Бэктест запущен ({days} дн., топ-{len(syms)}): 0%")
    trades, errors, files, done, shown = [], 0, 0, 0, time.time()
    funnel, waiting = [0] * len(STAGES), 0
    cores = os.cpu_count() or 2
    queue, loading, working = iter(jobs), {}, {}
    ctx = multiprocessing.get_context("spawn")
    with ThreadPoolExecutor(24) as net, ProcessPoolExecutor(cores, mp_context=ctx) as cpu:
        while done < len(jobs):
            while len(loading) + len(working) < cores * 6:
                job = next(queue, None)
                if not job:
                    break
                sym, tf = job
                since = start - warmup(tf, cfg)
                loading[net.submit(download, sym, tf, since, bulk)] = (sym, tf, since)
            ready, _ = wait(list(loading) + list(working), return_when=FIRST_COMPLETED)
            for f in ready:
                if f in loading:
                    sym, tf, since = loading.pop(f)
                    try:
                        blobs, old, tail, count = f.result()
                        files += count
                        fut = cpu.submit(compute, (sym, tf, blobs, old, tail, start, cfg))
                        working[fut] = since
                    except Exception as e:
                        print("bt load", sym, tf, e)
                        errors += 1
                        done += 1
                else:
                    since = working.pop(f)
                    done += 1
                    try:
                        sym, tf, data, out, counts, unclosed = f.result()
                        funnel = [x + y for x, y in zip(funnel, counts)]
                        waiting += unclosed
                        if data:
                            cache_put((sym, tf), since, *data)
                        trades += [dict(zip(("rr", "side", "win", "r", "pct", "time"), x),
                                        sym=sym, tf=tf) for x in out]
                    except Exception as e:
                        print("bt calc", e)
                        errors += 1
            if msg and time.time() - shown > 8:
                shown = time.time()
                left = (shown - began) / max(done, 1) * (len(jobs) - done) / 60
                tg("editMessageText", chat_id=CHAT, message_id=msg["message_id"],
                   text=f"⏳ Бэктест: {done * 100 // len(jobs)}% ({done}/{len(jobs)}) · "
                        f"осталось примерно {left:.0f} мин")
    text, png = report(days, cfg, len(syms), trades, time.time() - began,
                       api_calls[0] - calls0, files, errors, waiting)
    tg("sendMessage", chat_id=CHAT, text=text, parse_mode="HTML",
       reply_markup={"inline_keyboard": [BACK]})
    if not tg("sendPhoto", files={"photo": ("equity.png", png)}, chat_id=CHAT,
              caption="Кривая капитала (R)"):
        send("⚠️ Не удалось отправить картинку с кривой, запусти бэктест ещё раз.")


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
            send(f"Ошибка бэктеста: {e}", [BACK])

    bt_thread = threading.Thread(target=run, daemon=True)
    bt_thread.start()


# ---------- главный цикл ----------
def main():
    global S
    if not TOKEN:
        raise SystemExit("Нет секрета TG_TOKEN")
    S = load_state()
    started, last_check = time.time(), 0
    while time.time() - started < RUN_SECONDS or (bt_thread and bt_thread.is_alive()):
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
