"""News Gappers: гэп 3%+ -> новость -> оценка -> закрытие 5м свечи выше PMH -> стоп под PMH -> 3R."""
import os, re, io, json, time, subprocess, traceback, threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo
import requests
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

NY = ZoneInfo("America/New_York"); TJ = ZoneInfo("Asia/Dushanbe")
TG = os.environ.get("TG_TOKEN", "").strip(); CHAT = os.environ.get("TG_CHAT_ID", "").strip()
H = {"APCA-API-KEY-ID": os.environ.get("ALPACA_KEY", ""), "APCA-API-SECRET-KEY": os.environ.get("ALPACA_SECRET", "")}
DATA, TRADE = "https://data.alpaca.markets", "https://paper-api.alpaca.markets"
GR = {"C": 0, "B": 1, "A": 2, "A+": 3}
OPTS = {  # ключ: (название, кнопка, варианты, по умолчанию)
    "gap": ("Мин. гэп", "Гэп: {}%", [3, 4, 5, 6, 8, 10, 15, 20], 3),
    "grades": ("Оценки новостей (можно несколько)", "Новости: {}", ["A+", "A", "B"], ["A+", "A", "B"]),
    "tf": ("Свеча пробоя (минут)", "Свеча: {}м", [1, 5], 1),
    "sl": ("Где стоп", "Стоп: {}", ["low", "pmh"], "low"),
    "body": ("Мин. тело свечи (% от цены)", "Тело: {}%+", [0, 0.3, 0.5, 1, 1.5, 2, 3], 0.5),
    "fill": ("Мин. доля тела в свече", "Полнота: {}%+", [0, 30, 50, 60, 70, 80], 50),
    "rr": ("Тейк (R)", "Тейк: {}R", [1, 1.5, 2, 2.5, 3, 4, 5], 3),
    "buf": ("Отступ стопа вниз", "Отступ: {}%", [0, 0.05, 0.1, 0.2, 0.3, 0.5, 0.75, 1, 1.5, 2], 0.1),
    "last": ("Вход до (Нью-Йорк)", "Вход до {}", ["09:45", "10:00", "10:30", "11:00", "11:30", "12:00", "13:00", "14:00", "15:00"], "11:00"),
    "price": ("Мин. цена $", "Цена: ${}+", [1, 2, 3, 5, 10, 20, 50], 2),
    "pmvol": ("Мин. объём премаркета", "Объём: {}", [10000, 50000, 100000, 250000, 500000, 1000000, 2000000], 50000),
    "risk": ("Риск на сделку $", "Риск: ${}", [5, 10, 20, 30, 40, 50, 100], 20),
    "slip": ("Проскальзывание (бэктест)", "Проскальз: {}%", [0, 0.05, 0.1, 0.2, 0.3, 0.5, 1], 0.05),
    "show": ("Графики сделок после бэктеста", "Графики: {}", [0, 10, 30, 50, 100, 100000], 100000),
    "on": ("Сигналы", "Сигналы: {}", [True, False], True),
}
DAYS = [3, 7, 14, 30, 60, 90, 180, 365, 730]
DEPOSIT = 2000

def load():
    try: s = json.load(open("state.json"))
    except (OSError, ValueError): s = {}
    s.setdefault("cfg", {})
    old = s["cfg"].pop("grade", None)  # настройка из прошлой версии
    if old: s["cfg"].setdefault("grades", {"B": ["A+", "A", "B"], "A": ["A+", "A"], "A+": ["A+"]}[old])
    for k, v in OPTS.items(): s["cfg"].setdefault(k, v[3])
    for k, d in (("trades", []), ("offset", 0), ("watch_day", "")): s.setdefault(k, d)
    return s

def save(s, push=False):
    json.dump(s, open("state.json", "w"), ensure_ascii=False, indent=1)
    if push and os.environ.get("GITHUB_ACTIONS"):
        subprocess.run("git add state.json && git commit -qm state && git pull -q --rebase && git push -q", shell=True)

CALLS = deque(); LOCK = threading.Lock()

def throttle():
    while True:
        with LOCK:
            now = time.time()
            while CALLS and now - CALLS[0] > 60: CALLS.popleft()
            if len(CALLS) < 190: CALLS.append(now); return
        time.sleep(0.5)

def api(url, **p):
    for i in range(6):
        throttle()
        r = requests.get(url, headers=H, params=p, timeout=30)
        if r.status_code == 429 or r.status_code >= 500: time.sleep(5 * (i + 1)); continue
        r.raise_for_status(); return r.json()
    raise RuntimeError("Alpaca не отвечает")

def bars(syms, tf, start, end, feed="sip"):
    if feed == "sip": end = min(end, datetime.now(NY) - timedelta(minutes=16))
    if end <= start or not syms: return {}
    def chunk(part):
        out, token = {}, None
        while True:
            p = dict(symbols=",".join(part), timeframe=tf, start=start.isoformat(), end=end.isoformat(),
                     feed=feed, limit=10000, adjustment="split")
            if token: p["page_token"] = token
            try: j = api(DATA + "/v2/stocks/bars", **p)
            except requests.HTTPError as e:
                if feed == "sip" and e.response.status_code == 403: return bars(part, tf, start, end, "iex")
                raise
            for s, b in (j.get("bars") or {}).items():
                out.setdefault(s, []).extend({**x, "t": datetime.fromisoformat(x["t"].replace("Z", "+00:00")).astimezone(NY)} for x in b)
            token = j.get("next_page_token")
            if not token: return out
    out = {}
    with ThreadPoolExecutor(8) as ex:
        for r in ex.map(chunk, [syms[i:i+100] for i in range(0, len(syms), 100)]): out.update(r)
    return out

def at(d, hm):
    h, m = map(int, hm.split(":")); return datetime(d.year, d.month, d.day, h, m, tzinfo=NY)

def calendar(a, b):
    return api(TRADE + "/v2/calendar", start=a.isoformat(), end=b.isoformat())

def universe():
    a = api(TRADE + "/v2/assets", status="active", asset_class="us_equity")
    return [x["symbol"] for x in a if x["tradable"] and x["exchange"] in ("NYSE", "NASDAQ", "AMEX") and x["symbol"].isalpha()]

# ---------- новости ----------
BAD = r"offering|downgrad|lawsuit|investigat|misses|cuts |lowers|bankrupt|delist|reverse split|dilut|halts trial|fails|reject|complete response letter|clinical hold"
GRADES = [("A+", r"fda (grants )?approv|to be acquired|to acquire .*(premium|per share)|merger agreement|buyout|takeover"),
          ("A", r"beats|raises .*(guidance|outlook)|record (revenue|results)|raises .*(forecast|sees )|(guidance|outlook) above|fda .*(fast track|priority review|designation)|awarded|contract|phase (2|3).*(positive|meets|met)|breakthrough"),
          ("B", r"upgrad|price target|partnership|partners with|teams up|earnings|results|guidance|sees (q[1-4]|fy)|fda|collaborat|agreement|launch|announces|clearance|buyback|repurchase")]

def grade_text(head, summary=""):
    if re.search(BAD, head.lower()): return "C"
    for g, rx in GRADES:
        if re.search(rx, (head + " " + summary).lower()): return g
    return "C"

def news(sym, start, end):
    j = api(DATA + "/v1beta1/news", symbols=sym, start=start.isoformat(), end=end.isoformat(), limit=15, sort="desc")
    best = None
    for n in j.get("news", []):
        if len(n.get("symbols", [])) > 3: continue  # обзоры "20 акций в движении" - не катализатор
        g = grade_text(n["headline"], n.get("summary", ""))
        if best is None or GR[g] > GR[best[0]]: best = (g, n["headline"], n.get("url", ""))
    return best

# ---------- стратегия (одна и та же для сигналов и бэктеста) ----------
def premarket(pm, prev_close, c):
    if not pm or not prev_close: return None
    gap = (pm[-1]["c"] / prev_close - 1) * 100
    vol = sum(b["v"] for b in pm)
    if gap < c["gap"] or vol < c["pmvol"] or pm[-1]["c"] < c["price"]: return None
    return {"pmh": max(b["h"] for b in pm), "gap": gap, "vol": vol}

def full_candle(b, c):
    """Зелёная свеча с заметным телом, а не чёрточка с тенями."""
    body = b["c"] - b["o"]; size = b["h"] - b["l"]
    return body > 0 and body / b["o"] * 100 >= c["body"] and body / size * 100 >= c["fill"]

def entry_signal(reg, pmh, c, day):
    """Первая ЗАКРЫТАЯ свеча (1м или 5м) регулярной сессии с close > PMH."""
    step = timedelta(minutes=c["tf"])
    for i, b in enumerate(reg):
        if b["t"] + step > at(day, c["last"]): break
        if b["c"] > pmh and full_candle(b, c):
            stop = (b["l"] if c["sl"] == "low" else pmh) * (1 - c["buf"] / 100)
            if stop >= b["c"]: return None
            return {"i": i, "entry": b["c"], "stop": stop, "tp": b["c"] + c["rr"] * (b["c"] - stop),
                    "time": b["t"] + step}

def result(after, e, stop, tp, closed):
    """(R, причина) или None. Если стоп и тейк в одной свече, считаем стоп."""
    risk = e - stop
    for b in after:
        if b["l"] <= stop: return (min(b["o"], stop) - e) / risk, "стоп"
        if b["h"] >= tp: return (tp - e) / risk, "тейк"
    if closed and after: return (after[-1]["c"] - e) / risk, "закрытие дня"

# ---------- телеграм ----------
def tg(method, files=None, **p):
    try: return requests.post(f"https://api.telegram.org/bot{TG}/{method}", data=p, files=files, timeout=60).json()
    except requests.RequestException: return {}

def say(text, kb=None):
    p = dict(chat_id=CHAT, text=text[:4000], disable_web_page_preview=True)
    if kb: p["reply_markup"] = json.dumps({"inline_keyboard": kb})
    tg("sendMessage", **p)

PLT = threading.Lock(); STOP = threading.Event()

def chart(sym, data, pmh, sig, tf, day=""):
    PLT.acquire()
    try: return draw(sym, data, pmh, sig, tf, day)
    finally: PLT.release()

def draw(sym, data, pmh, sig, tf, day):
    fig, ax = plt.subplots(figsize=(10, 5))
    for x, b in enumerate(data):
        col = "g" if b["c"] >= b["o"] else "r"
        ax.vlines(x, b["l"], b["h"], color=col, lw=1)
        ax.bar(x, abs(b["c"] - b["o"]) or 0.001, bottom=min(b["o"], b["c"]), color=col, width=0.7)
        if b["t"] + timedelta(minutes=tf) == sig["time"]: ax.annotate("ВХОД", (x, b["l"]), (x, b["l"] * 0.985), ha="center", arrowprops={"arrowstyle": "->"})
    for v, n, col in ((pmh, "PMH", "blue"), (sig["entry"], "Entry", "black"), (sig["stop"], "SL", "red"), (sig["tp"], "TP", "green")):
        ax.axhline(v, color=col, ls="--", lw=1); ax.text(len(data), v, f" {n} {v:.2f}", color=col, va="center")
    ticks = range(0, len(data), max(1, len(data) // 8)); ax.set_xticks(ticks); ax.set_xticklabels([data[i]["t"].strftime("%H:%M") for i in ticks])
    ax.set_title(f"{sym} {tf}m {day} (время Нью-Йорка)"); buf = io.BytesIO(); fig.tight_layout(); fig.savefig(buf, format="png", dpi=110); plt.close(fig)
    return buf.getvalue()

def stats_text(rs, title):
    if not rs: return title + ": сделок нет"
    win = sum(r for r in rs if r > 0); loss = -sum(r for r in rs if r < 0)
    eq = peak = dd = 0
    for r in rs: eq += r; peak = max(peak, eq); dd = max(dd, peak - eq)
    pf = f"{win/loss:.2f}" if loss else "-"
    return (f"{title}\nСделок: {len(rs)}\nПрибыльных: {sum(r>0 for r in rs)/len(rs)*100:.0f}%\nИтого: {sum(rs):+.1f}R\n"
            f"Средняя: {sum(rs)/len(rs):+.2f}R\nProfit factor: {pf}\nМакс. просадка: {dd:.1f}R")

CACHE = {"day": None, "days": 0, "cand": {}, "m5": {}, "m1": {}, "news": {}}
BT = threading.Lock()

def candidates(cal, today, days):
    """Дни с гэпом по всему рынку. Считается один раз, потом берётся из памяти."""
    if CACHE["day"] != today: CACHE.update(day=today, days=0, cand={}, m5={}, m1={}, news={})
    if CACHE["days"] >= days: return CACHE["cand"]
    syms = universe(); cand = {}
    start = at(date.fromisoformat(cal[0]["date"]), "0:00")
    for i in range(0, len(syms), 800):  # порциями, чтобы не держать всё в памяти
        for sym, b in bars(syms[i:i+800], "1Day", start, at(today, "0:00")).items():
            for p, d in zip(b, b[1:]):
                gap = (d["o"] / p["c"] - 1) * 100
                if gap >= 3 and d["o"] >= 1 and p["v"] >= 100000:
                    cand.setdefault(d["t"].date().isoformat(), []).append((gap, sym, p["c"], d["o"]))
    CACHE.update(days=days, cand=cand)
    return cand

def day_news(day, syms, start, end):
    need = [x for x in syms if (x, day) not in CACHE["news"]]
    if not need: return
    found = {x: [] for x in need}; token = None
    while True:
        p = dict(symbols=",".join(need), start=start.isoformat(), end=end.isoformat(), limit=50, sort="desc")
        if token: p["page_token"] = token
        j = api(DATA + "/v1beta1/news", **p)
        for n in j.get("news", []):
            if len(n.get("symbols", [])) > 3: continue
            t = datetime.fromisoformat(n["created_at"].replace("Z", "+00:00"))
            for x in n["symbols"]:
                if x in found: found[x].append((t, grade_text(n["headline"], n.get("summary", "")), n["headline"]))
        token = j.get("next_page_token")
        if not token: break
    for x in need: CACHE["news"][(x, day)] = found[x]

def test_day(x, nstart, cand, c):
    day = x["date"]; d = date.fromisoformat(day); op, close = at(d, x["open"]), at(d, x["close"])
    top = sorted((t for t in cand.get(day, []) if t[0] >= c["gap"] and t[3] >= c["price"]), reverse=True)[:40]
    need = [t[1] for t in top if (t[1], day) not in CACHE["m5"]]
    got = bars(need, "5Min", at(d, "4:00"), close)
    for sym in need: CACHE["m5"][(sym, day)] = got.get(sym, [])
    passed = []
    for _, sym, pc, _ in top:
        info = premarket([y for y in CACHE["m5"][(sym, day)] if y["t"] < op], pc, c)
        if info: passed.append((sym, info))
    if c["tf"] == 1:  # минутки нужны только акциям, прошедшим фильтр премаркета
        need = [x for x, _ in passed if (x, day) not in CACHE["m1"]]
        got = bars(need, "1Min", op, close)
        for sym in need: CACHE["m1"][(sym, day)] = got.get(sym, [])
    sigs = []
    for sym, info in passed:
        src = CACHE["m1" if c["tf"] == 1 else "m5"][(sym, day)]
        reg = [y for y in src if op <= y["t"] < close]
        sig = entry_signal(reg, info["pmh"], c, d)
        if sig: sigs.append((sym, sig, reg, info))
    day_news(day, [z[0] for z in sigs], nstart, close)
    out = []
    for sym, sig, reg, info in sigs:
        seen = [(g, h) for t, g, h in CACHE["news"][(sym, day)] if t <= sig["time"]][:15]
        g, head = max(seen, key=lambda z: GR[z[0]]) if seen else (None, "")
        if g not in c["grades"]: continue
        e = sig["entry"] * (1 + c["slip"] / 100)
        res = result(reg[sig["i"] + 1:], e, sig["stop"], e + c["rr"] * (e - sig["stop"]), True)
        if not res: continue
        i = sig["i"]; tp = e + c["rr"] * (e - sig["stop"])
        j = next((k for k in range(i + 1, len(reg)) if reg[k]["l"] <= sig["stop"] or reg[k]["h"] >= tp), len(reg) - 1)
        out.append((day, sym, g, res[0], {"why": res[1], "head": head, "gap": info["gap"], "pmh": info["pmh"], "bar": reg[i],
                    "sig": {**sig, "entry": e, "tp": tp}, "data": reg[max(0, i - 30):j + 8], "out": reg[j]["t"]}))
    return out

def backtest(c, days):
    began = time.time()
    try:
        today = datetime.now(NY).date()
        msg = tg("sendMessage", chat_id=CHAT, text=f"Бэктест {days} дн.: загружаю рынок...").get("result", {}).get("message_id")
        def progress(t): tg("editMessageText", chat_id=CHAT, message_id=msg, text=t)
        cal = calendar(today - timedelta(days=days + 10), today - timedelta(days=1))
        first = (today - timedelta(days=days)).isoformat()
        jobs = [(x, at(date.fromisoformat(p["date"]), p["close"])) for p, x in zip(cal, cal[1:]) if x["date"] >= first]
        cand = candidates(cal, today, days)
        trades = []; shown = time.time()
        with ThreadPoolExecutor(6) as ex:
            for n, r in enumerate(ex.map(lambda j: test_day(j[0], j[1], cand, c), jobs), 1):
                trades += r
                if time.time() - shown > 5: progress(f"Бэктест {days} дн.: {n}/{len(jobs)} дней"); shown = time.time()
        progress(f"Бэктест {days} дн. готов за {int(time.time() - began)} сек.")
        say(stats_text([t[3] for t in trades], f"Бэктест {days} дн. (топ-40 гэпов в день)") +
            f"\n\nГэп {c['gap']}% | новости {','.join(c['grades'])} | свеча {c['tf']}м | стоп {label('sl', c['sl'])} | отступ {c['buf']}% | тело {c['body']}%+ | полнота {c['fill']}%+ | тейк {c['rr']}R\n"
            f"Вход до {c['last']} | цена ${c['price']}+ | объём {c['pmvol']} | проскальзывание {c['slip']}%")
        if trades:
            csv = "date,symbol,grade,R\n" + "".join(f"{a},{b},{g},{r:.2f}\n" for a, b, g, r, _ in trades)
            tg("sendDocument", chat_id=CHAT, files={"document": (f"backtest_{days}.csv", csv)})
            send_trades(trades, c)
    except Exception as e:
        traceback.print_exc(); say(f"Ошибка бэктеста: {str(e)[:300]}")
    finally: BT.release()

def send_trades(trades, c):
    part = trades[-c["show"]:] if c["show"] else []
    if not part: return
    STOP.clear()
    say(f"Отправляю сделки: {len(part)}", [[btn("⏹ Остановить", "stop")]])
    for n, (day, sym, g, r, x) in enumerate(part, 1):
        if STOP.is_set(): say("Отправка остановлена."); return
        sig, b = x["sig"], x["bar"]
        body = (b["c"] - b["o"]) / b["o"] * 100
        text = (f"{n}/{len(part)} | {sym} LONG | {day}\n{'✅' if r > 0 else '❌'} {r:+.2f}R ({x['why']}, {x['out']:%H:%M})\n\n"
                f"Вход {sig['entry']:.2f} в {sig['time']:%H:%M}\nСтоп {sig['stop']:.2f}\nТейк {sig['tp']:.2f} ({c['rr']}R)\n"
                f"Риск на акцию: {sig['entry'] - sig['stop']:.2f}\n\nПочему вход: гэп +{x['gap']:.1f}%, новость {g}, "
                f"свеча {c['tf']}м (тело {body:.1f}%) закрылась выше PMH {x['pmh']:.2f}.\nНовость: {x['head'][:300]}")
        png = chart(sym, x["data"], x["pmh"], sig, c["tf"], day)
        for _ in range(3):
            res = tg("sendPhoto", chat_id=CHAT, caption=text[:1024], files={"photo": ("c.png", png)})
            if res.get("ok"): break
            time.sleep(res.get("parameters", {}).get("retry_after", 5))
        time.sleep(3)  # лимит Telegram на сообщения
    say("Все сделки отправлены.")

def start_backtest(s, days):
    if not BT.acquire(blocking=False): say("Бэктест уже идёт, дождись результата."); return
    threading.Thread(target=backtest, args=(json.loads(json.dumps(s["cfg"])), days), daemon=True).start()

# ---------- меню (всегда одно сообщение) ----------
def label(k, v):
    if k == "show": return "все" if v == 100000 else v or "нет"
    if k == "sl": return "за свечу" if v == "low" else "под PMH"
    if k == "grades": return ",".join(v)
    if k == "on": return "ВКЛ" if v else "ПАУЗА"
    if k == "pmvol": return f"{v//1000000}М" if v >= 1000000 else f"{v//1000}к"
    return v

def grid(buttons, n=2): return [buttons[i:i+n] for i in range(0, len(buttons), n)]

def btn(text, data): return {"text": text, "callback_data": data}

def view(s, page):
    c = s["cfg"]
    if page == "bt":
        return "Бэктест: за сколько дней?", grid([btn(f"{d} дн.", f"b:{d}") for d in DAYS]) + [[btn("« Назад", "m")]]
    if page in OPTS:
        name, _, vals, _ = OPTS[page]; cur = c[page]
        on = lambda v: v in cur if page == "grades" else v == cur
        kb = grid([btn(("✅ " if on(v) else "") + str(label(page, [v] if page == "grades" else v)), f"s:{page}:{i}") for i, v in enumerate(vals)])
        return name + ":", kb + [[btn("« Назад", "m")]]
    kb = grid([btn(t.format(label(k, c[k])), f"o:{k}") for k, (_, t, _, _) in OPTS.items()])
    return "Настройки:", kb + [[btn("📊 Бэктест", "o:bt"), btn("📈 Статистика", "st")]]

def menu(s, page="m", mid=None):
    text, kb = view(s, page)
    p = dict(chat_id=CHAT, text=text, reply_markup=json.dumps({"inline_keyboard": kb}))
    if mid: tg("editMessageText", message_id=mid, **p)
    else: tg("sendMessage", **p)


def commands(s, wait=20):
    j = tg("getUpdates", offset=s["offset"], timeout=wait)
    if not j.get("ok"): time.sleep(5)
    for u in j.get("result", []):
        s["offset"] = u["update_id"] + 1
        cb = u.get("callback_query"); m = (cb or {}).get("message") or u.get("message") or {}
        if str(m.get("chat", {}).get("id")) != CHAT:
            if m: tg("sendMessage", chat_id=m["chat"]["id"], text=f"Твой chat id: {m['chat']['id']}. Впиши это число в секрет TG_CHAT_ID и перезапусти бота.")
            continue
        if cb:
            tg("answerCallbackQuery", callback_query_id=cb["id"])
            a = cb["data"].split(":"); mid = m["message_id"]
            if a[0] == "o": menu(s, a[1], mid)
            elif a[0] == "s" and a[1] in OPTS:
                k = a[1]; v = OPTS[k][2][int(a[2])]
                if k == "grades":
                    new = [g for g in OPTS[k][2] if (g in s["cfg"][k]) != (g == v)]
                    if new: s["cfg"][k] = new  # хотя бы одна оценка должна остаться
                    menu(s, k, mid)
                else:
                    s["cfg"][k] = v; menu(s, "m", mid)
                save(s, True)
            elif a[0] == "b":
                menu(s, "m", mid); save(s, True); start_backtest(s, int(a[1]))
            elif a[0] == "st": show_stats(s)
            elif a[0] == "stop": STOP.set()
            else: menu(s, "m", mid)
            continue
        t = m.get("text", "").split()
        save(s, True)  # чтобы команда не выполнилась повторно после сбоя
        if not t: continue
        if t[0] in ("/start", "/settings", "/menu"): menu(s)
        elif t[0] == "/stats": show_stats(s)
        elif t[0] == "/stop": STOP.set()
        elif t[0] == "/backtest":
            if len(t) > 1 and t[1].isdigit(): start_backtest(s, max(3, min(730, int(t[1]))))
            else: menu(s, "bt")

def show_stats(s):
    opened = [x["sym"] for x in s["trades"] if x["r"] is None]
    say(stats_text([x["r"] for x in s["trades"] if x["r"] is not None], "Статистика сигналов") + f"\nОткрытые: {', '.join(opened) or 'нет'}")

# ---------- живой сканер ----------
def gappers(s, day, nstart):
    """Скан всего рынка по задержанным SIP-данным, затем точный премаркет."""
    c = s["cfg"]; syms = universe(); pre = []
    for i in range(0, len(syms), 200):
        snap = api(DATA + "/v2/stocks/snapshots", symbols=",".join(syms[i:i+200]), feed="delayed_sip")
        for sym, v in snap.items():
            tr, db, pb = (v or {}).get("latestTrade"), (v or {}).get("dailyBar"), (v or {}).get("prevDailyBar")
            if not (tr and db and pb): continue
            prev = pb["c"] if db["t"][:10] >= day.isoformat() else db["c"]
            if tr["t"][:10] == day.isoformat() and tr["p"] >= c["price"] and (tr["p"] / prev - 1) * 100 >= c["gap"] * 0.7:
                pre.append((tr["p"] / prev - 1, sym))
    top = [x[1] for x in sorted(pre, reverse=True)[:80]]
    pm = bars(top, "5Min", at(day, "4:00"), at(day, "9:29"))
    now = datetime.now(NY)
    if now < at(day, "9:46"):  # свежие минуты премаркета, которых ещё нет в задержанных SIP-данных
        for sym, b in bars(top, "5Min", now - timedelta(minutes=20), at(day, "9:29"), "iex").items():
            have = {x["t"] for x in pm.get(sym, [])}
            pm[sym] = sorted(pm.get(sym, []) + [x for x in b if x["t"] not in have], key=lambda x: x["t"])
    dl = bars(top, "1Day", at(day - timedelta(days=10), "0:00"), at(day, "0:00"))
    out = {}
    for sym in top:
        if not dl.get(sym): continue
        info = premarket(pm.get(sym), dl[sym][-1]["c"], c)
        if not info: continue
        nw = news(sym, nstart, datetime.now(NY))
        if nw and nw[0] in c["grades"]: out[sym] = {**info, "grade": nw[0], "head": nw[1], "url": nw[2]}
    return out

def scan(s, day, op, close, watch):
    c = s["cfg"]; now = datetime.now(NY)
    open_tr = [t for t in s["trades"] if t["r"] is None]
    syms = list({*watch, *(t["sym"] for t in open_tr if t["day"] == day.isoformat())})
    if not syms: return
    step = timedelta(minutes=c["tf"])
    data = bars(syms, f"{c['tf']}Min", op, now, "iex")
    closed = {k: [b for b in v if b["t"] + step <= min(now, close)] for k, v in data.items()}
    for t in open_tr:
        if t["day"] != day.isoformat(): continue
        after = [b for b in closed.get(t["sym"], []) if b["t"] >= datetime.fromisoformat(t["time"])]
        res = result(after, t["entry"], t["stop"], t["tp"], now >= close + timedelta(minutes=5))
        if res:
            t["r"] = res[0]; say(f"{t['sym']}: {res[1]}, {res[0]:+.2f}R"); save(s, True)
    if not c["on"]: return
    done = {t["sym"] for t in s["trades"] if t["day"] == day.isoformat()}
    for sym, w in watch.items():
        if sym in done: continue
        sig = entry_signal(closed.get(sym, []), w["pmh"], c, day)
        if not sig or now - sig["time"] > timedelta(minutes=3 if c["tf"] == 1 else 7): continue  # старый пробой не шлём
        qty = int(min(c["risk"] / (sig["entry"] - sig["stop"]), DEPOSIT / sig["entry"]))
        text = (f"LONG {sym} | новость {w['grade']}\nГэп: +{w['gap']:.1f}% | PMH {w['pmh']:.2f}\n"
                f"Вход {sig['entry']:.2f}\nСтоп {sig['stop']:.2f}\nТейк {sig['tp']:.2f} ({c['rr']}R)\n"
                f"Размер: {qty} акц. (депозит ${DEPOSIT})\nСвеча {c['tf']}м закрылась выше хая премаркета.\n"
                f"Новость: {w['head']}\n{w['url']}")
        say(text)
        tg("sendPhoto", chat_id=CHAT, files={"photo": ("c.png", chart(sym, closed[sym], w["pmh"], sig, c["tf"]))})
        s["trades"].append({"sym": sym, "day": day.isoformat(), "time": sig["time"].isoformat(), "entry": sig["entry"],
                            "stop": sig["stop"], "tp": sig["tp"], "r": None}); save(s, True)

def check():
    """Проверка Telegram при запуске: результат виден в логе GitHub."""
    log = lambda *a: print(*a, flush=True)
    me = tg("getMe"); log("ТОКЕН:", "OK @" + me["result"]["username"] if me.get("ok") else "НЕВЕРНЫЙ TG_TOKEN")
    tg("deleteWebhook")
    tg("setMyCommands", commands=json.dumps([{"command": "start", "description": "Настройки"},
        {"command": "stats", "description": "Статистика"}, {"command": "backtest", "description": "Бэктест за 30 дней"}]))
    log("CHAT_ID задан:", bool(CHAT))
    if CHAT:
        r = tg("sendMessage", chat_id=CHAT, text="Бот запущен. Напиши /start")
        log("СООБЩЕНИЕ:", "OK" if r.get("ok") else r.get("description"))
    u = tg("getUpdates", timeout=0)
    log("КОМАНДЫ:", "OK" if u.get("ok") else u.get("description"))

def main():
    check()
    s = load(); start = time.time(); watch = {}; day = None; sess = None; last = built = 0
    while time.time() - start < 5.6 * 3600:
        try:
            commands(s, 5)
            now = datetime.now(NY)
            if day != now.date():
                cal = calendar(now.date() - timedelta(days=10), now.date())
                day = now.date(); watch = {}; built = 0
                sess = None
                if cal and cal[-1]["date"] == day.isoformat() and len(cal) > 1:
                    sess = (at(day, cal[-1]["open"]), at(day, cal[-1]["close"]),
                            at(date.fromisoformat(cal[-2]["date"]), cal[-2]["close"]))
                for t in s["trades"]:  # сделки прошлых дней, не закрытые из-за перерыва
                    if t["r"] is None and t["day"] < day.isoformat():
                        d = date.fromisoformat(t["day"]); a = datetime.fromisoformat(t["time"])
                        res = result(bars([t["sym"]], "1Min", a, at(d, "15:59")).get(t["sym"], []), t["entry"], t["stop"], t["tp"], True)
                        if res: t["r"] = res[0]
            if not sess: continue
            op, close, nstart = sess
            # первый список до открытия, уточнение в 9:46 по полным SIP; пересканируем после изменения настроек
            key = json.dumps(s["cfg"], sort_keys=True) + str(now >= op + timedelta(minutes=16))
            if op - timedelta(minutes=10) <= now < at(day, s["cfg"]["last"]) and now < close and built != key:
                watch = gappers(s, day, nstart); built = key
                if s["watch_day"] != day.isoformat():
                    s["watch_day"] = day.isoformat(); save(s, True)
                    say("Акции в игре:\n" + ("\n".join(f"{k} +{v['gap']:.1f}% [{v['grade']}] PMH {v['pmh']:.2f}: {v['head'][:80]}" for k, v in watch.items()) or "нет подходящих"))
            if op <= now <= close + timedelta(minutes=10) and time.time() - last > 15:
                last = time.time(); scan(s, day, op, close, watch)
        except Exception as e:
            traceback.print_exc()
            msg = str(e).replace(TG or "-", "***")
            say(f"Ошибка: {msg[:300]}"); time.sleep(60)
    save(s, True)

if __name__ == "__main__": main()
