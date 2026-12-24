"""News Gappers: гэп 3%+ -> новость -> оценка -> закрытие 5м свечи выше PMH -> стоп под PMH -> 3R."""
import os, re, io, json, time, subprocess, traceback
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
OPTS = {  # настройки: кнопка переключает значения по кругу
    "gap": ("Мин. гэп %", [3, 4, 5, 8, 10]),
    "grade": ("Мин. оценка новости", ["B", "A", "A+"]),
    "rr": ("Тейк (R)", [3, 2, 4, 5, 1.5]),
    "buf": ("Стоп ниже PMH %", [0.1, 0.05, 0.2, 0.5]),
    "last": ("Вход до (Нью-Йорк)", ["11:00", "10:00", "10:30", "12:00", "15:00"]),
    "price": ("Мин. цена $", [2, 5, 10, 20, 1]),
    "pmvol": ("Мин. объём премаркета", [50000, 100000, 500000, 10000]),
    "risk": ("Риск на сделку $", [20, 10, 40, 100]),
    "slip": ("Проскальзывание % (бэктест)", [0.05, 0, 0.1, 0.3]),
    "on": ("Сигналы", [True, False]),
}
DEPOSIT = 2000

def load():
    try: s = json.load(open("state.json"))
    except (OSError, ValueError): s = {}
    s.setdefault("cfg", {})
    for k, (_, v) in OPTS.items(): s["cfg"].setdefault(k, v[0])
    for k, d in (("trades", []), ("offset", 0), ("watch_day", "")): s.setdefault(k, d)
    return s

def save(s, push=False):
    json.dump(s, open("state.json", "w"), ensure_ascii=False, indent=1)
    if push and os.environ.get("GITHUB_ACTIONS"):
        subprocess.run("git add state.json && git commit -qm state && git pull -q --rebase && git push -q", shell=True)

def api(url, **p):
    for i in range(5):
        r = requests.get(url, headers=H, params=p, timeout=30)
        if r.status_code == 429 or r.status_code >= 500: time.sleep(5 * (i + 1)); continue
        r.raise_for_status(); time.sleep(0.31); return r.json()
    raise RuntimeError("Alpaca не отвечает")

def bars(syms, tf, start, end, feed="sip"):
    if feed == "sip": end = min(end, datetime.now(NY) - timedelta(minutes=16))
    out = {}
    if end <= start: return out
    for i in range(0, len(syms), 100):
        token = None
        while True:
            p = dict(symbols=",".join(syms[i:i+100]), timeframe=tf, start=start.isoformat(), end=end.isoformat(),
                     feed=feed, limit=10000, adjustment="split")
            if token: p["page_token"] = token
            try: j = api(DATA + "/v2/stocks/bars", **p)
            except requests.HTTPError as e:
                if feed == "sip" and e.response.status_code == 403: return bars(syms, tf, start, end, "iex")
                raise
            for s, b in (j.get("bars") or {}).items():
                out.setdefault(s, []).extend({**x, "t": datetime.fromisoformat(x["t"].replace("Z", "+00:00")).astimezone(NY)} for x in b)
            token = j.get("next_page_token")
            if not token: break
    return out

def at(d, hm):
    h, m = map(int, hm.split(":")); return datetime(d.year, d.month, d.day, h, m, tzinfo=NY)

def calendar(a, b):
    return api(TRADE + "/v2/calendar", start=a.isoformat(), end=b.isoformat())

def universe():
    a = api(TRADE + "/v2/assets", status="active", asset_class="us_equity")
    return [x["symbol"] for x in a if x["tradable"] and x["exchange"] in ("NYSE", "NASDAQ", "AMEX") and x["symbol"].isalpha()]

# ---------- новости ----------
BAD = r"offering|downgrad|lawsuit|investigat|misses|cuts |lowers|bankrupt|delist|reverse split|dilut|halts trial|fails"
GRADES = [("A+", r"fda (grants )?approv|to be acquired|to acquire .*(premium|per share)|merger agreement|buyout|takeover"),
          ("A", r"beats|raises .*(guidance|outlook)|record (revenue|results)|awarded|contract|phase (2|3).*(positive|meets|met)|breakthrough"),
          ("B", r"upgrad|price target|partnership|collaborat|agreement|launch|announces|clearance|buyback|repurchase")]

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

def entry_signal(reg, pmh, c, day):
    """Первая ЗАКРЫТАЯ 5м свеча регулярной сессии с close > PMH."""
    for i, b in enumerate(reg):
        if b["t"] + timedelta(minutes=5) > at(day, c["last"]): break
        if b["c"] > pmh:
            stop = pmh * (1 - c["buf"] / 100)
            return {"i": i, "entry": b["c"], "stop": stop, "tp": b["c"] + c["rr"] * (b["c"] - stop),
                    "time": b["t"] + timedelta(minutes=5)}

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

def chart(sym, data, pmh, sig):
    fig, ax = plt.subplots(figsize=(10, 5))
    for x, b in enumerate(data):
        col = "g" if b["c"] >= b["o"] else "r"
        ax.vlines(x, b["l"], b["h"], color=col, lw=1)
        ax.bar(x, abs(b["c"] - b["o"]) or 0.001, bottom=min(b["o"], b["c"]), color=col, width=0.7)
        if b["t"] + timedelta(minutes=5) == sig["time"]: ax.annotate("ВХОД", (x, b["l"]), (x, b["l"] * 0.985), ha="center", arrowprops={"arrowstyle": "->"})
    for v, n, col in ((pmh, "PMH", "blue"), (sig["entry"], "Entry", "black"), (sig["stop"], "SL", "red"), (sig["tp"], "TP", "green")):
        ax.axhline(v, color=col, ls="--", lw=1); ax.text(len(data), v, f" {n} {v:.2f}", color=col, va="center")
    ax.set_xticks(range(0, len(data), 12)); ax.set_xticklabels([data[i]["t"].strftime("%H:%M") for i in range(0, len(data), 12)])
    ax.set_title(f"{sym} 5m (время Нью-Йорка)"); buf = io.BytesIO(); fig.tight_layout(); fig.savefig(buf, format="png", dpi=110); plt.close(fig)
    return buf.getvalue()

def menu(s):
    c = s["cfg"]
    kb = [[{"text": f"{n}: {('ВКЛ' if c[k] else 'ПАУЗА') if k == 'on' else c[k]}", "callback_data": k}] for k, (n, _) in OPTS.items()]
    say("Настройки (нажимай, чтобы менять):\n/stats - статистика\n/backtest 30 - бэктест (дней, до 90)", kb)

def stats_text(rs, title):
    if not rs: return title + ": сделок нет"
    win = sum(r for r in rs if r > 0); loss = -sum(r for r in rs if r < 0)
    eq = peak = dd = 0
    for r in rs: eq += r; peak = max(peak, eq); dd = max(dd, peak - eq)
    pf = f"{win/loss:.2f}" if loss else "-"
    return (f"{title}\nСделок: {len(rs)}\nПрибыльных: {sum(r>0 for r in rs)/len(rs)*100:.0f}%\nИтого: {sum(rs):+.1f}R\n"
            f"Средняя: {sum(rs)/len(rs):+.2f}R\nProfit factor: {pf}\nМакс. просадка: {dd:.1f}R")

def backtest(s, days):
    c = s["cfg"]; today = datetime.now(NY).date()
    cal = calendar(today - timedelta(days=days + 10), today - timedelta(days=1))
    test = [x for x in cal if date.fromisoformat(x["date"]) >= today - timedelta(days=days)]
    say(f"Бэктест за {days} дн. запущен. Это может занять 10-30 минут.")
    daily = bars(universe(), "1Day", at(date.fromisoformat(cal[0]["date"]), "0:00"), at(today, "0:00"))
    cand = {}
    for sym, b in daily.items():
        for p, d in zip(b, b[1:]):
            gap = (d["o"] / p["c"] - 1) * 100
            if gap >= c["gap"] and d["o"] >= c["price"] and p["v"] >= 100000:
                cand.setdefault(d["t"].date().isoformat(), []).append((gap, sym, p["c"]))
    trades = []
    for n, x in enumerate(test):
        d = date.fromisoformat(x["date"]); close = at(d, x["close"])
        prev = [y for y in cal if y["date"] < x["date"]]
        if not prev: continue
        nstart = at(date.fromisoformat(prev[-1]["date"]), prev[-1]["close"])
        top = sorted(cand.get(x["date"], []), reverse=True)[:40]
        all5 = bars([t[1] for t in top], "5Min", at(d, "4:00"), close)
        for _, sym, pc in top:
            b = all5.get(sym, []); op = at(d, x["open"])
            info = premarket([y for y in b if y["t"] < op], pc, c)
            if not info: continue
            reg = [y for y in b if op <= y["t"] < close]
            sig = entry_signal(reg, info["pmh"], c, d)
            if not sig: continue
            nw = news(sym, nstart, sig["time"])
            if not nw or GR[nw[0]] < GR[c["grade"]]: continue
            e = sig["entry"] * (1 + c["slip"] / 100)
            res = result(reg[sig["i"] + 1:], e, sig["stop"], e + c["rr"] * (e - sig["stop"]), True)
            if res: trades.append((x["date"], sym, nw[0], res[0]))
        if n % 5 == 4: say(f"Бэктест: {n+1}/{len(test)} дней")
    say(stats_text([t[3] for t in trades], f"Бэктест {days} дн. (топ-40 гэпов в день)"))
    if trades:
        csv = "date,symbol,grade,R\n" + "".join(f"{a},{b},{g},{r:.2f}\n" for a, b, g, r in trades)
        tg("sendDocument", chat_id=CHAT, files={"document": ("backtest.csv", csv)})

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
            k = cb["data"]; vals = OPTS[k][1]; cur = s["cfg"][k]
            s["cfg"][k] = vals[(vals.index(cur) + 1) % len(vals)] if cur in vals else vals[0]
            tg("answerCallbackQuery", callback_query_id=cb["id"]); save(s, True); menu(s); continue
        t = m.get("text", "").split()
        save(s, True)  # чтобы команда не выполнилась повторно после сбоя
        if not t: continue
        if t[0] in ("/start", "/settings"): menu(s)
        elif t[0] == "/stats":
            opened = [x["sym"] for x in s["trades"] if x["r"] is None]
            say(stats_text([x["r"] for x in s["trades"] if x["r"] is not None], "Статистика сигналов") + f"\nОткрытые: {', '.join(opened) or 'нет'}")
        elif t[0] == "/backtest":
            backtest(s, max(5, min(90, int(t[1]))) if len(t) > 1 and t[1].isdigit() else 30)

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
    dl = bars(top, "1Day", at(day - timedelta(days=10), "0:00"), at(day, "0:00"))
    out = {}
    for sym in top:
        if not dl.get(sym): continue
        info = premarket(pm.get(sym), dl[sym][-1]["c"], c)
        if not info: continue
        nw = news(sym, nstart, datetime.now(NY))
        if nw and GR[nw[0]] >= GR[c["grade"]]: out[sym] = {**info, "grade": nw[0], "head": nw[1], "url": nw[2]}
    return out

def scan(s, day, op, close, watch):
    c = s["cfg"]; now = datetime.now(NY)
    open_tr = [t for t in s["trades"] if t["r"] is None]
    syms = list({*watch, *(t["sym"] for t in open_tr if t["day"] == day.isoformat())})
    if not syms: return
    data = bars(syms, "5Min", op, now, "iex")
    closed = {k: [b for b in v if b["t"] + timedelta(minutes=5) <= min(now, close)] for k, v in data.items()}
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
        if not sig or now - sig["time"] > timedelta(minutes=7): continue  # старый пробой не шлём
        qty = int(min(c["risk"] / (sig["entry"] - sig["stop"]), DEPOSIT / sig["entry"]))
        text = (f"LONG {sym} | новость {w['grade']}\nГэп: +{w['gap']:.1f}% | PMH {w['pmh']:.2f}\n"
                f"Вход {sig['entry']:.2f}\nСтоп {sig['stop']:.2f}\nТейк {sig['tp']:.2f} ({c['rr']}R)\n"
                f"Размер: {qty} акц. (депозит ${DEPOSIT})\nСвеча 5м закрылась выше хая премаркета.\n"
                f"Новость: {w['head']}\n{w['url']}")
        say(text)
        tg("sendPhoto", chat_id=CHAT, files={"photo": ("c.png", chart(sym, closed[sym], w["pmh"], sig))})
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
            commands(s)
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
                        res = result(bars([t["sym"]], "5Min", a, at(d, "15:59")).get(t["sym"], []), t["entry"], t["stop"], t["tp"], True)
                        if res: t["r"] = res[0]
            if not sess: continue
            op, close, nstart = sess
            # полный премаркет по SIP доступен с 9:46; пересканируем после изменения настроек
            key = json.dumps(s["cfg"], sort_keys=True)
            if op + timedelta(minutes=16) <= now < at(day, s["cfg"]["last"]) and now < close and built != key:
                watch = gappers(s, day, nstart); built = key
                if s["watch_day"] != day.isoformat():
                    s["watch_day"] = day.isoformat(); save(s, True)
                    say("Акции в игре:\n" + ("\n".join(f"{k} +{v['gap']:.1f}% [{v['grade']}] PMH {v['pmh']:.2f}: {v['head'][:80]}" for k, v in watch.items()) or "нет подходящих"))
            if op <= now <= close + timedelta(minutes=10) and time.time() - last > 45:
                last = time.time(); scan(s, day, op, close, watch)
        except Exception as e:
            traceback.print_exc()
            msg = str(e).replace(TG or "-", "***")
            say(f"Ошибка: {msg[:300]}"); time.sleep(60)
    save(s, True)

if __name__ == "__main__": main()
