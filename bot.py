import os, io, json, time, subprocess, threading, traceback
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor
import numpy as np, requests, matplotlib
matplotlib.use("Agg")
from matplotlib.figure import Figure
from strategy import detect, simulate, backtest_one

TOKEN = os.getenv("BOT_TOKEN", "")
CHATS = [x.strip() for x in os.getenv("CHAT_ID", "").split(",") if x.strip()]
API = "https://data-api.binance.vision/api/v3/"   # api.binance.com закрыт для серверов GitHub
TFS = {"5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400, "1d": 86400}
CACHE, LOCK = {}, threading.Lock()
S = {"run": True, "tfs": ["15m", "1h"], "top": 100, "tp": "max", "min_rr": 1.5, "zone": 30,
     "width": 6, "be": False, "shorts": False, "open": [], "closed": [], "seen": {},
     "reset24": 0, "reset7": 0}
if os.path.exists("state.json"):
    S.update(json.load(open("state.json")))

def save(push=False):
    with LOCK:
        S["closed"] = S["closed"][-3000:]
        json.dump(S, open("state.json", "w"))
        if push and os.getenv("GITHUB_ACTIONS"):
            subprocess.run('git config user.name bot && git config user.email bot@users.noreply.github.com && '
                           'git add state.json && git commit -qm state && git pull -q --rebase && git push -q', shell=True)

# ---------- Binance ----------
def get(path, **p):
    for a in range(4):
        try:
            r = requests.get(API + path, params=p, timeout=20)
            if r.status_code == 200:
                return r.json()
            if r.status_code == 400:
                return None
        except requests.RequestException:
            pass
        time.sleep(2 ** a)

def top_symbols(n):
    skip = {"USDC", "FDUSD", "TUSD", "BUSD", "DAI", "EUR", "USDP", "USD1", "USDE", "XUSD", "PAXG", "BFUSD", "RLUSD"}
    d = get("ticker/24hr") or []
    d = [x for x in d if x["symbol"].endswith("USDT") and x["symbol"][:-4] not in skip and int(x["count"]) > 1000]
    d.sort(key=lambda x: -float(x["quoteVolume"]))
    return [x["symbol"] for x in d[:n]]

def klines(sym, tf, start=None):
    """Только закрытые свечи."""
    rows, cur = [], int(start * 1000) if start else None
    while True:
        p = dict(symbol=sym, interval=tf, limit=1000 if start else 500)
        if cur: p["startTime"] = cur
        d = get("klines", **p)
        if not d: break
        rows += [[x[0] / 1000] + [float(v) for v in x[1:6]] for x in d if x[6] < time.time() * 1000]
        if not start or len(d) < 1000: break
        cur = d[-1][0] + 1
    return np.array(rows) if rows else np.empty((0, 6))

# ---------- Telegram ----------
def tg(method, files=None, **data):
    if "reply_markup" in data:
        data["reply_markup"] = json.dumps(data["reply_markup"])
    try:
        return requests.post(f"https://api.telegram.org/bot{TOKEN}/{method}", data=data, files=files, timeout=60).json()
    except requests.RequestException:
        return {}

def send(chat, text, kb=None, photo=None):
    extra = {"reply_markup": {"inline_keyboard": kb}} if kb else {}
    if photo:
        tg("sendPhoto", files={"photo": ("c.png", photo)}, chat_id=chat, caption=text[:1024], parse_mode="HTML", **extra)
    else:
        tg("sendMessage", chat_id=chat, text=text[:4000], parse_mode="HTML", **extra)

def btn(text, data):
    return {"text": text, "callback_data": data}

def png(fig):
    b = io.BytesIO(); fig.savefig(b, format="png", dpi=110, bbox_inches="tight")
    return b.getvalue()

def chart(k, title, s=None):
    a = max(0, (s["zs"] - 30) if s else len(k) - 100)
    d = k[a:]
    fig = Figure(figsize=(11, 6)); ax = fig.subplots()
    for i, (_, o, h, l, c, _) in enumerate(d):
        col = "#26a69a" if c >= o else "#ef5350"
        ax.vlines(i, l, h, color=col, lw=1)
        ax.bar(i, abs(c - o) or (h - l) * .02, bottom=min(o, c), color=col, width=.7)
    if s:
        x0, x1 = s["zs"] - a, s["ze"] - a
        ax.fill_between([x0, x1], s["zl"], s["zh"], color="gray", alpha=.15)
        step = (s["zh"] - s["zl"]) / len(s["vol"]); m = max(s["vol"]) or 1
        for j, v in enumerate(s["vol"]):
            ax.barh(s["zl"] + (j + .5) * step, v / m * (x1 - x0) * .6, left=x0, height=step, color="#5c6bc0", alpha=.35)
        for name, val, col in (("POC", s["poc"], "orange"), ("Вход", s["entry"], "blue"),
                               ("SL", s["sl"], "red"), ("TP", s["tp"], "green")):
            ax.axhline(val, color=col, ls="--", lw=1)
            ax.text(len(d), val, f" {name} {val:.6g}", color=col, va="center")
        ax.annotate("манипуляция", (x1, s["man"]), fontsize=9)
    ax.set_title(title); ax.grid(alpha=.2)
    return png(fig)

def info(sym):
    x = get("ticker/24hr", symbol=sym)
    if not x: return f"Монета {sym} не найдена"
    return (f"💰 Цена: {float(x['lastPrice']):.6g}\n📈 24ч: {float(x['priceChangePercent']):+.2f}%\n"
            f"↕️ Мин/Макс: {float(x['lowPrice']):.6g} / {float(x['highPrice']):.6g}\n"
            f"💵 Объём 24ч: {float(x['quoteVolume'])/1e6:.1f} млн $")

# ---------- Сканер ----------
def scan_one(sym, tf):
    k = klines(sym, tf)
    if len(k) < 100: return
    for short in ([False, True] if S["shorts"] else [False]):
        sigs = detect(k, S, short)[0]
        if not sigs or sigs[-1]["i"] != len(k) - 1: continue
        s = sigs[-1]; key = f"{sym}{tf}{s['side']}"
        with LOCK:
            if S["seen"].get(key) == s["t"] or any(p["key"] == key for p in S["open"]): continue
            S["seen"][key] = s["t"]
            S["open"].append({**{x: s[x] for x in ("side", "entry", "sl", "tp", "rr", "t")},
                              "key": key, "sym": sym, "tf": tf, "be": S["be"]})
        text = (f"{'🟢' if s['side']=='LONG' else '🔴'} <b>{s['side']} {sym}</b> · {tf}\n\n"
                f"🎯 Вход: {s['entry']:.6g}\n🛑 Стоп: {s['sl']:.6g}\n✅ Тейк: {s['tp']:.6g}\n⚖️ RR 1:{s['rr']:.1f}\n\n"
                f"📝 Почему: боковик {S['zone']} свечей, POC {s['poc']:.6g}; вынос ликвидности за зону; "
                f"POC пробит; ретест POC с реакцией.\n\n{info(sym)}")
        img = chart(k, f"{sym} {tf} {s['side']}", s)
        for ch in CHATS:
            send(ch, text, [[btn("🔎 Монета", f"coin:{sym}")]], img)
        save(True)

def check_open():
    for p in list(S["open"]):
        k = klines(p["sym"], p["tf"], p["t"])
        if len(k) < 2: continue
        r = simulate(k, {**p, "i": 0}, p["be"])
        if r is None: continue
        with LOCK:
            S["open"].remove(p); S["closed"].append({**p, "r": r[0], "closed": r[1]})
        for ch in CHATS:
            send(ch, f"{'✅' if r[0] > 0 else '❌'} {p['side']} {p['sym']} {p['tf']} закрыта: <b>{r[0]:+.2f}R</b>")
        save(True)

def scanner():
    last = {}
    while True:
        try:
            due = [tf for tf in S["tfs"] if last.get(tf) != int((time.time() - 5) // TFS[tf])]
            if S["run"] and due:
                for tf in due: last[tf] = int((time.time() - 5) // TFS[tf])
                syms = top_symbols(S["top"])
                with ThreadPoolExecutor(8) as ex:
                    list(ex.map(lambda a: scan_one(*a), [(s, tf) for tf in due for s in syms]))
                save()
            check_open()
        except Exception:
            traceback.print_exc()
        time.sleep(20)

# ---------- Статистика и бэктест ----------
def summary(rs):
    if not rs: return "Сделок нет."
    w = [r for r in rs if r > 0]; loss = -sum(r for r in rs if r <= 0)
    eq = np.cumsum([0] + rs); dd = (np.maximum.accumulate(eq) - eq).max()
    return (f"Сделок: {len(rs)}\n✅ {len(w)} | ❌ {len(rs)-len(w)}\nВинрейт: {len(w)/len(rs)*100:.1f}%\n"
            f"Итог: <b>{sum(rs):+.1f}R</b>\nСредняя: {sum(rs)/len(rs):+.2f}R\n"
            f"Profit factor: {sum(w)/loss if loss else float('inf'):.2f}\nМакс. просадка: {dd:.1f}R")

def breakdown(items):   # items: (R, sym, tf, side)
    out = ""
    for title, ix in (("По таймфреймам", 2), ("По направлению", 3), ("По монетам (топ 5)", 1)):
        g = {}
        for it in items: g.setdefault(it[ix], []).append(it[0])
        rows = sorted(g.items(), key=lambda x: -sum(x[1]))[:5 if ix == 1 else 9]
        out += f"\n\n<b>{title}</b>" + "".join(f"\n{a}: {len(b)} сд., {sum(b):+.1f}R" for a, b in rows)
    return out

def stats(chat, per):
    since = {"24": max(time.time() - 86400, S["reset24"]), "7": max(time.time() - 604800, S["reset7"]), "all": 0}[per]
    c = [x for x in S["closed"] if x["closed"] >= since]
    text = f"📊 <b>Статистика: {dict([('24','24ч'),('7','7д'),('all','Всё')])[per]}</b>\nОткрыто: {len(S['open'])}\n\n"
    text += summary([x["r"] for x in c])
    if c: text += breakdown([(x["r"], x["sym"], x["tf"], x["side"]) for x in c])
    kb = [[btn("24ч", "st:24"), btn("7д", "st:7"), btn("Всё", "st:all")]]
    if per != "all": kb.append([btn("🗑 Сбросить", f"rs:{per}")])
    send(chat, text, kb)

BT_BUSY = threading.Lock()
def backtest(chat, days):
    if not BT_BUSY.acquire(False):
        return send(chat, "⏳ Бэктест уже идёт")
    try:
        cfg = {x: S[x] for x in ("zone", "width", "tp", "min_rr", "be", "shorts")}
        tfs = list(S["tfs"]); syms = top_symbols(S["top"]); start = time.time() - days * 86400
        send(chat, f"🧪 Бэктест: {days} дн., {len(syms)} монет, {', '.join(tfs)}. Жди...")
        def load(a):
            sym, tf = a; key = (sym, tf)
            old = CACHE.get(key)
            if not old or old[0] > start:
                CACHE[key] = (start, klines(sym, tf, start - 150 * TFS[tf]))
            return sym, tf, CACHE[key][1], cfg, start
        res = []
        with ProcessPoolExecutor() as pool:
            for tf in tfs:
                with ThreadPoolExecutor(10) as ex:
                    data = list(ex.map(load, [(s, tf) for s in syms]))
                for r in pool.map(backtest_one, data): res += r
        res.sort()
        head = (f"🧪 <b>Бэктест {days} дн.</b>\nТФ: {', '.join(tfs)} | Монет: {len(syms)}\n"
                f"Цель: {cfg['tp']} | мин. RR {cfg['min_rr']} | зона {cfg['zone']}\nКомиссия учтена\n\n")
        rs = [r[1] for r in res]
        full = head + summary(rs) + (breakdown([(r[1], r[2], r[3], r[4]) for r in res]) if res else "")
        send(chat, full)
        if res:
            fig = Figure(figsize=(11, 5)); ax = fig.subplots()
            eq = np.cumsum(rs); ax.plot(eq, lw=1.5); ax.fill_between(range(len(eq)), eq, alpha=.15)
            ax.set_title(f"Кривая капитала (R), {days} дн."); ax.set_xlabel("Сделки"); ax.grid(alpha=.3)
            send(chat, "📈 Кривая капитала", photo=png(fig))
    except Exception as e:
        send(chat, f"Ошибка бэктеста: {type(e).__name__}")
        traceback.print_exc()
    finally:
        BT_BUSY.release()

# ---------- Меню ----------
def menu():
    return [[btn("⏸ Стоп" if S["run"] else "▶️ Старт", "toggle"), btn("⚙️ Настройки", "set")],
            [btn("📊 Статистика", "st:24"), btn("📂 Открытые", "open")],
            [btn("📜 История", "hist"), btn("🧪 Бэктест", "bt")],
            [btn("🔎 Монета", "ask"), btn("ℹ️ Стратегия", "help")]]

OPTS = {"top": ("Топ монет", [50, 100, 200]), "tp": ("Цель", ["max", 1, 2, 3, 4]),
        "min_rr": ("Мин. RR", [1, 1.5, 2]), "zone": ("Зона, свечей", [20, 30, 50]),
        "width": ("Ширина зоны (ATR)", [4, 6, 8]), "be": ("Безубыток на 1R", [False, True]),
        "shorts": ("Шорты (зеркально)", [False, True])}

def show(v):
    return {True: "вкл", False: "выкл", "max": "максимумы"}.get(v, v) if isinstance(v, (bool, str)) else v

def settings_kb():
    kb = [[btn(("✅ " if t in S["tfs"] else "") + t, f"tf:{t}") for t in TFS]]
    kb += [[btn(f"{name}: {show(S[key])}", f"cy:{key}")] for key, (name, _) in OPTS.items()]
    return kb + [[btn("⬅️ Меню", "menu")]]

def coin(chat, sym):
    sym = sym.upper().replace("/", "").strip()
    if not sym.endswith("USDT"): sym += "USDT"
    text = f"🔎 <b>{sym}</b>\n{info(sym)}\n"
    first = None
    for tf in S["tfs"]:
        k = klines(sym, tf)
        if len(k) < 100: continue
        first = first if first is not None else (k, tf)
        pend = detect(k, S)[1] + (detect(k, S, True)[1] if S["shorts"] else [])
        text += f"\n<b>{tf}</b>: " + ("; ".join(f"{p['side']}: {p['stage']} (POC {p['poc']:.6g})" for p in pend) or "сетапа нет")
    send(chat, text, photo=chart(first[0], f"{sym} {first[1]}") if first else None)

def handle(chat, data):
    cmd, _, arg = data.partition(":")
    if cmd == "toggle":
        S["run"] = not S["run"]; send(chat, "▶️ Сканер запущен" if S["run"] else "⏸ Сканер остановлен", menu())
    elif cmd == "set": send(chat, "⚙️ Настройки", settings_kb())
    elif cmd == "tf":
        if arg in S["tfs"] and len(S["tfs"]) > 1: S["tfs"].remove(arg)
        elif arg not in S["tfs"]: S["tfs"].append(arg)
        send(chat, "⚙️ Настройки", settings_kb())
    elif cmd == "cy":
        vals = OPTS[arg][1]; S[arg] = vals[(vals.index(S[arg]) + 1) % len(vals)]
        send(chat, "⚙️ Настройки", settings_kb())
    elif cmd == "st": stats(chat, arg)
    elif cmd == "rs":
        S["reset" + arg] = time.time(); stats(chat, arg)
    elif cmd == "open":
        send(chat, "📂 <b>Открытые</b>\n" + ("\n".join(f"{p['side']} {p['sym']} {p['tf']}: вход {p['entry']:.6g}, SL {p['sl']:.6g}, TP {p['tp']:.6g}" for p in S["open"][-30:]) or "нет"), menu())
    elif cmd == "hist":
        send(chat, "📜 <b>История</b>\n" + ("\n".join(f"{'✅' if p['r']>0 else '❌'} {p['side']} {p['sym']} {p['tf']} {p['r']:+.2f}R" for p in S["closed"][-30:][::-1]) or "пусто"), menu())
    elif cmd == "bt":
        send(chat, "🧪 Период бэктеста (дней):", [[btn(str(d), f"run:{d}") for d in r] for r in ([3, 14, 30, 60], [90, 180, 365, 1000])])
    elif cmd == "run": threading.Thread(target=backtest, args=(chat, int(arg)), daemon=True).start()
    elif cmd == "coin": coin(chat, arg)
    elif cmd == "ask": send(chat, "Напиши тикер, например: BTC")
    elif cmd == "help":
        send(chat, "Боковик → POC по объёму → вынос ликвидности → пробой POC → ретест с реакцией → вход. Стоп за манипуляцией, цель — прошлые максимумы.", menu())
    else: send(chat, "Меню", menu())
    save()

def main():
    threading.Thread(target=scanner, daemon=True).start()
    offset, started = 0, time.time()
    while time.time() - started < 5.75 * 3600:
        for u in tg("getUpdates", offset=offset, timeout=30).get("result", []):
            offset = u["update_id"] + 1
            q = u.get("callback_query"); m = q["message"] if q else u.get("message")
            if not m: continue
            chat = str(m["chat"]["id"])
            if q: tg("answerCallbackQuery", callback_query_id=q["id"])
            if not CHATS:
                send(chat, f"Твой CHAT_ID: {chat}. Добавь его в Secrets."); continue
            if chat not in CHATS: continue
            try:
                if q: handle(chat, q["data"])
                elif m.get("text", "").startswith("/"): handle(chat, "menu")
                elif m.get("text"): coin(chat, m["text"])
            except Exception:
                traceback.print_exc()
        time.sleep(1)
    tg("getUpdates", offset=offset, timeout=0)
    save(True)

if __name__ == "__main__":
    main()
