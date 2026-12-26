import copy, json, os, subprocess, threading, time, traceback
import requests
import binance, backtest, charts
from indicator import compute, allowed, open_trade, step

TOKEN = os.environ["BOT_TOKEN"]
OWNER = os.environ.get("CHAT_ID", "").strip()
API = f"https://api.telegram.org/bot{TOKEN}/"
RUNTIME = int(os.environ.get("RUNTIME_SEC", 20400))
STATE_FILE = "state.json"
DEFAULTS = {"on": True, "tfs": ["15m", "1h"], "top": 50, "trail_mode": "Balanced", "pivot": 10,
            "use_conf": True, "min_grade": "C", "risk": "Balanced", "target": 2, "side": "both",
            "session": "all", "ribbon_filter": False, "fee": 0.1}

# ключ: (название, варианты)
OPTIONS = {
    "top": ("Монеты (топ по объёму)", [20, 50, 100, 200]),
    "trail_mode": ("Режим трейла", ["Aggressive", "Balanced", "Conservative", "Auto"]),
    "pivot": ("Pivot Lookback", [5, 7, 10, 15, 20]),
    "use_conf": ("Фильтр уверенности", [True, False]),
    "min_grade": ("Мин. оценка", ["D", "C", "B", "A", "A+"]),
    "risk": ("Риск-пресет", ["Conservative", "Balanced", "Aggressive", "Scalping"]),
    "target": ("Цель (TP)", [1, 2, 3]),
    "side": ("Направление", ["both", "long", "short"]),
    "session": ("Сессия (UTC)", ["all", "asia", "london", "ny"]),
    "ribbon_filter": ("Фильтр по ленте", [False, True]),
    "fee": ("Комиссия за сторону, %", [0.0, 0.04, 0.075, 0.1]),
}
NAMES = {True: "Вкл", False: "Выкл", "both": "Лонг+Шорт", "long": "Лонг", "short": "Шорт",
         "all": "Все", "asia": "Азия", "london": "Лондон", "ny": "Нью-Йорк"}

lock = threading.RLock()
bt_busy = threading.Lock()


def load():
    st = {"cfg": {}, "open": [], "closed": [], "sent": {}, "reset": {}, "owner": OWNER, "offset": 0}
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            st.update(json.load(f))
    except FileNotFoundError:
        pass
    st["cfg"] = {**DEFAULTS, **st["cfg"]}
    if OWNER:
        st["owner"] = OWNER
    return st


S = load()


def save():
    with lock:
        with open(STATE_FILE + ".tmp", "w", encoding="utf-8") as f:
            json.dump({**S, "owner": ""} if OWNER else S, f, ensure_ascii=False)
        os.replace(STATE_FILE + ".tmp", STATE_FILE)


def push_state():
    if not os.environ.get("GITHUB_ACTIONS"):
        return
    for cmd in (["git", "add", STATE_FILE], ["git", "commit", "-m", "state"],
                ["git", "pull", "--rebase", "--autostash"], ["git", "push"]):
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode and cmd[1] == "commit":
            return


def tg(method, files=None, **data):
    for _ in range(3):
        try:
            r = requests.post(API + method, data=data, files=files, timeout=60).json()
            if r.get("error_code") == 429:
                time.sleep(r["parameters"]["retry_after"])
                continue
            return r
        except requests.RequestException as e:
            print("telegram", method, type(e).__name__)  # без URL, чтобы не светить токен
            time.sleep(3)
    return {}


def say(text, kb=None, mid=None):
    data = {"chat_id": S["owner"], "text": text}
    if kb:
        data["reply_markup"] = json.dumps({"inline_keyboard": kb})
    if mid:
        data["message_id"] = mid
    return tg("editMessageText" if mid else "sendMessage", **data)


def photo(png, caption):
    tg("sendPhoto", files={"photo": ("chart.png", png)}, chat_id=S["owner"], caption=caption[:1024])


def btn(text, data):
    return {"text": text, "callback_data": data}


def main_menu():
    on = S["cfg"]["on"]
    return [[btn("⏸ Стоп сканер" if on else "▶️ Запустить сканер", "toggle")],
            [btn("⚙️ Настройки", "settings"), btn("🧪 Бэктест", "bt")],
            [btn("📊 Статистика", "stats"), btn("📂 Открытые сделки", "open")]]


def settings_menu():
    c = S["cfg"]
    kb = [[btn(f"Таймфреймы: {', '.join(c['tfs'])}", "tfs")]]
    kb += [[btn(f"{name}: {NAMES.get(c[k], c[k]) if k != 'fee' else c[k]}", f"opt:{k}")]
           for k, (name, _) in OPTIONS.items()]
    return kb + [[btn("⬅️ Меню", "menu")]]


def tf_menu():
    row = [btn(("✅ " if tf in S["cfg"]["tfs"] else "") + tf, f"tf:{tf}") for tf in binance.TF_MS]
    return [row[:4], row[4:], [btn("⬅️ Назад", "settings")]]


def stats_text():
    now = int(time.time() * 1000)
    out = ["📊 Статистика (R — в единицах риска)"]
    for key, title, span in (("day", "24 часа", 86_400_000), ("week", "7 дней", 7 * 86_400_000), ("all", "Всё время", None)):
        since = max(S["reset"].get(key, 0), now - span if span else 0)
        rows = [t for t in S["closed"] if t["closed_at"] > since]
        wins = sum(t["r"] > 0 for t in rows)
        wr = f"{100 * wins / len(rows):.0f}%" if rows else "—"
        out.append(f"\n{title}: сделок {len(rows)}, в плюс {wins} ({wr}), итог {sum(t['r'] for t in rows):+.2f} R")
    return "\n".join(out)


def open_text():
    with lock:
        trades = list(S["open"])
    if not trades:
        return "Открытых сделок нет."
    prices = {p["symbol"]: float(p["price"]) for p in binance.get("/api/v3/ticker/price")}
    out = [f"📂 Открыто: {len(trades)}"]
    for t in trades[-40:]:
        price = prices.get(t["symbol"], t["entry"])
        pct = t["side"] * (price / t["entry"] - 1) * 100
        out.append(f"{'🟢' if t['side'] == 1 else '🔴'} {t['symbol']} {t['tf']}: {pct:+.2f}% "
                   f"(вход {t['entry']:.6g}, SL {t['sl']:.6g}, TP {t['tp']:.6g})")
    return "\n".join(out)


def signal_text(symbol, tf, s, cfg):
    up = s["side"] == 1
    return (f"{'🟢 LONG' if up else '🔴 SHORT'} {symbol} · {tf}\n"
            f"Вход: {s['entry']:.6g}\nСтоп: {s['sl']:.6g}\n"
            f"TP1: {s['tp1']:.6g}\nTP2: {s['tp2']:.6g}\nTP3: {s['tp3']:.6g}\n"
            f"Цель для статистики: TP{cfg['target']}\n\n"
            f"Почему вход: трейл перевернулся {'вверх' if up else 'вниз'}, свеча с сильным телом закрылась "
            f"{'выше' if up else 'ниже'} линии.\n"
            f"Уверенность: {s['grade']} ({s['score']}) · {s['regime']} · ADX {s['adx']} · объём x{s['vol']}\n"
            f"Лента: {'бычья' if s['ribbon'] == 1 else 'медвежья'}")


def scan_one(job, cfg):
    symbol, tf = job
    candles = binance.recent(symbol, tf)
    if len(candles) < 100:
        return
    signals, extra = compute(candles, cfg)
    with lock:
        trade = next((t for t in S["open"] if t["symbol"] == symbol and t["tf"] == tf), None)
    closed = None
    if trade:
        for i, bar in enumerate(candles):
            if bar[0] <= trade["last"]:
                continue
            closed = step(trade, bar, i in signals, cfg["fee"])
            if closed:
                break
            trade["last"] = bar[0]
    if closed:
        closed["closed_at"] = closed["closed"] + binance.TF_MS[tf]
        with lock:
            S["open"].remove(trade)
            S["closed"] = (S["closed"] + [closed])[-5000:]
        say(f"{'✅' if closed['r'] > 0 else '❌'} Закрыта {symbol} {tf}: {closed['reason']}, "
            f"выход {closed['exit']:.6g}, {closed['r']:+.2f} R")
    last = len(candles) - 1
    sig = signals.get(last)
    if job not in [(s, t) for s in cfg["symbols"] for t in cfg["tfs"]] or not sig or not allowed(sig, cfg):
        return
    key = f"{symbol}|{tf}"
    fresh = time.time() * 1000 - (sig["time"] + binance.TF_MS[tf]) < max(binance.TF_MS[tf] / 2, 600_000)
    with lock:
        if S["sent"].get(key) == sig["time"] or not fresh:
            return
        S["sent"][key] = sig["time"]
        if not any(t["symbol"] == symbol and t["tf"] == tf for t in S["open"]):
            S["open"].append(open_trade(sig, cfg, symbol, tf))
    photo(charts.signal_chart(symbol, tf, candles, extra, sig), signal_text(symbol, tf, sig, cfg))


def scanner():
    done, symbols, updated, pushed = {}, [], 0, time.time()
    while True:
        try:
            cfg = copy.deepcopy(S["cfg"])
            if S["owner"] and cfg["on"]:
                if time.time() - updated > 3600 or len(symbols) != cfg["top"]:
                    symbols, updated = binance.top_symbols(cfg["top"]), time.time()
                cfg["symbols"] = symbols
                now = int(time.time() * 1000) - 5000  # даём Binance закрыть свечу
                for tf in binance.TF_MS:
                    with lock:
                        held = [(t["symbol"], tf) for t in S["open"] if t["tf"] == tf]
                    if tf not in cfg["tfs"] and not held:
                        continue
                    bar = now // binance.TF_MS[tf]
                    if done.get(tf) == bar:
                        continue
                    jobs = [(s, tf) for s in symbols] if tf in cfg["tfs"] else []
                    jobs += [j for j in held if j not in jobs]
                    list(binance.parallel(lambda j: scan_one(j, cfg), jobs, workers=6))
                    done[tf] = bar
                    save()
            if time.time() - pushed > 600:
                save()
                push_state()
                pushed = time.time()
        except Exception:
            traceback.print_exc()
        time.sleep(10)


def run_backtest(days):
    if not bt_busy.acquire(blocking=False):
        say("Бэктест уже идёт.")
        return
    try:
        cfg = copy.deepcopy(S["cfg"])
        t0 = time.time()
        mid = say(f"⏳ Бэктест за {days} дн…").get("result", {}).get("message_id")
        trades, still_open, failed = backtest.run(cfg, days, lambda x: say(x, mid=mid))
        head = (f"🧪 Бэктест {days} дн · топ-{cfg['top']} · {', '.join(cfg['tfs'])}\n"
                f"{cfg['trail_mode']} / {cfg['risk']} / TP{cfg['target']} / оценка "
                f"{cfg['min_grade'] if cfg['use_conf'] else 'любая'} / комиссия {cfg['fee']}%\n\n")
        tail = f"\n\nНе закрыто: {still_open} · ошибок загрузки: {failed} · {time.time() - t0:.0f} сек"
        say(head + backtest.summary(trades) + tail)
        if trades:
            photo(charts.equity_chart(trades, f"Equity, {days} days"), "Кривая капитала (сумма R по всем сделкам)")
    except Exception as e:
        traceback.print_exc()
        say(f"❌ Ошибка бэктеста: {e}")
    finally:
        bt_busy.release()


def on_button(data, mid):
    c = S["cfg"]
    if data == "menu":
        say("Kinetic Ribbon Trail — скринер", main_menu(), mid)
    elif data == "toggle":
        c["on"] = not c["on"]
        say("Сканер включён ✅" if c["on"] else "Сканер остановлен ⏸", main_menu(), mid)
    elif data == "settings":
        say("⚙️ Нажмите, чтобы изменить", settings_menu(), mid)
    elif data == "tfs":
        say("Выберите таймфреймы", tf_menu(), mid)
    elif data.startswith("tf:"):
        chosen = set(c["tfs"]) ^ {data[3:]}
        if chosen:
            c["tfs"] = [t for t in binance.TF_MS if t in chosen]
            say("Выберите таймфреймы", tf_menu(), mid)
    elif data.startswith("opt:"):
        key = data[4:]
        values = OPTIONS[key][1]
        c[key] = values[(values.index(c[key]) + 1) % len(values)] if c[key] in values else values[0]
        say("⚙️ Нажмите, чтобы изменить", settings_menu(), mid)
    elif data == "stats":
        say(stats_text(), [[btn("Сброс 24ч", "reset:day"), btn("Сброс 7д", "reset:week"), btn("Сброс всё", "reset:all")],
                           [btn("⬅️ Меню", "menu")]], mid)
    elif data.startswith("reset:"):
        S["reset"][data[6:]] = int(time.time() * 1000)
        on_button("stats", mid)
    elif data == "open":
        say(open_text(), [[btn("🔄 Обновить", "open"), btn("⬅️ Меню", "menu")]], mid)
    elif data == "bt":
        rows = [btn(f"{d} дн", f"run:{d}") for d in (3, 14, 30, 60, 90, 180, 365, 1000)]
        say("🧪 Период (настройки берутся текущие)", [rows[:4], rows[4:], [btn("⬅️ Меню", "menu")]], mid)
    elif data.startswith("run:"):
        threading.Thread(target=run_backtest, args=(int(data[4:]),), daemon=True).start()
    save()


def main():
    threading.Thread(target=scanner, daemon=True).start()
    start = time.time()
    if S["owner"]:
        say("🤖 Бот запущен", main_menu())
    while time.time() - start < RUNTIME:
        for u in tg("getUpdates", offset=S["offset"], timeout=30).get("result", []):
            S["offset"] = u["update_id"] + 1
            try:
                q = u.get("callback_query")
                m = q["message"] if q else u.get("message")
                if not m:
                    continue
                chat = str(m["chat"]["id"])
                if not S["owner"] and m["chat"]["type"] == "private":
                    S["owner"] = chat
                if chat != S["owner"]:
                    continue
                if q:
                    tg("answerCallbackQuery", callback_query_id=q["id"])
                    on_button(q["data"], m["message_id"])
                else:
                    say("Kinetic Ribbon Trail — скринер", main_menu())
                    save()
            except Exception:
                traceback.print_exc()
    save()
    push_state()


if __name__ == "__main__":
    main()
