#!/usr/bin/env python3
"""
Sweep + RR screener bot (Binance USDT, Telegram, GitHub Actions).

Стратегия:
  Свеча закрылась со sweep ликвидности (проколола хай/лой окна и вернулась) ->
  вход по закрытию свечи, SL за экстремумом sweep, TP по выбранному RR (1:1, 1:2, 1:3...).
  Можно сканировать сразу несколько таймфреймов.
"""
import os, io, json, csv, time, math, subprocess, traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle

TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
ENV_CHAT = os.environ.get("CHAT_ID", "").strip()
RUN_MIN = float(os.environ.get("RUN_MINUTES", "340"))
STATE_FILE = os.environ.get("STATE_FILE", "state.json")
TZ = timezone(timedelta(hours=5))  # Таджикистан

TF_MS = {"5m": 300_000, "2h": 7_200_000, "15m": 900_000, "30m": 1_800_000, "1h": 3_600_000, "4h": 14_400_000}
FRESH_MS = 300_000  # сигнал только если свеча закрылась не позже 5 мин назад

# ----------------------------------------------------------------- настройки
DEFAULTS = {
    "tfs": ["15m"], "top": 100, "min_vol": 5, "dir": "both",
    "closeback": True, "liq": 20, "rr": 2.0, "sl_buf": 0.05,
    "min_risk": 0.15, "max_risk": 3.0, "max_open": 15,
    "n_close": True, "chart": True,
}
MULTI = {"tfs"}
# (key, подпись, варианты, группа)
SPEC = [
    ("tfs", "Таймфреймы", ["5m", "15m", "30m", "1h", "2h", "4h"], "strat"),
    ("dir", "Направление", ["both", "long", "short"], "strat"),
    ("rr", "Тейк (RR)", [1.0, 1.5, 2.0, 3.0, 4.0, 5.0], "strat"),
    ("closeback", "Sweep с возвратом", [True, False], "strat"),
    ("liq", "Окно ликвидности", [10, 20, 30, 50], "strat"),
    ("sl_buf", "Буфер SL % за sweep", [0.0, 0.05, 0.1, 0.2, 0.5], "strat"),
    ("min_risk", "Мин. риск (стоп) %", [0.1, 0.15, 0.3, 0.5, 1.0], "strat"),
    ("max_risk", "Макс. риск (стоп) %", [1.0, 2.0, 3.0, 5.0, 10.0], "strat"),
    ("top", "Монет в скане", [30, 50, 100, 150, 200], "bot"),
    ("min_vol", "Мин. объём 24ч $M", [1, 5, 20, 50], "bot"),
    ("max_open", "Макс. активных", [5, 10, 15, 30], "bot"),
    ("chart", "График в сигнале", [True, False], "bot"),
    ("n_close", "Увед. о закрытии", [True, False], "bot"),
]
SPEC_D = {k: (lbl, opts, grp) for k, lbl, opts, grp in SPEC}
DIR_RU = {"both": "LONG+SHORT", "long": "только LONG", "short": "только SHORT"}


def fval(k, v):
    if isinstance(v, bool):
        return "✅" if v else "❌"
    if isinstance(v, list):
        return ", ".join(v)
    if k == "dir":
        return DIR_RU[v]
    if k == "rr":
        return f"1:{v:g}"
    return str(v)


# ----------------------------------------------------------------- состояние
S = {"settings": dict(DEFAULTS), "owner": None, "trades": [], "seen": {},
     "offset": 0, "next_id": 1, "scan_on": True, "last_candle": 0, "stats_from": {}}
_last_saved = ""
_last_commit = 0.0
_univ = {"t": 0, "key": None, "syms": []}


def load_state():
    global S, _last_saved
    if os.path.exists(STATE_FILE):
        try:
            d = json.load(open(STATE_FILE, encoding="utf-8"))
            S.update(d)
            S["settings"] = {**DEFAULTS, **d.get("settings", {})}
        except Exception:
            traceback.print_exc()
    _last_saved = json.dumps(S, sort_keys=True)


def save_state():
    global _last_saved
    s = json.dumps(S, sort_keys=True, ensure_ascii=False)
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        f.write(s)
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


def klines(sym, tf, limit=300, start=None):
    p = {"symbol": sym, "interval": tf, "limit": limit}
    if start:
        p["startTime"] = int(start)
    now = time.time() * 1000
    rows = [r for r in bget("/api/v3/klines", p) if r[6] < now]  # только закрытые
    return {"t": [int(r[0]) for r in rows], "o": [float(r[1]) for r in rows],
            "h": [float(r[2]) for r in rows], "l": [float(r[3]) for r in rows],
            "c": [float(r[4]) for r in rows]}


STABLE = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "EUR", "AEUR", "USDE", "XUSD", "PYUSD", "USD1", "UST"}


def universe():
    cfg = S["settings"]
    key = (cfg["top"], cfg["min_vol"])
    if _univ["key"] == key and time.time() - _univ["t"] < 3600:
        return _univ["syms"]
    out = []
    for x in bget("/api/v3/ticker/24hr"):
        s = x["symbol"]
        if not s.endswith("USDT") or s[:-4] in STABLE:
            continue
        qv = float(x["quoteVolume"])
        if qv >= cfg["min_vol"] * 1e6:
            out.append((qv, s))
    out.sort(reverse=True)
    syms = [s for _, s in out[:cfg["top"]]]
    _univ.update(t=time.time(), key=key, syms=syms)
    return syms


# ----------------------------------------------------------------- стратегия
def detect(df, cfg, direction):
    """Sweep на последней закрытой свече: вход по её закрытию, SL за экстремумом sweep."""
    o, h, l, c = df["o"], df["h"], df["l"], df["c"]
    lb = cfg["liq"]
    n = len(c)
    if n < lb + 3:
        return None
    s = n - 1
    buf = cfg["sl_buf"] / 100
    if direction == "long":
        ref = min(l[s - lb:s])
        if not l[s] < ref or (cfg["closeback"] and not c[s] > ref):
            return None
        ext = l[s]
        sl = ext * (1 - buf)
        entry = c[s]
        risk = entry - sl
    else:
        ref = max(h[s - lb:s])
        if not h[s] > ref or (cfg["closeback"] and not c[s] < ref):
            return None
        ext = h[s]
        sl = ext * (1 + buf)
        entry = c[s]
        risk = sl - entry
    if risk <= 0:
        return None
    rp = risk / entry * 100
    if rp < cfg["min_risk"] or rp > cfg["max_risk"]:
        return None
    tp = entry + risk * cfg["rr"] if direction == "long" else entry - risk * cfg["rr"]
    return dict(s=s, ref=ref, ext=ext, entry=entry, sl=sl, tp=tp, dir=direction, risk_pct=rp)


# ----------------------------------------------------------------- график
def make_chart(df, st, sym, tf, cfg):
    n = len(df["c"])
    a = max(0, n - 1 - cfg["liq"] - 10)
    long = st["dir"] == "long"
    fig, ax = plt.subplots(figsize=(9, 5.6), dpi=110)
    bg = "#0f1419"
    fig.patch.set_facecolor(bg)
    ax.set_facecolor(bg)
    for i in range(a, n):
        o, h, l, c = df["o"][i], df["h"][i], df["l"][i], df["c"][i]
        col = "#26a69a" if c >= o else "#ef5350"
        ax.vlines(i, l, h, color=col, lw=1)
        ax.add_patch(Rectangle((i - 0.35, min(o, c)), 0.7, max(abs(c - o), 1e-12), color=col))
    s0 = st["s"]
    x1 = n + 8
    ax.hlines(st["ref"], max(a, s0 - cfg["liq"]), s0, colors="#b0bec5", ls=":", lw=1.2)
    ax.text(max(a, s0 - cfg["liq"]), st["ref"], " ликвидность", color="#b0bec5", fontsize=8,
            va="top" if long else "bottom")
    ax.annotate("SWEEP", (s0, st["ext"]), xytext=(0, -22 if long else 22), textcoords="offset points",
                color="#ffb74d", fontsize=8, ha="center",
                arrowprops=dict(arrowstyle="->", color="#ffb74d"))
    ax.add_patch(Rectangle((s0, min(st["entry"], st["sl"])), x1 - s0, abs(st["entry"] - st["sl"]),
                           color="#ef5350", alpha=0.13))
    ax.add_patch(Rectangle((s0, min(st["entry"], st["tp"])), x1 - s0, abs(st["entry"] - st["tp"]),
                           color="#66bb6a", alpha=0.13))
    for name, y, col in (("ВХОД", st["entry"], "#42a5f5"), ("SL", st["sl"], "#ef5350"),
                         (f"TP 1:{cfg['rr']:g}", st["tp"], "#66bb6a")):
        ax.hlines(y, s0, x1, colors=col, lw=1.3)
        ax.text(x1 + 0.3, y, f"{name}  {fp(y)}", color=col, fontsize=8, va="center")
    ax.set_xlim(a - 1, x1 + 14)
    ys = [st["sl"], st["tp"]] + df["l"][a:] + df["h"][a:]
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
    return [t for t in S["trades"] if t["status"] in ("tp", "sl", "manual")]


def signal_text(t):
    long = t["dir"] == "long"
    ic = "🟢" if long else "🔴"
    pc = lambda x: f"{(x / t['entry'] - 1) * 100:+.2f}%"
    liq = "лой" if long else "хай"
    side = "ниже" if long else "выше"
    back = "выше" if long else "ниже"
    return (
        f"{ic} <b>{'LONG' if long else 'SHORT'}</b> #{t['id']} · <b>{t['sym']}</b> · {t['tf']}\n"
        f"📍 Вход (закрытие свечи): <code>{fp(t['entry'])}</code>\n"
        f"🛑 SL: <code>{fp(t['sl'])}</code> ({pc(t['sl'])})\n"
        f"🎯 TP: <code>{fp(t['tp'])}</code> ({pc(t['tp'])})\n"
        f"⚖️ RR 1:{t['rr']:g}\n\n"
        f"<b>Почему вход:</b>\n"
        f"1️⃣ Sweep: свеча {fdt(t['t_sweep'])} проколола {liq} <code>{fp(t['ref'])}</code> "
        f"(экстремум {side} уровня: <code>{fp(t['ext'])}</code>)"
        f"{', закрылась ' + back + ' уровня — ликвидность снята' if t['closeback'] else ''}\n"
        f"2️⃣ Стоп спрятан за экстремум sweep — если его обновят, идея сломана\n"
        f"3️⃣ Цель по RR 1:{t['rr']:g}")


def make_trade(sym, tf, df, st, cfg):
    now = int(time.time() * 1000)
    t = {"id": S["next_id"], "sym": sym, "tf": tf, "dir": st["dir"], "status": "open",
         "entry": st["entry"], "sl": st["sl"], "tp": st["tp"], "ref": st["ref"], "ext": st["ext"],
         "rr": cfg["rr"], "closeback": cfg["closeback"], "t_sweep": df["t"][st["s"]],
         "created": now, "filled": now, "chk": df["t"][-1] + TF_MS[tf], "r": None, "pnl": None}
    S["next_id"] += 1
    S["trades"].append(t)
    return t


def close_trade(t, px, status, ts):
    sign = 1 if t["dir"] == "long" else -1
    risk = abs(t["entry"] - t["sl"]) or 1e-12
    t.update(status=status, exit=px, closed=ts,
             r=round(sign * (px - t["entry"]) / risk, 3),
             pnl=round(sign * (px / t["entry"] - 1) * 100, 3))


def advance(t, ot, hh, ll, out):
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
            close_trade(t, t["sl"], "sl", ot + 60000)
        elif hit_tp:
            close_trade(t, t["tp"], "tp", ot + 60000)
        else:
            return
        if S["settings"]["n_close"]:
            ok = t["status"] == "tp"
            out.append(f"{'🏆' if ok else '❌'} #{t['id']} <b>{t['sym']}</b> {t['dir'].upper()} — "
                       f"{'TAKE PROFIT' if ok else 'STOP LOSS'}\n"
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
    for sym, ts in by.items():
        try:
            df = klines(sym, "1m", limit=1000, start=min(t["chk"] for t in ts))
        except Exception:
            continue
        for t in ts:
            for i, ot in enumerate(df["t"]):
                if ot < t["chk"]:
                    continue
                advance(t, ot, df["h"][i], df["l"][i], out)
                t["chk"] = ot + 60000
                if t["status"] not in ("pending", "open"):
                    break
            if t["status"] == "pending" and now - t["created"] > t["expiry"] * TF_MS[t["tf"]]:
                t["status"], t["closed"], t["note"] = "expired", int(now), "время вышло"
                out.append(f"⌛ #{t['id']} {t['sym']} — лимитка не исполнилась за {t['expiry']} свечей, снята")
    for m in out:
        notify(m)


# ----------------------------------------------------------------- скан
def scan(tfs=None, manual=False):
    cfg = S["settings"]
    tfs = tfs or cfg["tfs"]
    dirs = ["long", "short"] if cfg["dir"] == "both" else [cfg["dir"]]
    syms = universe()
    busy = {(t["sym"], t["tf"]) for t in active()}
    jobs = [(sym, tf) for tf in tfs for sym in syms if (sym, tf) not in busy]
    limit = cfg["liq"] + 10

    def work(job):
        sym, tf = job
        try:
            df = klines(sym, tf, limit=limit)
            if not df["t"] or time.time() * 1000 - (df["t"][-1] + TF_MS[tf]) > FRESH_MS:
                return None  # последняя свеча закрылась слишком давно
            res = [r for r in (detect(df, cfg, d) for d in dirs) if r]
            return (sym, tf, df, res[0]) if len(res) == 1 else None
        except Exception:
            return None

    with ThreadPoolExecutor(8) as ex:
        found = [x for x in ex.map(work, jobs) if x]
    new = 0
    for sym, tf, df, st in found:
        key = f"{sym}|{tf}|{st['dir']}|{df['t'][st['s']]}"
        if key in S["seen"]:
            continue
        if len(active()) >= cfg["max_open"]:
            break
        S["seen"][key] = int(time.time())
        t = make_trade(sym, tf, df, st, cfg)
        new += 1
        try:
            if cfg["chart"]:
                send_photo(owner(), make_chart(df, st, sym, tf, cfg), signal_text(t))
            else:
                send(owner(), signal_text(t))
        except Exception:
            traceback.print_exc()
    cut = time.time() - 3 * 86400
    S["seen"] = {k: v for k, v in S["seen"].items() if v > cut}
    if manual and owner():
        send(owner(), f"🔍 Проверено: {len(syms)} монет × {', '.join(tfs)} · новых сигналов: {new}\n"
                      f"(бот берёт sweep только на свече, закрывшейся за последние 5 минут)")
    return new


# ----------------------------------------------------------------- статистика
def calc(trs):
    if not trs:
        return None
    w = [t for t in trs if t["r"] > 0]
    lo = [t for t in trs if t["r"] <= 0]
    gw, gl = sum(t["r"] for t in w), -sum(t["r"] for t in lo)
    return {"n": len(trs), "w": len(w), "l": len(lo), "wr": len(w) / len(trs) * 100,
            "R": sum(t["r"] for t in trs), "avg": sum(t["r"] for t in trs) / len(trs),
            "pf": (gw / gl) if gl else float("inf"), "pnl": sum(t["pnl"] for t in trs)}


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
    pend = sum(1 for t in act if t["status"] == "pending")
    opn = len(act) - pend
    skipped = sum(1 for t in S["trades"] if t["status"] in ("cancelled", "expired")
                  and t.get("closed", 0) >= since)
    txt = f"📊 <b>Статистика · {name}</b>\n"
    if reset_ts:
        txt += f"🔄 с момента сброса: {fdt(reset_ts)}\n"
    txt += f"\n📈 Открытых сделок: {len(act)}\n"
    if not c:
        return txt + "\nЗакрытых сделок пока нет."
    pf = "∞" if c["pf"] == float("inf") else f"{c['pf']:.2f}"
    txt += (f"\n<b>Закрыто: {c['n']}</b>  (✅ {c['w']} / ❌ {c['l']})\n"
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
        ic = {"tp": "✅", "sl": "❌", "manual": "✋"}[t["status"]]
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


def open_page():
    act = sorted(active(), key=lambda t: t["id"])
    txt = f"📂 <b>Активные сделки: {len(act)}</b>\n"
    rows = []
    if not act:
        txt += "\nСейчас нет."
    for t in act:
        st = "⏳ лимитка" if t["status"] == "pending" else "📈 в позиции"
        rrs = f" · RR 1:{t['rr']:g}" if t.get("rr") else ""
        txt += (f"\n#{t['id']} <b>{t['sym']}</b> {t['dir'].upper()} {t['tf']} · {st}{rrs}\n"
                f"   вход {fp(t['entry'])} · SL {fp(t['sl'])} · TP {fp(t['tp'])}\n")
        rows.append([{"text": f"❌ Закрыть #{t['id']}", "callback_data": f"x:{t['id']}"}])
    rows.append([{"text": "🏠 Меню", "callback_data": "m"}])
    return txt, rows


# ----------------------------------------------------------------- меню
def main_menu():
    c = S["settings"]
    txt = (f"🤖 <b>Sweep · RR скринер</b>\n\n"
           f"Автоскан: {'🟢 включён' if S['scan_on'] else '⏸ пауза'}\n"
           f"TF: {', '.join(c['tfs'])} · монет: {c['top']} · {DIR_RU[c['dir']]}\n"
           f"Вход по закрытию sweep · SL за sweep · TP 1:{c['rr']:g}\n"
           f"Активных сделок: {len(active())}")
    rows = [
        [{"text": "📊 Статистика", "callback_data": "s:all"}, {"text": "📂 Открытые", "callback_data": "o"}],
        [{"text": "📜 История", "callback_data": "h:0"}, {"text": "⚙️ Настройки", "callback_data": "g:strat"}],
        [{"text": "🔍 Скан сейчас", "callback_data": "scan"},
         {"text": "⏸ Пауза" if S["scan_on"] else "▶️ Включить", "callback_data": "tog"}],
        [{"text": "ℹ️ О стратегии", "callback_data": "about"}],
    ]
    return txt, rows


def settings_page(group):
    items = [x for x in SPEC if x[3] == group]
    txt = "⚙️ <b>Настройки · " + ("стратегия" if group == "strat" else "бот") + "</b>\nНажми на параметр, чтобы изменить."
    btns = [{"text": f"{lbl}: {fval(k, S['settings'][k])}", "callback_data": f"c:{k}"}
            for k, lbl, _, _ in items]
    rows = [btns[i:i + 2] for i in range(0, len(btns), 2)]
    rows.append([{"text": "📐 Стратегия", "callback_data": "g:strat"},
                 {"text": "🤖 Бот", "callback_data": "g:bot"}])
    rows.append([{"text": "♻️ По умолчанию", "callback_data": "defq"}, {"text": "🏠 Меню", "callback_data": "m"}])
    return txt, rows


def option_page(key):
    lbl, opts, grp = SPEC_D[key]
    cur = S["settings"][key]
    if key in MULTI:
        txt = f"⚙️ <b>{lbl}</b>\nМожно выбрать несколько. Сейчас: {fval(key, cur)}"
        btns = [{"text": ("✅ " if o in cur else "▫️ ") + str(o), "callback_data": f"t:{key}:{i}"}
                for i, o in enumerate(opts)]
    else:
        txt = f"⚙️ <b>{lbl}</b>\nСейчас: {fval(key, cur)}"
        btns = [{"text": ("✔ " if o == cur else "") + fval(key, o), "callback_data": f"v:{key}:{i}"}
                for i, o in enumerate(opts)]
    rows = [btns[i:i + 3] for i in range(0, len(btns), 3)]
    rows.append([{"text": "◀️ Назад", "callback_data": f"g:{grp}"}])
    return txt, rows


ABOUT = ("ℹ️ <b>Стратегия</b>\n\n"
         "1. <b>Sweep</b> — свеча прокалывает хай/лой окна ликвидности и закрывается обратно за уровнем "
         "(возврат можно отключить).\n"
         "2. <b>Вход</b> — по закрытию этой свечи: после sweep лоя — LONG, после sweep хая — SHORT.\n"
         "3. <b>SL</b> — за экстремумом sweep (+ небольшой буфер).\n"
         "4. <b>TP</b> — по выбранному RR: 1:1, 1:1.5, 1:2, 1:3 и т.д.\n\n"
         "Таймфреймов можно включить несколько сразу. Сделки ведутся по минутным свечам "
         "(если в одной минуте задеты и SL и TP — считается стоп). Статистика — честная, без комиссий.")


def csv_bytes():
    sio = io.StringIO()
    w = csv.writer(sio)
    w.writerow(["id", "symbol", "dir", "tf", "entry", "sl", "tp", "exit", "result", "R", "pnl_pct", "closed"])
    for t in sorted(closed(), key=lambda t: t["id"]):
        w.writerow([t["id"], t["sym"], t["dir"], t["tf"], t["entry"], t["sl"], t["tp"], t["exit"],
                    t["status"], t["r"], t["pnl"], fdt(t["closed"])])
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
        elif d.startswith("g:"):
            show(chat, mid, *settings_page(d[2:]))
        elif d.startswith("c:"):
            show(chat, mid, *option_page(d[2:]))
        elif d.startswith("v:"):
            _, k, i = d.split(":")
            S["settings"][k] = SPEC_D[k][1][int(i)]
            _univ["key"] = None
            show(chat, mid, *option_page(k))
            note = "Сохранено"
        elif d.startswith("t:"):
            _, k, i = d.split(":")
            o = SPEC_D[k][1][int(i)]
            cur = list(S["settings"][k])
            if o in cur:
                if len(cur) > 1:
                    cur.remove(o)
                else:
                    note = "Нужен минимум один"
            else:
                cur.append(o)
            S["settings"][k] = [x for x in SPEC_D[k][1] if x in cur]
            show(chat, mid, *option_page(k))
        elif d == "defq":
            show(chat, mid, "Сбросить все настройки по умолчанию?",
                 [[{"text": "Да", "callback_data": "defy"}, {"text": "Нет", "callback_data": "g:strat"}]])
        elif d == "defy":
            S["settings"] = dict(DEFAULTS)
            _univ["key"] = None
            show(chat, mid, *settings_page("strat"))
            note = "Сброшено"
        elif d == "tog":
            S["scan_on"] = not S["scan_on"]
            show(chat, mid, *main_menu())
        elif d == "scan":
            note = "Сканирую…"
            tg("answerCallbackQuery", {"callback_query_id": q["id"], "text": note})
            note = None
            scan(manual=True)
        elif d == "about":
            show(chat, mid, ABOUT, [[{"text": "🏠 Меню", "callback_data": "m"}]])
        elif d.startswith("x:"):
            tid = int(d[2:])
            t = next((x for x in S["trades"] if x["id"] == tid), None)
            if t and t["status"] == "pending":
                t.update(status="cancelled", closed=int(time.time() * 1000), note="вручную")
            elif t and t["status"] == "open":
                px = float(bget("/api/v3/ticker/price", {"symbol": t["sym"]})["price"])
                close_trade(t, px, "manual", int(time.time() * 1000))
                send(chat, f"✋ #{t['id']} {t['sym']} закрыта вручную: {t['r']:+.2f}R · {t['pnl']:+.2f}%")
            show(chat, mid, *open_page())
    finally:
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
                for tf in S["settings"]["tfs"]:
                    cur = int(now * 1000) // TF_MS[tf] * TF_MS[tf]
                    if cur > lc.get(tf, 0) and now * 1000 >= cur + 4000:
                        lc[tf] = cur
                        due.append(tf)
                if due:
                    try:
                        n = scan(tfs=due)
                        print(f"[scan] {due}: новых сигналов {n}", flush=True)
                    except Exception:
                        print(f"[scan] ошибка {due}", flush=True)
                        traceback.print_exc()
            maybe_commit()
        except Exception as e:
            print(f"[loop] ошибка: {e}", flush=True)
            traceback.print_exc()
            time.sleep(5)
    maybe_commit(force=True)


if __name__ == "__main__":
    main()
