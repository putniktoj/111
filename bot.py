# -*- coding: utf-8 -*-
"""Telegram-бот «Первый час»: PMH/PML ретест, VWAP ретест, бегунок по 8 EMA."""
import datetime as dt
import html
import json
import os
import re
import subprocess
import time
import traceback
from zoneinfo import ZoneInfo

import pandas as pd
import requests

import strategy as S
from chart import render_chart

TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
ENV_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
RUN_MIN = float(os.environ.get("RUN_MINUTES", "325"))
LOCAL_TZ = ZoneInfo(os.environ.get("LOCAL_TZ", "Asia/Dushanbe"))
LOCAL_NAME = os.environ.get("LOCAL_NAME", "Душанбе")
STATE_FILE = "state.json"
API = f"https://api.telegram.org/bot{TOKEN}"
ET = S.ET
MAX_SIGNAL_AGE_MIN = 4
MAX_WATCH = 20

DEFAULT_WATCHLIST = ["NVDA", "AMD", "AMZN", "TSLA", "META", "GOOGL", "AAPL", "MSFT", "COIN", "NFLX"]


def log(*a):
    print(dt.datetime.utcnow().strftime("%H:%M:%S"), *a, flush=True)


# ───────────────────── состояние ─────────────────────

def load_state():
    st = {}
    if os.path.exists(STATE_FILE):
        try:
            st = json.load(open(STATE_FILE, encoding="utf-8"))
        except Exception:  # noqa: BLE001
            st = {}
    st.setdefault("offset", 0)
    st.setdefault("owner", None)
    st.setdefault("watchlist", list(DEFAULT_WATCHLIST))
    st.setdefault("settings", {})
    for k, v in S.DEFAULTS.items():
        st["settings"].setdefault(k, v)
    st.setdefault("trades", [])
    st.setdefault("sent", [])
    st.setdefault("awaiting", {})
    st.setdefault("last_briefing", "")
    st.setdefault("last_err_alert", 0)
    return st


def save_state(st):
    st["trades"] = st["trades"][-600:]
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATE_FILE)


def git_push():
    try:
        subprocess.run(["git", "add", STATE_FILE], check=False)
        if subprocess.run(["git", "diff", "--cached", "--quiet"]).returncode != 0:
            subprocess.run(["git", "commit", "-m", "state [skip ci]"], check=False)
            subprocess.run(["git", "pull", "--rebase", "--autostash"], check=False)
            subprocess.run(["git", "push"], check=False)
    except Exception as e:  # noqa: BLE001
        log("git push fail", e)


# ───────────────────── Telegram API ─────────────────────

def tg(method, data=None, files=None, timeout=30):
    try:
        r = requests.post(f"{API}/{method}", data=data, files=files, timeout=timeout)
        j = r.json()
    except Exception as e:  # noqa: BLE001
        log("tg error", method, e)
        return {"ok": False}
    if not j.get("ok"):
        log("tg not ok", method, str(j)[:200])
    return j


def send(chat, text, kb=None):
    d = {"chat_id": chat, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    if kb:
        d["reply_markup"] = json.dumps({"inline_keyboard": kb})
    return tg("sendMessage", d)


def send_photo(chat, png, caption):
    return tg("sendPhoto", {"chat_id": chat, "caption": caption, "parse_mode": "HTML"},
              files={"photo": ("chart.png", png, "image/png")}, timeout=60)


def edit_kb(chat, mid, kb):
    tg("editMessageReplyMarkup", {"chat_id": chat, "message_id": mid,
                                  "reply_markup": json.dumps({"inline_keyboard": kb})})


def owner_chat(st):
    return int(ENV_CHAT) if ENV_CHAT else st["owner"]


def authorized(st, chat):
    if ENV_CHAT:
        return str(chat) == ENV_CHAT
    if st["owner"] is None:
        st["owner"] = chat
    return chat == st["owner"]


def esc(x):
    return html.escape(str(x))


def ftime(ts):
    ts = pd.Timestamp(ts)
    return f"{ts.tz_convert(ET):%H:%M} ET ({ts.tz_convert(LOCAL_TZ):%H:%M} {LOCAL_NAME})"


# ───────────────────── меню / настройки ─────────────────────

MAIN_KB = [
    [{"text": "📊 Статус и уровни", "callback_data": "status"}, {"text": "📈 Статистика", "callback_data": "stats"}],
    [{"text": "📋 Список акций", "callback_data": "wl"}, {"text": "⚙️ Настройки", "callback_data": "settings"}],
    [{"text": "🧾 Сделки", "callback_data": "trades"}, {"text": "❓ Помощь", "callback_data": "help"}],
]

HELP = (
    "<b>Стратегия «первый час»</b> (9:30–10:30 ET)\n"
    "1) из списка берём самую сильную и самую слабую акцию (с учётом SPY)\n"
    "2) уровни: PMH, PML, PDH, PDL, психо\n"
    "3) 5м свеча ЗАКРЫЛАСЬ за PMH/PML → ждём ретест → вход после небольшого импульса\n"
    "4) стоп = 5м закрытие обратно за уровнем; цель = новый хай/лой дня (не A+ → ближайший уровень)\n"
    "5) остаток — по 3м закрытию за EMA8; нет лонгов под VWAP и шортов над VWAP\n\n"
    "<b>Команды</b>\n/add NVDA AMD — добавить\n/remove NVDA — убрать\n/list — список\n"
    "/status — уровни и расклад сейчас\n/chart NVDA — график с уровнями\n/stats — статистика\n"
    "/trades — последние сделки\n/settings — настройки\n/news 10:00 — не входить около новостей (ET)\n"
    "/news clear — очистить"
)

LABELS = {
    "window_min": "Окно входов", "pick_n": "Сильных/слабых", "min_rr": "Мин. R:R",
    "tol_pct": "Допуск ретеста", "use_psych": "Психо-уровни", "vwap_eth": "VWAP с премаркета",
    "allow_b": "Сделки не A+", "require_rs": "RS vs SPY обязателен", "direction": "Направление",
    "setup_pmh": "Сетап PMH/PML", "setup_vwap": "Сетап VWAP", "max_per_symbol": "Макс. на акцию/день",
    "scan_sec": "Скан каждые", "briefing": "Брифинг 9:20 ET",
}


def fmt_val(k, v):
    if isinstance(v, bool):
        return "вкл" if v else "выкл"
    return {"window_min": f"{v} мин", "pick_n": f"{v}+{v}", "min_rr": f"1:{v}", "tol_pct": f"{v}%",
            "scan_sec": f"{v} сек"}.get(k) or {"both": "лонг+шорт", "long": "лонг", "short": "шорт"}.get(v, str(v))


def settings_kb(st):
    kb = []
    for k in S.SETTING_OPTIONS:
        kb.append([{"text": f"{LABELS[k]}: {fmt_val(k, st['settings'][k])}", "callback_data": f"set:{k}"}])
    kb.append([{"text": "⬅️ Меню", "callback_data": "menu"}])
    return kb


def wl_kb(st):
    row, kb = [], []
    for s in st["watchlist"]:
        row.append({"text": f"❌ {s}", "callback_data": f"rm:{s}"})
        if len(row) == 3:
            kb.append(row)
            row = []
    if row:
        kb.append(row)
    kb.append([{"text": "➕ Добавить акции", "callback_data": "add"}, {"text": "⬅️ Меню", "callback_data": "menu"}])
    return kb


# ───────────────────── статистика ─────────────────────

def stats_text(st):
    tr = st["trades"]
    closed = [t for t in tr if t["status"] == "closed"]
    opened = [t for t in tr if t["status"] in ("open", "tp_hit")]
    wins = [t for t in closed if (t["r_total"] or 0) > 0]
    loss = [t for t in closed if (t["r_total"] or 0) <= 0]
    tot = sum(t["r_total"] or 0 for t in closed)
    wr = len(wins) / len(closed) * 100 if closed else 0
    s = (f"📈 <b>Статистика</b>\nОткрытых: {len(opened)}\nЗакрытых: {len(closed)}  "
         f"(➕ {len(wins)} / ➖ {len(loss)})\nWinrate: {wr:.0f}%\nСумма: {tot:+.2f} R"
         + (f"  (средняя {tot / len(closed):+.2f} R)" if closed else ""))
    for g in ("A+", "B"):
        cg = [t for t in closed if t["grade"] == g]
        if cg:
            w = sum(1 for t in cg if (t["r_total"] or 0) > 0)
            s += f"\n{g}: {w}/{len(cg)}, {sum(t['r_total'] or 0 for t in cg):+.2f} R"
    s += "\n<i>R считается по акции (не по опциону); бегунок учитывается как 20% позиции.</i>"
    return s


def trades_text(st):
    if not st["trades"]:
        return "Сделок пока нет."
    out = ["🧾 <b>Последние сделки</b>"]
    for t in st["trades"][-8:][::-1]:
        icon = {"open": "⏳", "tp_hit": "🎯", "closed": "✅" if (t["r_total"] or 0) > 0 else "❌"}[t["status"]]
        r = f" {t['r_total']:+.2f}R" if t["r_total"] is not None else ""
        out.append(f"{icon} {t['day'][5:]} {t['symbol']} {t['side']} {t['setup']} {t['grade']} @ {t['entry']:.2f}{r}")
    return "\n".join(out)


# ───────────────────── отчёты ─────────────────────

def ref_cut(frames, now):
    spy = frames.get("SPY")
    ref = spy if spy is not None and len(spy) else next(iter(frames.values()))
    last = ref.index[-1]
    cut = last + S.M1
    if last.date() == now.date():
        cut = min(cut, now.floor("min"))
    return last.date(), cut


def build_all(frames, wl, day, cut, cfg):
    levels, preps = {}, {}
    for s in wl:
        if s in frames:
            lv = S.compute_levels(s, frames[s], day)
            if lv:
                levels[s] = lv
    for s in list(levels) + ["SPY"]:
        if s in frames:
            p = S.prep_day(frames[s], day, cut, cfg["vwap_eth"])
            if p is not None:
                preps[s] = p
    return levels, preps


def status_report(st):
    cfg = st["settings"]
    now = pd.Timestamp(dt.datetime.now(ET))
    frames = S.fetch_all(st["watchlist"] + ["SPY"])
    day, cut = ref_cut(frames, now)
    levels, preps = build_all(frames, st["watchlist"], day, cut, cfg)
    if not levels:
        return "Нет данных премаркета/прошлого дня (рынок закрыт или тикеры без данных)."
    rows, spy_so = S.rank_all(preps, levels, cfg)
    strong, weak = S.pick(rows, cfg)
    lag = (now - (frames["SPY"].index[-1] + S.M1)).total_seconds() / 60 if "SPY" in frames else 0
    out = [f"📊 <b>Статус</b> · данные за {day}, последняя свеча {S.hhmm(cut - S.M1)} ET"
           + (f"\n⚠️ данные отстают на {lag:.0f} мин" if lag > 4 and now.date() == day else "")]
    out.append(f"SPY с открытия: {spy_so:+.2f}%")
    lines = ["SYM    цена   %пр.  RS   PMH     PML     PDH     PDL"]
    for s, lv in levels.items():
        r = rows.get(s)
        mark = "▲" if r and r["bias"] == 1 else ("▼" if r and r["bias"] == -1 else "·")
        lines.append(f"{s:<6}{(r['last'] if r else 0):>7.2f}{(r['pct'] if r else 0):>+6.1f}{(r['rs'] if r else 0):>+5.1f}{mark}"
                     f"{lv.pmh:>8.2f}{lv.pml:>8.2f}{lv.pdh:>8.2f}{lv.pdl:>8.2f}")
    out.append("<pre>" + "\n".join(lines) + "</pre>")
    out.append("▲ 5м закрытие выше PMH · ▼ ниже PML · · внутри диапазона (не торгуем)")
    out.append(f"💪 Сильные: {', '.join(strong) or '—'}\n🩸 Слабые: {', '.join(weak) or '—'}")
    return "\n".join(out)


def briefing_text(levels, rows):
    lines = ["SYM    пр.закр  PMH     PML     PDH     PDL    гэп%"]
    for s, lv in levels.items():
        pmid = (lv.pmh + lv.pml) / 2
        lines.append(f"{s:<6}{lv.prev_close:>8.2f}{lv.pmh:>8.2f}{lv.pml:>8.2f}{lv.pdh:>8.2f}{lv.pdl:>8.2f}"
                     f"{(pmid / lv.prev_close - 1) * 100:>+6.1f}")
    return ("🌅 <b>Уровни перед открытием</b> (9:30 ET)\n<pre>" + "\n".join(lines) + "</pre>"
            "Торгуем только после 5м закрытия за PMH/PML.")


def send_chart(chat, st, sym):
    cfg = st["settings"]
    now = pd.Timestamp(dt.datetime.now(ET))
    frames = S.fetch_all([sym, "SPY"])
    if sym not in frames:
        send(chat, f"Нет данных по {esc(sym)}.")
        return
    day, cut = ref_cut(frames, now)
    lv = S.compute_levels(sym, frames[sym], day)
    p = S.prep_day(frames[sym], day, cut, cfg["vwap_eth"])
    if not lv or p is None:
        send(chat, "Недостаточно данных (нужен премаркет и прошлый день).")
        return
    png = render_chart(p, lv, None, f"{sym} · уровни на {day}")
    if not png:
        send(chat, "Слишком мало свечей для графика.")
        return
    cap = (f"<b>{esc(sym)}</b> {day}\nPMH {lv.pmh:.2f} · PML {lv.pml:.2f}\nPDH {lv.pdh:.2f} · PDL {lv.pdl:.2f}"
           f"\nVWAP {p.vwap.iloc[-1]:.2f}")
    send_photo(chat, png, cap)


# ───────────────────── алерты по сделкам ─────────────────────

def alert_text(tr, last_px):
    long_ = tr["side"] == "long"
    head = (f"{'🟢 LONG' if long_ else '🔴 SHORT'} <b>{esc(tr['symbol'])}</b> · "
            f"{'ретест PMH/PML' if tr['setup'] == 'PMH' else 'ретест VWAP'} · <b>{tr['grade']}</b>"
            + (" · ДВОЙНОЙ" if tr["double"] else ""))
    stop_txt = (f"5м закрытие {'ниже' if long_ else 'выше'} {tr['stop_level']:.2f}"
                if tr["stop_type"] == "level" else f"5м закрытие {'ниже' if long_ else 'выше'} VWAP (~{tr['stop_level']:.2f})")
    body = (f"{head}\n🕒 {ftime(tr['entry_time'])}\n"
            f"Вход: <b>{tr['entry']:.2f}</b>   Цель: <b>{tr['target']:.2f}</b> ({esc(tr['target_name'])})\n"
            f"Стоп: {stop_txt}\nR:R ≈ 1:{tr['rr']:.1f}   Остаток: 3м close {'под' if long_ else 'над'} EMA8\n")
    if last_px and abs(last_px - tr["entry"]) / tr["entry"] > 0.0005:
        body += f"Цена сейчас: {last_px:.2f}\n"
    body += "\n<b>Почему:</b>\n" + "\n".join(f"{i}. {esc(w)}" for i, w in enumerate(tr["why"], 1))
    return head, body


def notify_trade_event(chat, tr, ev):
    sym, side = tr["symbol"], tr["side"]
    for e in ev:
        if e == "tp":
            send(chat, f"🎯 <b>{esc(sym)}</b> {side}: цель {tr['target']:.2f} достигнута ({ftime(tr['tp_time'])}).\n"
                       f"Закрой основную часть ({int(S.TP_FRACTION * 100)}%), остаток держи до 3м закрытия за EMA8. "
                       f"R по цели: {tr['r_tp']:+.2f}")
        elif e == "stop":
            send(chat, f"❌ <b>{esc(sym)}</b> {side}: стоп — 5м закрытие за уровнем ({ftime(tr['exit_time'])}), "
                       f"выход ≈ {tr['exit_px']:.2f}. Итог: {tr['r_total']:+.2f} R")
        elif e == "runner":
            send(chat, f"🏁 <b>{esc(sym)}</b> {side}: бегунок закрыт по EMA8 ({ftime(tr['exit_time'])}) ≈ {tr['exit_px']:.2f}.\n"
                       f"Итог сделки: {tr['r_total']:+.2f} R")
        elif e == "eod":
            send(chat, f"🔔 <b>{esc(sym)}</b> {side}: сделка закрыта в конце сессии ≈ {tr['exit_px'] or 0:.2f}. "
                       f"Итог: {tr['r_total']:+.2f} R")


# ───────────────────── главный скан ─────────────────────

def scan_cycle(st):
    cfg = st["settings"]
    now = pd.Timestamp(dt.datetime.now(ET))
    if now.weekday() >= 5:
        return
    day = now.date()
    open_ts = S.ts_of(day, S.T_OPEN)
    win_end = open_ts + pd.Timedelta(minutes=cfg["window_min"])
    live = [t for t in st["trades"] if t["status"] in ("open", "tp_hit")]
    in_window = open_ts <= now < win_end
    brief = (cfg["briefing"] and S.ts_of(day, dt.time(9, 20)) <= now < open_ts
             and st["last_briefing"] != str(day))
    if not (in_window or live or brief):
        return
    chat = owner_chat(st)
    if not chat:
        return
    syms = list(dict.fromkeys(st["watchlist"] + ["SPY"] + [t["symbol"] for t in live]))
    frames = S.fetch_all(syms)
    cut = now.floor("min")

    # 1) сопровождение открытых сделок
    for tr in live:
        if tr["symbol"] in frames:
            ev = S.update_trade(tr, frames[tr["symbol"]], now, cfg)
            if ev:
                notify_trade_event(chat, tr, ev)
    save_state(st)

    levels, preps = build_all(frames, st["watchlist"], day, cut, cfg)

    # 2) брифинг
    if brief and levels:
        send(chat, briefing_text(levels, None))
        st["last_briefing"] = str(day)
        save_state(st)

    if not in_window or not levels:
        return

    # 3) свежесть данных
    spy = frames.get("SPY")
    lag = (now - (spy.index[-1] + S.M1)).total_seconds() / 60 if spy is not None else 99
    if lag > 5:
        if time.time() - st["last_err_alert"] > 1800:
            send(chat, f"⚠️ Данные Yahoo отстают на {lag:.0f} мин — новые сигналы приостановлены, пока не обновятся.")
            st["last_err_alert"] = time.time()
        return

    rows, spy_so = S.rank_all(preps, levels, cfg)
    strong, weak = S.pick(rows, cfg)
    log("strong", strong, "weak", weak)
    st["sent"] = [k for k in st["sent"] if k.startswith(str(day))]
    plan = []
    if cfg["direction"] in ("both", "long"):
        plan += [(s, 1) for s in strong]
    if cfg["direction"] in ("both", "short"):
        plan += [(s, -1) for s in weak]
    kinds = (["PMH"] if cfg["setup_pmh"] else []) + (["VWAP"] if cfg["setup_vwap"] else [])
    for sym, side in plan:
        name = "long" if side > 0 else "short"
        if any(t["symbol"] == sym and t["status"] in ("open", "tp_hit") for t in st["trades"]):
            continue
        if sum(1 for t in st["trades"] if t["day"] == str(day) and t["symbol"] == sym and t["side"] == name) >= cfg["max_per_symbol"]:
            continue
        p, lv = preps[sym], levels[sym]
        for kind in kinds:
            sigs = [x for x in S.replay(p, lv, side, kind, cfg)
                    if x["entry_time"] >= cut - pd.Timedelta(minutes=MAX_SIGNAL_AGE_MIN)]
            if not sigs:
                continue
            sig = sigs[-1]
            key = f"{day}|{sym}|{kind}|{name}|{sig['entry_time'].isoformat()}"
            if key in st["sent"]:
                continue
            st["sent"].append(key)
            nb = S.in_news_blackout(sig["entry_time"], cfg)
            if nb:
                log("news blackout", sym, nb)
                continue
            tr, why_not = S.build_trade(sym, sig, lv, p, cfg, rows[sym], spy_so, preps.get("SPY"))
            if tr is None:
                log("skip", sym, kind, why_not)
                continue
            st["trades"].append(tr)
            save_state(st)
            head, body = alert_text(tr, rows[sym]["last"])
            png = render_chart(p, lv, tr, f"{sym} · {name.upper()} · {kind} · {tr['grade']}")
            if png and len(body) <= 1000:
                send_photo(chat, png, body)
            else:
                if png:
                    send_photo(chat, png, head)
                send(chat, body)
            break


# ───────────────────── обработка команд ─────────────────────

def parse_tickers(text):
    return [t for t in re.findall(r"[A-Za-z][A-Za-z.\-]{0,5}", text.upper()) if t not in ("ADD", "REMOVE")]


def add_tickers(chat, st, tickers):
    msgs = []
    new = [t for t in dict.fromkeys(tickers) if t not in st["watchlist"]]
    if len(st["watchlist"]) + len(new) > MAX_WATCH:
        send(chat, f"Максимум {MAX_WATCH} акций (лимиты Yahoo и скорость скана).")
        return
    for t in new:
        try:
            fr = S.fetch_all([t], retries=2)
        except Exception:  # noqa: BLE001
            msgs.append(f"❌ {t}: нет данных")
            continue
        d = fr.get(t)
        if d is None or len(d) < 60:
            msgs.append(f"❌ {t}: нет данных")
            continue
        reg = d.between_time("09:30", "15:59")
        dv = reg.groupby(reg.index.date).Volume.sum().median() if len(reg) else 0
        st["watchlist"].append(t)
        warn = " ⚠️ низкая ликвидность — стратегия для ликвидных" if dv < 5_000_000 else ""
        msgs.append(f"✅ {t} добавлена (объём/день ≈ {dv / 1e6:.1f}M){warn}")
    for t in tickers:
        if t in st["watchlist"] and t not in new:
            msgs.append(f"ℹ️ {t} уже в списке")
    save_state(st)
    send(chat, "\n".join(msgs) or "Нечего добавлять.", wl_kb(st))


def handle_command(st, chat, text):
    cmd, _, arg = text.partition(" ")
    cmd = cmd.split("@")[0].lower()
    arg = arg.strip()
    if cmd in ("/start", "/menu"):
        send(chat, "👋 Бот стратегии первого часа. Выбирай:", MAIN_KB)
    elif cmd == "/help":
        send(chat, HELP, MAIN_KB)
    elif cmd == "/list":
        send(chat, "📋 <b>Список</b> (" + str(len(st["watchlist"])) + "): " + ", ".join(st["watchlist"]), wl_kb(st))
    elif cmd == "/add":
        tk = parse_tickers(arg)
        if tk:
            add_tickers(chat, st, tk)
        else:
            st["awaiting"][str(chat)] = "add"
            send(chat, "Пришли тикеры через пробел (например: TSLA PLTR).")
    elif cmd == "/remove":
        tk = parse_tickers(arg)
        st["watchlist"] = [s for s in st["watchlist"] if s not in tk]
        save_state(st)
        send(chat, "Список: " + ", ".join(st["watchlist"]), wl_kb(st))
    elif cmd == "/settings":
        send(chat, "⚙️ Нажми на параметр — значение переключится.", settings_kb(st))
    elif cmd == "/stats":
        send(chat, stats_text(st), MAIN_KB)
    elif cmd == "/trades":
        send(chat, trades_text(st), MAIN_KB)
    elif cmd == "/status":
        send(chat, status_report(st), MAIN_KB)
    elif cmd == "/chart":
        tk = parse_tickers(arg)
        if tk:
            send_chart(chat, st, tk[0])
        else:
            send(chat, "Пример: /chart NVDA")
    elif cmd == "/news":
        cfg = st["settings"]
        if arg.lower() == "clear":
            cfg["news_times"] = []
        elif re.fullmatch(r"\d{1,2}:\d{2}", arg):
            if arg not in cfg["news_times"]:
                cfg["news_times"].append(arg)
        save_state(st)
        send(chat, f"Новости (ET): {', '.join(cfg['news_times']) or 'нет'}\n"
                   f"Не входим за {cfg['news_before_min']} мин до и {cfg['news_after_min']} мин после. "
                   f"Календарь бот сам не знает — добавляй время вручную: /news 10:00")
    else:
        send(chat, "Не знаю такую команду. /help", MAIN_KB)


def handle_callback(st, cq):
    chat = cq["message"]["chat"]["id"]
    mid = cq["message"]["message_id"]
    data = cq["data"]
    tg("answerCallbackQuery", {"callback_query_id": cq["id"]})
    if data == "menu":
        send(chat, "Меню:", MAIN_KB)
    elif data == "help":
        send(chat, HELP, MAIN_KB)
    elif data == "wl":
        send(chat, "📋 <b>Список</b> (" + str(len(st["watchlist"])) + "): " + ", ".join(st["watchlist"]), wl_kb(st))
    elif data == "add":
        st["awaiting"][str(chat)] = "add"
        send(chat, "Пришли тикеры через пробел (например: TSLA PLTR).")
    elif data.startswith("rm:"):
        s = data[3:]
        if s in st["watchlist"]:
            st["watchlist"].remove(s)
            save_state(st)
        edit_kb(chat, mid, wl_kb(st))
    elif data == "settings":
        send(chat, "⚙️ Нажми на параметр — значение переключится.", settings_kb(st))
    elif data.startswith("set:"):
        k = data[4:]
        opts = S.SETTING_OPTIONS.get(k)
        if opts:
            cur = st["settings"][k]
            st["settings"][k] = opts[(opts.index(cur) + 1) % len(opts)] if cur in opts else opts[0]
            save_state(st)
            edit_kb(chat, mid, settings_kb(st))
    elif data == "stats":
        send(chat, stats_text(st), MAIN_KB)
    elif data == "trades":
        send(chat, trades_text(st), MAIN_KB)
    elif data == "status":
        send(chat, status_report(st), MAIN_KB)


def handle_update(st, u):
    if "callback_query" in u:
        cq = u["callback_query"]
        if authorized(st, cq["message"]["chat"]["id"]):
            handle_callback(st, cq)
        return
    m = u.get("message")
    if not m or "text" not in m:
        return
    chat, text = m["chat"]["id"], m["text"].strip()
    if not authorized(st, chat):
        send(chat, "⛔ Нет доступа.")
        return
    if text.startswith("/"):
        st["awaiting"].pop(str(chat), None)
        handle_command(st, chat, text)
    elif st["awaiting"].get(str(chat)) == "add":
        st["awaiting"].pop(str(chat), None)
        tk = parse_tickers(text)
        add_tickers(chat, st, tk) if tk else send(chat, "Не вижу тикеров.")


def main():
    st = load_state()
    tg("deleteWebhook")
    deadline = time.time() + RUN_MIN * 60
    next_scan, last_push = 0.0, time.time()
    log("bot started; watchlist:", st["watchlist"])
    while time.time() < deadline:
        wait = int(max(1, min(20, next_scan - time.time())))
        j = tg("getUpdates", {"offset": st["offset"], "timeout": wait,
                              "allowed_updates": json.dumps(["message", "callback_query"])}, timeout=wait + 15)
        for u in j.get("result", []):
            st["offset"] = u["update_id"] + 1
            try:
                handle_update(st, u)
            except Exception as e:  # noqa: BLE001
                log("handler error", e, traceback.format_exc())
                c = (u.get("message") or u.get("callback_query", {}).get("message") or {}).get("chat", {}).get("id")
                if c:
                    send(c, f"⚠️ Ошибка: {esc(str(e)[:200])}")
            save_state(st)
        if time.time() >= next_scan:
            try:
                scan_cycle(st)
            except Exception as e:  # noqa: BLE001
                log("scan error", e, traceback.format_exc())
                chat = owner_chat(st)
                if chat and time.time() - st["last_err_alert"] > 1800:
                    send(chat, f"⚠️ Ошибка скана: {esc(str(e)[:250])}")
                    st["last_err_alert"] = time.time()
            save_state(st)
            next_scan = time.time() + st["settings"]["scan_sec"]
        if time.time() - last_push > 900:
            git_push()
            last_push = time.time()
    save_state(st)
    git_push()
    log("run finished")


if __name__ == "__main__":
    main()
