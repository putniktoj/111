# -*- coding: utf-8 -*-
"""
Стратегия «первый час» (PMH/PML ретест + VWAP ретест + выход по 8 EMA).
Вся логика здесь, без Telegram.
"""
from __future__ import annotations

import datetime as dt
import math
import time
from dataclasses import dataclass
from typing import Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

ET = ZoneInfo("America/New_York")
T_OPEN = dt.time(9, 30)
T_CLOSE = dt.time(16, 0)
M1 = pd.Timedelta(minutes=1)
M3 = pd.Timedelta(minutes=3)
M5 = pd.Timedelta(minutes=5)

MIN_RISK_PCT = 0.0015   # минимальный «риск» для расчёта R (0.15% цены)
TP_FRACTION = 0.8       # доля позиции, закрываемая на цели (остаток = бегунок по EMA8)
EMA_SPAN = 8
PSYCH_NEAR = 0.006      # психо-уровень учитывается, если он ближе 0.6% к PMH/PML

DEFAULTS = {
    "window_min": 60,        # окно входов после открытия (60/90 мин)
    "pick_n": 1,             # сколько самых сильных и самых слабых брать
    "min_rr": 2.0,           # минимальный R:R
    "tol_pct": 0.10,         # допуск «касания» уровня при ретесте, %
    "use_psych": True,
    "vwap_eth": True,        # VWAP считается с премаркета (как на TradingView с ext. hours)
    "allow_b": True,         # разрешить сделки не A+ (цель = ближайший уровень PDH/PDL)
    "require_rs": True,      # сильная/слабая акция должна быть сильнее/слабее SPY
    "direction": "both",     # both / long / short
    "setup_pmh": True,
    "setup_vwap": True,
    "max_per_symbol": 1,
    "scan_sec": 60,
    "briefing": True,
    "retest_wait_min": 15,   # сколько ждать отскок после касания уровня
    "news_before_min": 3,
    "news_after_min": 2,
    "news_times": [],        # ["10:00"] — время новостей по ET
}

SETTING_OPTIONS = {
    "window_min": [60, 90],
    "pick_n": [1, 2, 3],
    "min_rr": [1.5, 2.0, 3.0, 5.0],
    "tol_pct": [0.05, 0.10, 0.20],
    "use_psych": [True, False],
    "vwap_eth": [True, False],
    "allow_b": [True, False],
    "require_rs": [True, False],
    "direction": ["both", "long", "short"],
    "setup_pmh": [True, False],
    "setup_vwap": [True, False],
    "max_per_symbol": [1, 2, 3],
    "scan_sec": [30, 60, 120],
    "briefing": [True, False],
}


# ───────────────────────── ДАННЫЕ ─────────────────────────

def ts_of(day: dt.date, t: dt.time) -> pd.Timestamp:
    return pd.Timestamp(dt.datetime.combine(day, t, tzinfo=ET))


def hhmm(ts) -> str:
    return pd.Timestamp(ts).tz_convert(ET).strftime("%H:%M")


def _norm(d: pd.DataFrame) -> pd.DataFrame:
    need = {"Open", "High", "Low", "Close"}
    if not need.issubset(set(d.columns)):
        return pd.DataFrame()
    d = d.copy()
    if "Volume" not in d.columns:
        d["Volume"] = 0.0
    d = d[["Open", "High", "Low", "Close", "Volume"]]
    d = d.dropna(subset=["Open", "High", "Low", "Close"])
    if d.empty:
        return d
    idx = d.index
    if idx.tz is None:
        idx = idx.tz_localize("UTC")
    d.index = idx.tz_convert(ET)
    d = d[~d.index.duplicated(keep="last")].sort_index()
    d["Volume"] = d["Volume"].fillna(0).astype(float)
    return d


def split_frames(raw, symbols):
    out = {}
    if raw is None or len(raw) == 0:
        return out
    cols = raw.columns
    if isinstance(cols, pd.MultiIndex):
        l0 = set(cols.get_level_values(0))
        l1 = set(cols.get_level_values(1))
        for s in symbols:
            if s in l0:
                d = raw[s]
            elif s in l1:
                d = raw.xs(s, axis=1, level=1)
            else:
                continue
            d = _norm(d)
            if len(d):
                out[s] = d
    else:
        d = _norm(raw)
        if len(d) and len(symbols) == 1:
            out[symbols[0]] = d
    return out


def fetch_all(symbols, retries: int = 3):
    """Минутные свечи (с премаркетом) за 5 дней для всех тикеров одним запросом."""
    import yfinance as yf
    symbols = list(dict.fromkeys(symbols))
    last_err = None
    for i in range(retries):
        try:
            raw = yf.download(
                tickers=symbols, period="5d", interval="1m", prepost=True,
                group_by="ticker", auto_adjust=False, progress=False, threads=True,
            )
            frames = split_frames(raw, symbols)
            if frames:
                return frames
            last_err = "пустой ответ Yahoo"
        except Exception as e:  # noqa: BLE001
            last_err = e
        time.sleep(2 + 3 * i)
    raise RuntimeError(f"нет данных Yahoo: {last_err}")


# ───────────────────────── УРОВНИ ─────────────────────────

@dataclass
class Levels:
    symbol: str
    day: dt.date
    pmh: float
    pml: float
    pdh: float
    pdl: float
    prev_close: float
    open_px: Optional[float]
    psych_up: Optional[float]
    psych_dn: Optional[float]


def psych_step(p: float) -> float:
    if p < 20:
        return 1
    if p < 100:
        return 5
    if p < 500:
        return 10
    return 50


def compute_levels(sym: str, df: pd.DataFrame, day: dt.date) -> Optional[Levels]:
    today = df[df.index.date == day]
    if today.empty:
        return None
    pm = today.between_time("04:00", "09:29")
    if pm.empty:
        return None
    prev_reg = None
    for d in sorted({x for x in df.index.date if x < day}, reverse=True):
        r = df[df.index.date == d].between_time("09:30", "15:59")
        if len(r) >= 30:
            prev_reg = r
            break
    if prev_reg is None:
        return None
    reg = today.between_time("09:30", "15:59")
    pmh, pml = float(pm.High.max()), float(pm.Low.min())
    step = psych_step(pmh)
    up = math.ceil(pmh / step - 1e-9) * step
    dn = math.floor(pml / step + 1e-9) * step
    return Levels(
        symbol=sym, day=day, pmh=pmh, pml=pml,
        pdh=float(prev_reg.High.max()), pdl=float(prev_reg.Low.min()),
        prev_close=float(prev_reg.Close.iloc[-1]),
        open_px=float(reg.Open.iloc[0]) if len(reg) else None,
        psych_up=up if (up - pmh) / pmh <= PSYCH_NEAR else None,
        psych_dn=dn if (pml - dn) / pml <= PSYCH_NEAR else None,
    )


@dataclass
class Prep:
    d1: pd.DataFrame
    d3: pd.DataFrame
    d5: pd.DataFrame
    vwap: pd.Series
    ema3: pd.Series


_AGG = {"Open": "first", "High": "max", "Low": "min", "Close": "last", "Volume": "sum"}


def prep_day(df: pd.DataFrame, day: dt.date, cut: pd.Timestamp, vwap_eth: bool) -> Optional[Prep]:
    """Только ЗАВЕРШЁННЫЕ свечи (< cut). 3м/5м свечи — тоже только завершённые."""
    d = df[(df.index.date == day) & (df.index < cut)]
    d = d.between_time("04:00", "19:59")
    if d.empty:
        return None
    tp = (d.High + d.Low + d.Close) / 3
    vol = d.Volume
    base_idx = d.index if vwap_eth else d.between_time("09:30", "19:59").index
    if len(base_idx):
        pv = (tp.loc[base_idx] * vol.loc[base_idx]).cumsum()
        cv = vol.loc[base_idx].cumsum()
        vw = pv / cv.replace(0, np.nan)
        vwap = vw.reindex(d.index).ffill()
    else:
        vwap = pd.Series(np.nan, index=d.index)

    def rs(rule, width):
        x = d.resample(rule).agg(_AGG).dropna(subset=["Open"])
        return x[x.index + width <= cut]

    d3, d5 = rs("3min", M3), rs("5min", M5)
    ema3 = d3.Close.ewm(span=EMA_SPAN, adjust=False).mean() if len(d3) else pd.Series(dtype=float)
    return Prep(d1=d, d3=d3, d5=d5, vwap=vwap, ema3=ema3)


# ───────────────────── РЕЙТИНГ СИЛЫ/СЛАБОСТИ ─────────────────────

def rank_all(preps: dict, levels: dict, cfg: dict):
    if not levels:
        return {}, 0.0
    day = next(iter(levels.values())).day
    open_ts = ts_of(day, T_OPEN)
    spy_so = 0.0
    sp = preps.get("SPY")
    if sp is not None:
        r = sp.d1[sp.d1.index >= open_ts]
        if len(r):
            spy_so = (float(r.Close.iloc[-1]) / float(r.Open.iloc[0]) - 1) * 100
    rows = {}
    for s, lv in levels.items():
        p = preps.get(s)
        if p is None:
            continue
        reg = p.d1[p.d1.index >= open_ts]
        if reg.empty:
            continue
        last = float(reg.Close.iloc[-1])
        so = (last / float(reg.Open.iloc[0]) - 1) * 100
        d5 = p.d5[p.d5.index >= open_ts]
        c5 = float(d5.Close.iloc[-1]) if len(d5) else None
        bias = 0
        if c5 is not None:
            bias = 1 if c5 > lv.pmh else (-1 if c5 < lv.pml else 0)
        rows[s] = dict(last=last, pct=(last / lv.prev_close - 1) * 100,
                       rs=so - spy_so, bias=bias, c5=c5)
    return rows, spy_so


def pick(rows: dict, cfg: dict):
    n = int(cfg["pick_n"])
    rq = cfg["require_rs"]
    strong = [s for s, r in rows.items() if r["bias"] == 1 and (r["rs"] > 0 or not rq)]
    weak = [s for s, r in rows.items() if r["bias"] == -1 and (r["rs"] < 0 or not rq)]
    strong.sort(key=lambda s: -rows[s]["pct"])
    weak.sort(key=lambda s: rows[s]["pct"])
    return strong[:n], weak[:n]


# ───────────────────── ПОИСК СЕТАПОВ (replay) ─────────────────────

def replay(p: Prep, lv: Levels, side: int, kind: str, cfg: dict) -> list:
    """
    side: +1 лонг / -1 шорт;  kind: 'PMH' (ретест PMH/PML) или 'VWAP'.
    Шаги стратегии:
      1) 5м свеча ЗАКРЫЛАСЬ за уровнем (фитиль не считается);
      2) цена вернулась к уровню (ретест);
      3) вход только после небольшого импульса (закрытие 1м свечи за экстремумом ретест-свечи);
      4) 5м закрытие обратно за уровнем = сетап отменён (это же стоп);
      5) нельзя лонг под VWAP / шорт над VWAP.
    """
    tol = cfg["tol_pct"] / 100.0
    day = lv.day
    open_ts = ts_of(day, T_OPEN)
    win_end = open_ts + pd.Timedelta(minutes=cfg["window_min"])
    d1 = p.d1[p.d1.index >= open_ts]
    if d1.empty:
        return []
    if kind == "PMH":
        lvl = pd.Series(lv.pmh if side > 0 else lv.pml, index=p.d1.index)
        pre = pd.Series(True, index=p.d1.index)
    else:
        lvl = p.vwap
        pre = (lvl >= lv.pmh * (1 - tol)) if side > 0 else (lvl <= lv.pml * (1 + tol))
    d5 = p.d5
    wait = pd.Timedelta(minutes=cfg["retest_wait_min"])
    out, state = [], 0
    c_start = c_end = c_close = touch_t = touch_ext = extreme = None
    for t, b in d1.iterrows():
        L = lvl.get(t, np.nan)
        if L is None or np.isnan(L) or not bool(pre.get(t, False)):
            state = 0
            continue
        end = t + M1
        if end.minute % 5 == 0:
            s5 = end - M5
            if s5 in d5.index:
                c5 = float(d5.at[s5, "Close"])
                if side * (c5 - L) > 0:
                    if state == 0:
                        state, c_start, c_end, c_close = 1, s5, end, c5
                elif side * (c5 - L) < 0:
                    state = 0
        if state >= 1 and t >= c_end:
            touched = (b.Low <= L * (1 + tol)) if side > 0 else (b.High >= L * (1 - tol))
            vw = p.vwap.get(t, np.nan)
            if state == 1:
                if touched:
                    state, touch_t = 2, t
                    touch_ext = float(b.High if side > 0 else b.Low)
                    extreme = float(b.Low if side > 0 else b.High)
            else:
                if touched:
                    touch_t = t
                    touch_ext = float(b.High if side > 0 else b.Low)
                    extreme = min(extreme, float(b.Low)) if side > 0 else max(extreme, float(b.High))
                else:
                    mom = side * (b.Close - touch_ext) > 0 and side * (b.Close - L) > 0
                    vok = bool(np.isnan(vw)) or side * (b.Close - vw) > 0
                    if mom and vok:
                        if open_ts <= t < win_end:
                            out.append(dict(
                                kind=kind, side=side, t=t, entry_time=end,
                                entry=float(b.Close), level=float(L),
                                extreme=extreme, touch_t=touch_t,
                                c_start=c_start, c_end=c_end, c_close=c_close,
                                vwap=None if np.isnan(vw) else float(vw)))
                        state = 0
                    elif t - touch_t > wait:
                        state = 1
    return out


# ───────────────────── ПОСТРОЕНИЕ СДЕЛКИ ─────────────────────

def build_trade(sym, sig, lv: Levels, p: Prep, cfg: dict, row: dict,
                spy_so: float, spy_p: Optional[Prep]):
    """Возвращает (trade|None, причина_отказа)."""
    side, kind, entry, t = sig["side"], sig["kind"], sig["entry"], sig["t"]
    open_ts = ts_of(lv.day, T_OPEN)
    reg = p.d1[(p.d1.index >= open_ts) & (p.d1.index <= t)]
    hod, lod = float(reg.High.max()), float(reg.Low.min())
    L = sig["level"]
    why = []

    # 1) кто выбран
    if side > 0:
        why.append(f"Сильнейшая акция списка: {row['pct']:+.1f}% к закрытию, "
                   f"сильнее SPY на {row['rs']:+.1f}% с открытия")
    else:
        why.append(f"Слабейшая акция списка: {row['pct']:+.1f}% к закрытию, "
                   f"слабее SPY на {abs(row['rs']):.1f}% с открытия")

    # 2) подтверждение + ретест
    if kind == "PMH":
        nm = "PMH" if side > 0 else "PML"
        way = "выше" if side > 0 else "ниже"
        why.append(f"5м свеча {hhmm(sig['c_start'])} ЗАКРЫЛАСЬ {way} {nm} {L:.2f} (close {sig['c_close']:.2f})")
        why.append(f"Ретест {nm} в {hhmm(sig['touch_t'])} (экстремум {sig['extreme']:.2f}), "
                   f"вход после небольшого импульса")
    else:
        nm = "VWAP"
        ref = lv.pmh if side > 0 else lv.pml
        why.append(f"VWAP {L:.2f} {'выше PMH' if side > 0 else 'ниже PML'} {ref:.2f} — "
                   f"{'покупатели' if side > 0 else 'продавцы'} контролируют")
        why.append(f"Ретест VWAP в {hhmm(sig['touch_t'])}, 5м закрытия держатся "
                   f"{'над' if side > 0 else 'под'} VWAP, вход после импульса")

    # 3) двойной ретест
    vw = sig.get("vwap")
    if kind == "PMH" and vw:
        double = abs(vw - L) / L <= 2 * cfg["tol_pct"] / 100
    elif kind == "VWAP":
        ref = lv.pmh if side > 0 else lv.pml
        double = abs(L - ref) / ref <= 2 * cfg["tol_pct"] / 100
    else:
        double = False
    if double:
        why.append("ДВОЙНОЙ РЕТЕСТ (PMH/PML + VWAP рядом) — самый сильный вид сетапа")

    # 4) уровни и цель
    obstacles = []
    if side > 0:
        if entry < lv.pdh:
            obstacles.append(("PDH", lv.pdh))
        if cfg["use_psych"] and lv.psych_up and entry < lv.psych_up:
            obstacles.append(("психо-уровень", lv.psych_up))
        if obstacles:
            nm_o, target = min(obstacles, key=lambda x: x[1])
        else:
            nm_o, target = "новый хай дня", hod
    else:
        if entry > lv.pdl:
            obstacles.append(("PDL", lv.pdl))
        if cfg["use_psych"] and lv.psych_dn and entry > lv.psych_dn:
            obstacles.append(("психо-уровень", lv.psych_dn))
        if obstacles:
            nm_o, target = max(obstacles, key=lambda x: x[1])
        else:
            nm_o, target = "новый лой дня", lod
    grade = "B" if obstacles else "A+"
    if grade == "A+":
        pd_ = lv.pdh if side > 0 else lv.pdl
        why.append(f"{'Выше' if side > 0 else 'Ниже'} всех уровней: PDH/PDL {pd_:.2f}, PMH/PML, VWAP"
                   + (", психо-уровень" if cfg["use_psych"] else "") + " → A+")
    else:
        why.append(f"Не A+: на пути {nm_o} {target:.2f} → по правилу цель = этот уровень")
        if not cfg["allow_b"]:
            return None, "не A+ (запрещено в настройках)"

    if side * (target - entry) <= 0:
        return None, "нет пространства до цели"

    stop_type = "level" if kind == "PMH" else "vwap"
    stop_level = L
    risk = max(abs(entry - stop_level), entry * MIN_RISK_PCT)
    rr = abs(target - entry) / risk
    if rr < cfg["min_rr"]:
        return None, f"R:R {rr:.1f} < минимума {cfg['min_rr']}"

    # 5) контекст рынка
    if spy_p is not None and len(spy_p.d1):
        sv = float(spy_p.vwap.iloc[-1]) if not np.isnan(spy_p.vwap.iloc[-1]) else None
        sl = float(spy_p.d1.Close.iloc[-1])
        with_me = (spy_so > 0 or (sv and sl > sv)) if side > 0 else (spy_so < 0 or (sv and sl < sv))
        why.append(f"SPY {spy_so:+.2f}% с открытия — рынок "
                   f"{'на твоей стороне' if with_me else 'против, брать с осторожностью'}")

    tr = dict(
        id=f"{lv.day}-{sym}-{kind}-{'L' if side > 0 else 'S'}-{hhmm(sig['entry_time']).replace(':', '')}",
        symbol=sym, side="long" if side > 0 else "short", setup=kind, grade=grade, double=bool(double),
        day=str(lv.day), entry_time=sig["entry_time"].isoformat(), entry=entry,
        stop_level=stop_level, stop_type=stop_type, target=float(target), target_name=nm_o,
        risk=float(risk), rr=float(rr), status="open", tp_time=None, r_tp=None,
        exit_time=None, exit_px=None, r_total=None, reason=None, why=why,
        levels=dict(pmh=lv.pmh, pml=lv.pml, pdh=lv.pdh, pdl=lv.pdl,
                    psych_up=lv.psych_up, psych_dn=lv.psych_dn),
        sig=dict(t=t.isoformat(), c_start=sig["c_start"].isoformat(), c_end=sig["c_end"].isoformat(),
                 touch_t=sig["touch_t"].isoformat()),
    )
    return tr, ""


# ───────────────────── СОПРОВОЖДЕНИЕ СДЕЛКИ ─────────────────────

def update_trade(tr: dict, df: pd.DataFrame, now: pd.Timestamp, cfg: dict) -> list:
    """
    Стоп: 5м ЗАКРЫТИЕ за уровнем (PMH/PML или VWAP).
    Цель: касание target → закрываем TP_FRACTION, остаток — бегунок:
    выход по 3м закрытию за 8 EMA. В 16:00 ET всё закрывается.
    Возвращает список событий: 'stop' | 'tp' | 'runner' | 'eod'.
    """
    ev = []
    if tr["status"] == "closed":
        return ev
    day = dt.date.fromisoformat(tr["day"])
    close_ts = ts_of(day, T_CLOSE)
    cut = min(now.floor("min"), close_ts)
    p = prep_day(df, day, cut, cfg["vwap_eth"])
    if p is None:
        if now.date() > day + dt.timedelta(days=3):
            tr.update(status="closed", reason="expired", r_total=0.0)
            ev.append("eod")
        return ev
    side = 1 if tr["side"] == "long" else -1
    entry, risk, target = tr["entry"], tr["risk"], tr["target"]
    entry_t = pd.Timestamp(tr["entry_time"])

    def R(px):
        return side * (px - entry) / risk

    if tr["status"] == "open":
        tp_end = None
        for t, b in p.d1[p.d1.index >= entry_t].iterrows():
            if (b.High >= target) if side > 0 else (b.Low <= target):
                tp_end = t + M1
                break
        stop_end = stop_px = None
        for s, b in p.d5[p.d5.index + M5 > entry_t].iterrows():
            end = s + M5
            if tr["stop_type"] == "level":
                lvl = tr["stop_level"]
            else:
                lvl = float(p.vwap.asof(end - M1))
            if side * (float(b.Close) - lvl) < 0:
                stop_end, stop_px = end, float(b.Close)
                break
        if stop_end is not None and (tp_end is None or stop_end < tp_end):
            tr.update(status="closed", exit_time=stop_end.isoformat(), exit_px=stop_px,
                      r_total=R(stop_px), reason="stop")
            ev.append("stop")
            return ev
        if tp_end is not None:
            tr.update(status="tp_hit", tp_time=tp_end.isoformat(), r_tp=R(target))
            ev.append("tp")

    if tr["status"] == "tp_hit":
        tp_t = pd.Timestamp(tr["tp_time"])
        for s, b in p.d3[p.d3.index + M3 > tp_t].iterrows():
            e = float(p.ema3.loc[s])
            if side * (float(b.Close) - e) < 0:
                px = float(b.Close)
                tr.update(status="closed", exit_time=(s + M3).isoformat(), exit_px=px,
                          r_total=TP_FRACTION * tr["r_tp"] + (1 - TP_FRACTION) * R(px), reason="runner")
                ev.append("runner")
                return ev

    if tr["status"] in ("open", "tp_hit") and cut >= close_ts:
        last = float(p.d1.Close.iloc[-1])
        tot = R(last) if tr["status"] == "open" else TP_FRACTION * tr["r_tp"] + (1 - TP_FRACTION) * R(last)
        tr.update(status="closed", exit_time=close_ts.isoformat(), exit_px=last, r_total=tot, reason="eod")
        ev.append("eod")
    return ev


def in_news_blackout(entry_time: pd.Timestamp, cfg: dict) -> Optional[str]:
    for s in cfg.get("news_times", []):
        try:
            h, m = map(int, s.split(":"))
        except ValueError:
            continue
        ev = ts_of(entry_time.tz_convert(ET).date(), dt.time(h, m))
        if ev - pd.Timedelta(minutes=cfg["news_before_min"]) <= entry_time <= ev + pd.Timedelta(minutes=cfg["news_after_min"]):
            return s
    return None
