"""Порт Kinetic Ribbon Trail [JOAT] (Pine v6, MPL 2.0, © officialjackofalltrades) на Python.
Свеча: [open_time_ms, open, high, low, close, volume]. Считаются только переданные (закрытые) свечи."""
import numpy as np

GRADES = {"D": 1, "C": 2, "B": 3, "A": 4, "A+": 5}
FIB = {"Aggressive": 0.618, "Balanced": 0.5, "Conservative": 0.382}
RISK = {  # SL (в ATR), TP1, TP2, TP3 (в R)
    "Conservative": (2.5, 1.0, 2.0, 4.0), "Balanced": (1.5, 1.0, 2.0, 3.0),
    "Aggressive": (1.0, 1.5, 2.5, 4.0), "Scalping": (0.8, 0.8, 1.5, 2.0)}
NAN = float("nan")


def rma(x, n):
    """ta.rma: старт со средней первых n значений."""
    out = np.full(len(x), NAN)
    ok = np.flatnonzero(~np.isnan(x))
    if len(ok) < n:
        return out
    s = ok[0] + n - 1
    v = float(np.mean(x[ok[0]:s + 1]))
    out[s] = v
    for i, val in enumerate(x[s + 1:].tolist(), s + 1):
        v += (val - v) / n
        out[i] = v
    return out


def ema(x, n):
    a, v, out = 2 / (n + 1), None, []
    for val in x.tolist():
        v = val if v is None else v + a * (val - v)
        out.append(v)
    return np.array(out)


def sma(x, n):
    out = np.full(len(x), NAN)
    if len(x) >= n:
        out[n - 1:] = np.lib.stride_tricks.sliding_window_view(x, n).mean(axis=1)
    return out


def wma(x, n):
    out = np.full(len(x), NAN)
    if len(x) >= n:
        w = np.arange(n, 0, -1, dtype=float)  # свежая свеча получает наибольший вес
        out[n - 1:] = np.convolve(x, w, "valid") / w.sum()
    return out


def hma(x, n):
    return wma(2 * wma(x, n // 2) - wma(x, n), int(n ** 0.5))


def grade_of(s):
    return "A+" if s >= 90 else "A" if s >= 75 else "B" if s >= 60 else "C" if s >= 40 else "D"


def clamp(v, lo, hi):
    return max(lo, min(hi, v))


def compute(candles, cfg):
    """Возвращает (signals, extra). signals: {номер свечи: сигнал} после фильтра оценки."""
    a = np.asarray(candles, dtype=float)
    n = len(a)
    o, h, l, c, vol = a[:, 1], a[:, 2], a[:, 3], a[:, 4], a[:, 5]
    prev = np.concatenate(([NAN], c[:-1]))
    tr = np.fmax(h - l, np.fmax(np.abs(h - prev), np.abs(l - prev)))
    atr = rma(tr, 14)
    up = np.concatenate(([NAN], np.diff(h)))
    dn = np.concatenate(([NAN], -np.diff(l)))
    pdm = np.where((up > dn) & (up > 0), up, 0.0)
    mdm = np.where((dn > up) & (dn > 0), dn, 0.0)
    pdm[0] = mdm[0] = NAN
    with np.errstate(divide="ignore", invalid="ignore"):
        plus = 100 * rma(pdm, 14) / atr
        minus = 100 * rma(mdm, 14) / atr
        total = plus + minus
        adx = 100 * rma(np.abs(plus - minus) / np.where(total == 0, 1, total), 14)
    volmult = np.where(vol > 0, vol / np.maximum(ema(vol, 20), 1.0), 1.0)
    sma50 = sma(c, 50)
    volratio = atr / np.maximum(sma(atr, 50), 0.0001)
    base, step = cfg.get("rib_base", 10), cfg.get("rib_step", 14)
    fast, slow = hma(c, base), hma(c, base + step * 19)

    piv = cfg["pivot"]
    mode = cfg["trail_mode"]
    sl_mult, r1, r2, r3 = RISK[cfg["risk"]]
    O, H, L, C = o.tolist(), h.tolist(), l.tolist(), c.tolist()
    ATR, ADX, VM, S50, VR = (x.tolist() for x in (atr, adx, volmult, sma50, volratio))

    last_h = last_l = NAN
    top = bot = NAN
    trail, direction = NAN, 0
    signals, trails, dirs = {}, [NAN] * n, [0] * n

    for i in range(n):
        p = i - piv
        if p >= piv:
            x = H[p]
            if x > max(H[p + 1:i + 1]) and x >= max(H[p - piv:p]):
                last_h = x
            y = L[p]
            if y < min(L[p + 1:i + 1]) and y <= min(L[p - piv:p]):
                last_l = y
        if last_h > last_l:  # с NaN условие ложно
            top, bot = last_h, last_l

        close, s50, vr, atr_i = C[i], S50[i], VR[i], ATR[i]
        adx_i = ADX[i]
        trend = adx_i > 25
        regime = 1 if trend and close > s50 else 2 if trend and close < s50 else 3 if vr > 1.2 else 4

        sel_bull = sel_bear = None
        if top == top and vr == vr:
            mult = FIB.get(mode) or (0.618 if regime == 1 else 0.5 if regime == 3 else 0.382)
            adj = clamp(1.0 / max(vr, 0.01), 0.7, 1.5)
            rng = top - bot
            sel_bull = clamp(bot + rng * mult * adj, bot, top)
            sel_bear = clamp(top - rng * mult * adj, bot, top)

        before = direction
        if trail != trail:
            trail = sel_bull if sel_bull is not None else close
            direction = 1 if close > s50 else -1
        if sel_bull is not None:
            body = abs(close - O[i]) / (H[i] - L[i]) if H[i] > L[i] else 0.0
            if direction == 1:
                trail = max(trail, sel_bull)
                if close < trail and body >= 0.45 and trail - close > 0.2 * atr_i:
                    trail, direction = sel_bear, -1
            else:
                trail = min(trail, sel_bear)
                if close > trail and body >= 0.45 and close - trail > 0.2 * atr_i:
                    trail, direction = sel_bull, 1
        trails[i], dirs[i] = trail, direction

        if i == 0 or before == 0 or direction == before or atr_i != atr_i:
            continue

        # 6 факторов уверенности
        struct = 0.0
        if last_h == last_h and last_l == last_l and atr_i > 0:
            struct = clamp((last_h - last_l) / atr_i * 0.4, 0, 1) * (1.0 if direction == 1 else 0.5)
        reg = 1.0 if (regime, direction) in ((1, 1), (2, -1)) else 0.5 if regime == 3 else 0.3
        f_adx = clamp(adx_i / 40, 0, 1) if adx_i == adx_i else 0.0
        f_vol = clamp(VM[i] / 1.5, 0, 1)
        f_vr = 0.0
        if vr == vr and 0.3 <= vr <= 2.5:
            f_vr = clamp(1 - abs(vr - 1) / 1.5, 0, 1)
        conf = clamp(1 - abs(trail - s50) / (atr_i * 2), 0, 1) if s50 == s50 and atr_i > 0 else 0.5
        score = 100 * (struct * .2 + reg * .2 + f_adx * .15 + f_vol * .15 + f_vr * .15 + conf * .15)
        grade = grade_of(score)
        if cfg["use_conf"] and GRADES[grade] < GRADES[cfg["min_grade"]]:
            continue

        risk = atr_i * sl_mult
        if risk <= 0:
            continue
        signals[i] = {
            "i": i, "time": int(a[i, 0]), "side": direction, "entry": close,
            "sl": close - direction * risk,
            "tp1": close + direction * risk * r1, "tp2": close + direction * risk * r2,
            "tp3": close + direction * risk * r3,
            "rr": {1: r1, 2: r2, 3: r3}, "grade": grade, "score": round(score),
            "regime": {1: "Тренд вверх", 2: "Тренд вниз", 3: "Флэт, высокая вола", 4: "Флэт, низкая вола"}[regime],
            "adx": round(adx_i) if adx_i == adx_i else 0, "vol": round(VM[i], 2),
            "ribbon": 1 if fast[i] > slow[i] else -1 if fast[i] < slow[i] else 0}
    return signals, {"trail": trails, "dir": dirs, "fast": fast, "slow": slow}


def allowed(sig, cfg):
    """Фильтры бота поверх индикатора (на выход из сделки не влияют)."""
    if cfg["side"] != "both" and sig["side"] != (1 if cfg["side"] == "long" else -1):
        return False
    if cfg["ribbon_filter"] and sig["ribbon"] != sig["side"]:
        return False
    hour = (sig["time"] // 3_600_000) % 24  # UTC
    ses = {"all": (0, 24), "asia": (0, 8), "london": (7, 16), "ny": (13, 22)}[cfg["session"]]
    return ses[0] <= hour < ses[1]


def open_trade(sig, cfg, symbol, tf):
    return {"symbol": symbol, "tf": tf, "side": sig["side"], "entry": sig["entry"], "sl": sig["sl"],
            "tp": sig["tp%d" % cfg["target"]], "r_tp": sig["rr"][cfg["target"]],
            "opened": sig["time"], "last": sig["time"], "grade": sig["grade"]}


def step(trade, candle, flip, fee_pct):
    """Одна ЗАКРЫТАЯ свеча после входа. Общая логика для бэктеста и живых сделок.
    Если задеты и SL, и TP, считается SL. Встречный сигнал закрывает по close."""
    _, o, h, l, c, _ = candle
    d = trade["side"]
    sl, tp = trade["sl"], trade["tp"]
    exit_price = reason = None
    if (l <= sl) if d == 1 else (h >= sl):
        exit_price, reason = (min(o, sl) if d == 1 else max(o, sl)), "SL"
    elif (h >= tp) if d == 1 else (l <= tp):
        exit_price, reason = tp, "TP"
    elif flip:
        exit_price, reason = c, "сигнал"
    if reason is None:
        return None
    risk = abs(trade["entry"] - sl)
    fee = fee_pct / 100 * (trade["entry"] + exit_price)
    return {**trade, "exit": exit_price, "reason": reason, "closed": int(candle[0]),
            "r": (d * (exit_price - trade["entry"]) - fee) / risk}
