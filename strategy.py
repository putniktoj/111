"""Накопление -> POC -> манипуляция -> пробой POC -> ретест -> вход.
Один и тот же код для живых сигналов и бэктеста. Свечи: массив [t,o,h,l,c,v]."""
import numpy as np

def poc_profile(h, l, v, bins=50):
    lo, hi = min(l), max(h)
    step = (hi - lo) / bins or 1e-12
    vol = [0.0] * bins
    for hh, ll, vv in zip(h, l, v):
        a = min(int((ll - lo) / step), bins - 1)
        b = min(int((hh - lo) / step), bins - 1)
        for i in range(a, b + 1):
            vol[i] += vv / (b - a + 1)
    return lo + (vol.index(max(vol)) + 0.5) * step, vol

def detect(k, cfg, short=False):
    """Возвращает (сигналы, незавершённые сетапы). Шорт = зеркальный лонг."""
    t, o, h, l, c, v = (k[:, i].tolist() for i in range(6))
    if short:
        o, c = [-x for x in o], [-x for x in c]
        h, l = [-x for x in l], [-x for x in h]
    n, N, out, pending, used = len(c), cfg["zone"], [], [], set()
    for s in range(N, n):
        zl = min(l[s-N:s])
        if l[s] >= zl:          # быстрый пропуск: нет выноса ликвидности
            continue
        zh = max(h[s-N:s]); R = zh - zl
        atr = sum(h[i] - l[i] for i in range(s-N, s)) / N
        if atr <= 0 or R > cfg["width"] * atr or abs(c[s-1] - c[s-N]) > 0.5 * R:
            continue            # не боковик
        poc, vol = poc_profile(h[s-N:s], l[s-N:s], v[s-N:s])
        low, broke, stage, done = l[s], None, "манипуляция", False
        for i in range(s + 1, min(n, s + 60)):
            if l[i] < low:
                if broke is not None:
                    done = True; break      # минимум перебит после пробоя
                low = l[i]
            if zl - low > 1.5 * R:
                done = True; break          # это пробой вниз, а не манипуляция
            if broke is None:
                if c[i] > poc:
                    broke, stage = i, "POC пробит, ждём отход и ретест"
                elif i - s > 20:
                    done = True; break
                continue
            if c[i] < poc - 0.1 * R:
                done = True; break          # POC не удержан
            moved = max(h[broke:i]) >= poc + 0.25 * R if i > broke else False
            if moved and l[i] <= poc + 0.05 * R and c[i] > poc and c[i] > o[i]:
                done = True
                entry = c[i]; sl = low - abs(low) * 0.001; risk = entry - sl
                if cfg["tp"] == "max":
                    tp = max(h[max(0, s-100):i])
                else:
                    tp = entry + float(cfg["tp"]) * risk
                if risk > 0 and (tp - entry) / risk >= cfg["min_rr"] - 1e-9 and i not in used:
                    used.add(i)
                    m = -1 if short else 1
                    out.append(dict(i=i, t=t[i], side="SHORT" if short else "LONG",
                        entry=m*entry, sl=m*sl, tp=m*tp, rr=(tp-entry)/risk,
                        poc=m*poc, zs=s-N, ze=s, zl=min(m*zl, m*zh), zh=max(m*zl, m*zh),
                        man=m*low, vol=vol[::m]))
                break
        if not done and n - s < 60:
            pending.append(dict(stage=stage, poc=-poc if short else poc,
                                side="SHORT" if short else "LONG"))
    out.sort(key=lambda x: x["i"])
    return out, pending[-1:]

def simulate(k, sig, be):
    """Результат сделки: (R с комиссией, время выхода) или None, если открыта.
    Если SL и TP в одной свече — считаем SL."""
    d = 1 if sig["side"] == "LONG" else -1
    e, sl, tp = sig["entry"], sig["sl"], sig["tp"]
    risk = abs(e - sl); fee = 0.002 * e / risk
    for row in k[sig["i"] + 1:]:
        t, _, h, l, _, _ = row
        worst, best = (l, h) if d == 1 else (h, l)
        if (worst - sl) * d <= 0:
            return (sl - e) * d / risk - fee, t
        if (best - tp) * d >= 0:
            return sig["rr"] - fee, t
        if be and (best - e) * d >= risk:
            sl = e
    return None

def backtest_one(args):
    sym, tf, k, cfg, start = args
    res = []
    for short in ([False, True] if cfg["shorts"] else [False]):
        busy = 0
        for s in detect(k, cfg, short)[0]:
            if s["t"] < start or s["t"] <= busy:
                continue
            r = simulate(k, s, cfg["be"])
            if r is None:
                break
            busy = r[1]
            res.append((r[1], r[0], sym, tf, s["side"]))
    return res
