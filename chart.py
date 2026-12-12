# -*- coding: utf-8 -*-
"""Скриншот-график: 3м свечи, PMH/PML/PDH/PDL/психо, VWAP, EMA8, вход/стоп/цель."""
import datetime as dt
import io

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

import strategy as S  # noqa: E402

BG, FG, UP, DN = "#0e1117", "#d1d4dc", "#26a69a", "#ef5350"


def render_chart(p, lv, tr=None, title="", start="07:30"):
    d3 = p.d3
    if d3.empty:
        return None
    h, m = map(int, start.split(":"))
    d3 = d3[d3.index >= S.ts_of(lv.day, dt.time(h, m))]
    if len(d3) < 5:
        return None
    n = len(d3)
    x = np.arange(n)
    o, hi, lo, c = (d3[k].values.astype(float) for k in ("Open", "High", "Low", "Close"))

    def pos(ts):
        i = d3.index.searchsorted(pd.Timestamp(ts))
        return int(np.clip(i, 0, n - 1))

    lines = [("PMH", lv.pmh, "#ff9800", "-"), ("PML", lv.pml, "#ff9800", "-"),
             ("PDH", lv.pdh, "#b388ff", "--"), ("PDL", lv.pdl, "#b388ff", "--")]
    if lv.psych_up:
        lines.append(("PSY", lv.psych_up, "#9e9e9e", ":"))
    if lv.psych_dn:
        lines.append(("PSY", lv.psych_dn, "#9e9e9e", ":"))

    lo_y, hi_y = float(lo.min()), float(hi.max())
    if tr:
        for k in ("entry", "stop_level", "target"):
            lo_y, hi_y = min(lo_y, tr[k]), max(hi_y, tr[k])
    rng = max(hi_y - lo_y, 1e-6)
    for _, pr, _, _ in lines:   # подтягиваем близкие уровни в кадр
        if lo_y - 0.5 * rng <= pr <= hi_y + 0.5 * rng:
            lo_y, hi_y = min(lo_y, pr), max(hi_y, pr)
    pad = (hi_y - lo_y) * 0.06

    fig, ax = plt.subplots(figsize=(11, 6.6), dpi=110)
    fig.patch.set_facecolor(BG)
    ax.set_facecolor(BG)
    col = np.where(c >= o, UP, DN)
    ax.vlines(x, lo, hi, colors=col, linewidth=1)
    ax.bar(x, np.maximum(np.abs(c - o), rng * 0.0012), bottom=np.minimum(o, c), width=0.7, color=col)

    # премаркет — серый фон
    open_pos = pos(S.ts_of(lv.day, S.T_OPEN))
    if open_pos > 0:
        ax.axvspan(-0.5, open_pos - 0.5, color="#ffffff", alpha=0.04)
        ax.text(open_pos / 2, hi_y + pad * 0.5, "pre-market", color="#777", ha="center", fontsize=8)

    # VWAP и EMA8
    vw = p.vwap.reindex(d3.index + pd.Timedelta(minutes=2), method="ffill").values
    ax.plot(x, vw, color="#ffeb3b", linewidth=1.4, label="VWAP")
    ema = p.ema3.reindex(d3.index).values
    ax.plot(x, ema, color="#29b6f6", linewidth=1.1, label="EMA 8 (3m)")

    for name, pr, colr, ls in lines:
        if lo_y - pad <= pr <= hi_y + pad:
            ax.axhline(pr, color=colr, linestyle=ls, linewidth=1)
            ax.text(n + 0.5, pr, f"{name} {pr:.2f}", color=colr, va="center", fontsize=8)

    if tr:
        sg = tr["sig"]
        ax.axvspan(pos(sg["c_start"]) - 0.5, pos(sg["c_end"]) - 0.5, color="#2962ff", alpha=0.18)
        ax.text(pos(sg["c_start"]), lo_y - pad * 0.8, "5m close", color="#82b1ff", fontsize=8)
        tp = pos(sg["touch_t"])
        long_ = tr["side"] == "long"
        ax.scatter([tp], [lo[tp] if long_ else hi[tp]], marker="^" if long_ else "v",
                   color="#ffd54f", s=70, zorder=5)
        ax.text(tp, (lo[tp] - pad * 0.5) if long_ else (hi[tp] + pad * 0.5), "retest",
                color="#ffd54f", fontsize=8, ha="center")
        ep = pos(sg["t"])
        ax.scatter([ep], [tr["entry"]], marker="o", color="white", s=60, zorder=6)
        for k, lab, cc, ls in (("entry", "ENTRY", "#ffffff", "-"), ("stop_level", "STOP (5m close)", "#ff5252", "--"),
                               ("target", "TARGET", "#69f0ae", "--")):
            ax.hlines(tr[k], ep, n + 4, colors=cc, linestyles=ls, linewidth=1.2)
            ax.text(n + 0.5, tr[k], f"{lab} {tr[k]:.2f}", color=cc, va="center", fontsize=8,
                    bbox=dict(facecolor=BG, edgecolor="none", pad=1))

    step = max(n // 14, 1)
    ticks = list(range(0, n, step))
    ax.set_xticks(ticks)
    ax.set_xticklabels([d3.index[i].strftime("%H:%M") for i in ticks], color=FG, fontsize=8)
    ax.tick_params(axis="y", colors=FG, labelsize=8)
    ax.set_xlim(-1, n + 14)
    ax.set_ylim(lo_y - pad * 1.5, hi_y + pad * 1.5)
    ax.grid(color="#ffffff", alpha=0.06)
    for sp in ax.spines.values():
        sp.set_color("#333")
    ax.set_title(title, color=FG, fontsize=12, loc="left")
    leg = ax.legend(loc="upper left", fontsize=8, facecolor=BG, edgecolor="#333")
    for t_ in leg.get_texts():
        t_.set_color(FG)
    ax.text(0.995, 0.01, f"3m candles · ET · {lv.day}", transform=ax.transAxes, color="#777",
            fontsize=8, ha="right", va="bottom")
    buf = io.BytesIO()
    fig.savefig(buf, format="png", facecolor=BG, bbox_inches="tight")
    plt.close(fig)
    return buf.getvalue()
