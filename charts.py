import io, datetime as dt
import matplotlib
matplotlib.use("Agg")
from matplotlib.figure import Figure
from matplotlib.patches import Rectangle

BULL, BEAR, BG = "#06b6d4", "#ec4899", "#0d1117"


def _figure():
    fig = Figure(figsize=(10, 6), dpi=110, facecolor=BG)
    ax = fig.add_subplot()
    ax.set_facecolor(BG)
    ax.tick_params(colors="#8b949e")
    ax.grid(color="#21262d", linewidth=.6)
    return fig, ax


def _png(fig):
    buf = io.BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight", facecolor=BG)
    return buf.getvalue()


def signal_chart(symbol, tf, candles, extra, sig):
    fig, ax = _figure()
    first = max(0, sig["i"] - 90)
    xs = range(len(candles) - first)
    for x, k in zip(xs, candles[first:]):
        _, o, h, l, c, _ = k
        col = BULL if c >= o else BEAR
        ax.vlines(x, l, h, color=col, linewidth=1)
        ax.add_patch(Rectangle((x - .35, min(o, c)), .7, max(abs(c - o), (h - l) * .02), color=col))
    for key, alpha in (("fast", .9), ("slow", .4)):
        ax.plot(xs, extra[key][first:], color="#bb86fc", alpha=alpha, linewidth=1)
    for d, col in ((1, BULL), (-1, BEAR)):
        ax.plot(xs, [t if s == d else float("nan") for t, s in
                     zip(extra["trail"][first:], extra["dir"][first:])], color=col, linewidth=2)
    x0 = sig["i"] - first
    end = x0 + 18
    ax.add_patch(Rectangle((x0, min(sig["entry"], sig["sl"])), end - x0,
                           abs(sig["entry"] - sig["sl"]), color="#ef4444", alpha=.18))
    ax.add_patch(Rectangle((x0, min(sig["entry"], sig["tp2"])), end - x0,
                           abs(sig["tp2"] - sig["entry"]), color="#22c55e", alpha=.15))
    for name, key, col in (("ENTRY", "entry", "white"), ("STOP", "sl", "#ef4444"), ("TP1", "tp1", "#22c55e"),
                           ("TP2", "tp2", "#22c55e"), ("TP3", "tp3", "#22c55e")):
        ax.hlines(sig[key], x0, end, color=col, linewidth=1)
        ax.text(end + .5, sig[key], f"{name} {sig[key]:.6g}", color=col, fontsize=8, va="center")
    ax.set_xlim(-1, end + 14)
    ax.set_title(f"{symbol} {tf} · {'LONG' if sig['side'] == 1 else 'SHORT'} {sig['grade']}", color="white")
    return _png(fig)


def equity_chart(trades, title):
    fig, ax = _figure()
    eq, total = [], 0
    for t in trades:
        total += t["r"]
        eq.append(total)
    times = [dt.datetime.fromtimestamp(t["closed"] / 1000, dt.timezone.utc) for t in trades]
    ax.plot(times, eq, color=BULL, linewidth=1.5)
    ax.axhline(0, color="#8b949e", linewidth=.8)
    ax.set_title(title, color="white")
    ax.set_ylabel("R", color="#8b949e")
    fig.autofmt_xdate()
    return _png(fig)
