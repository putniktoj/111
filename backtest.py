"""Бэктест: параллельная загрузка, расчёт на всех ядрах, кэш истории."""
import os, time
from concurrent.futures import ProcessPoolExecutor
import multiprocessing as mp
import binance
from indicator import compute, allowed, open_trade, step

WARMUP = 600      # свечей прогрева перед периодом
MAX_BARS = 6_000_000


def run_one(args):
    symbol, tf, candles, cfg, start_ms = args
    if len(candles) < 100:
        return [], None
    signals, _ = compute(candles, cfg)
    trades, trade = [], None
    for i, bar in enumerate(candles):
        sig = signals.get(i)
        if trade:
            res = step(trade, bar, sig is not None, cfg["fee"])
            if res:
                trades.append(res)
                trade = None
        if sig and bar[0] >= start_ms and allowed(sig, cfg):
            trade = open_trade(sig, cfg, symbol, tf)
    return trades, trade


def run(cfg, days, progress=lambda text: None):
    symbols = binance.top_symbols(cfg["top"])
    now = int(time.time() * 1000)
    bars = sum(days * 86_400_000 // binance.TF_MS[tf] + WARMUP for tf in cfg["tfs"]) * len(symbols)
    if bars > MAX_BARS:
        raise ValueError(f"Слишком много данных ({bars / 1e6:.1f} млн свечей). "
                         "Уменьшите период, число монет или уберите младшие таймфреймы.")
    start = now - days * 86_400_000
    jobs = [(s, tf) for s in symbols for tf in cfg["tfs"]]
    progress(f"⏳ Загружаю {len(jobs)} рядов свечей…")

    def load(job):
        s, tf = job
        first = start - WARMUP * binance.TF_MS[tf]
        return [r for r in binance.history(s, tf, first) if r[0] >= first]

    args, failed = [], 0
    for (s, tf), candles in binance.parallel(load, jobs):
        if candles is None:
            failed += 1
        else:
            args.append((s, tf, candles, cfg, start))
    progress("⚙️ Считаю сделки…")
    trades, still_open = [], 0
    with ProcessPoolExecutor(os.cpu_count(), mp_context=mp.get_context("spawn")) as ex:
        for done, last in ex.map(run_one, args, chunksize=4):
            trades += done
            still_open += last is not None
    trades.sort(key=lambda t: t["closed"])
    return trades, still_open, failed


def summary(trades):
    if not trades:
        return "Сделок нет."
    rs = [t["r"] for t in trades]
    wins = [r for r in rs if r > 0]
    loss = -sum(r for r in rs if r <= 0)
    eq = peak = dd = 0.0
    for r in rs:
        eq += r
        peak = max(peak, eq)
        dd = max(dd, peak - eq)
    pf = f"{sum(wins) / loss:.2f}" if loss else "∞"
    reasons = {k: sum(t["reason"] == k for t in trades) for k in ("TP", "SL", "сигнал")}
    lines = [f"Сделок: {len(rs)}", f"Прибыльных: {len(wins)} ({100 * len(wins) / len(rs):.1f}%)",
             f"Итог: {sum(rs):+.1f} R", f"Средняя сделка: {sum(rs) / len(rs):+.3f} R",
             f"Profit factor: {pf}", f"Макс. просадка: {dd:.1f} R",
             f"TP {reasons['TP']} · SL {reasons['SL']} · по встречному сигналу {reasons['сигнал']}"]
    for title, key, val in (("Лонг", "side", 1), ("Шорт", "side", -1)):
        part = [t["r"] for t in trades if t[key] == val]
        if part:
            lines.append(f"{title}: {len(part)} сделок, {sum(part):+.1f} R")
    for tf in sorted({t["tf"] for t in trades}, key=binance.TF_MS.get):
        part = [t["r"] for t in trades if t["tf"] == tf]
        lines.append(f"{tf}: {len(part)} сделок, {sum(part):+.1f} R")
    return "\n".join(lines)
