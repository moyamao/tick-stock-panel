"""「底部杀跌 → 放量上涨」形态 · 深化分析。

在 bottom_reversal_study.py 的事件统计基础上做四件事：
  1. 市场状态分层：按 regime_history 的 state / phase 分层，定位信号生效环境
  2. 可成交性：剔除事件日涨停（买不进）、改用次日开盘买入重算收益
  3. 参数稳健性：crash_pct × volume_mult × bottom_pct 网格，排除单一参数过拟合
  4. 交易化模拟：次日开盘买入、+10% 止盈 / -5% 止损、最长持有 N 日，输出逐笔交易

用法：
    ./backend/.venv/bin/python tools/bottom_reversal_enhance.py
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from types import SimpleNamespace

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
HORIZONS = [1, 3, 5, 10, 20]

# 复用基础研究的特征/事件/统计函数，避免逻辑漂移
import importlib.util
_spec = importlib.util.spec_from_file_location("brs", Path(__file__).with_name("bottom_reversal_study.py"))
brs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(brs)


def load_daily_full(start: str, end: str) -> pl.DataFrame:
    """带 consecutive_limit_ups（涨停标记）的日线，口径与基础研究一致。"""
    frames = []
    for p in sorted((DATA / "kline_daily_enriched").glob("date=*/part.parquet")):
        d = p.parent.name.split("=")[1]
        if start <= d <= end:
            frames.append(pl.read_parquet(
                p, columns=["symbol", "date", "open", "high", "low", "close",
                            "amount", "raw_close", "consecutive_limit_ups"]
            ))
    if not frames:
        raise SystemExit("没有日线数据")
    df = pl.concat(frames).sort(["symbol", "date"])
    inst = pl.read_parquet(DATA / "instruments/instruments.parquet", columns=["symbol", "name"])
    st = set(inst.filter(pl.col("name").str.contains("ST"))["symbol"].to_list())
    return df.filter(~pl.col("symbol").is_in(st) & (pl.col("raw_close") >= 2))


def add_exec_cols(df: pl.DataFrame) -> pl.DataFrame:
    """加可成交性相关列：事件日涨停、次日开盘价、次日涨停、执行口径收益。"""
    df = df.with_columns([
        (pl.col("consecutive_limit_ups") > 0).alias("limit_today"),
        pl.col("open").shift(-1).over("symbol").alias("next_open"),
        pl.col("consecutive_limit_ups").shift(-1).over("symbol").alias("next_limit_n"),
        (pl.col("date").cum_count().over("symbol") - 1).cast(pl.Int32).alias("seq"),
    ])
    for h in HORIZONS:
        df = df.with_columns(
            (pl.col("close").shift(-h).over("symbol") / pl.col("next_open") - 1).alias(f"exec{h}")
        )
    return df


def local_events(df: pl.DataFrame, crash: float, vr: float, bottom: float, rise: float,
                 confirm_days: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    crash_up = (pl.col("ret") <= -crash) & (pl.col("bottom_pos") <= bottom)
    df2 = df.with_columns(
        pl.max_horizontal([
            crash_up.shift(k).over("symbol").fill_null(False) for k in range(1, confirm_days + 1)
        ]).alias("had_crash_recent")
    )
    a = df2.filter(
        (pl.col("low_ret") <= -crash) & (pl.col("close") > pl.col("open"))
        & (pl.col("ret") > 0) & (pl.col("vol_ratio") >= vr)
        & (pl.col("bottom_pos") <= bottom)
    )
    b = df2.filter(
        (pl.col("ret") >= rise) & (pl.col("vol_ratio") >= vr)
        & pl.col("had_crash_recent") & (pl.col("bottom_pos") <= bottom)
    )
    return a, b


def describe(ev: pl.DataFrame, cols: list[str] | None = None, ex2024: bool = False) -> dict:
    if ex2024:
        ev = ev.filter(pl.col("date").dt.year() != 2024)
    return brs.stats(ev, cols[0] if cols and len(cols) == 1 else "") if not cols or len(cols) == 1 \
        else {k: brs.stats(ev, k).get(k, {}) for k in cols}


def state_layers(ev: pl.DataFrame, regime: pl.DataFrame) -> dict:
    """按市场状态分层，同时给出全期与剔除2024的结果。"""
    e = ev.join(regime.select(["date", "state", "phase", "score"]), on="date", how="left")
    out: dict = {}
    for col in ["state", "phase"]:
        out[col] = {}
        for key, g in e.group_by(pl.col(col)):
            k = str(key[0]) if isinstance(key, tuple) else str(key)
            if k == "None":
                continue
            rec = {"n": len(g)}
            for label, sub in [("all", g), ("ex2024", g.filter(pl.col("date").dt.year() != 2024))]:
                s = brs.stats(sub, "f5").get("f5", {})
                rec[label] = {
                    "n": s.get("n", 0),
                    "win_rate": s.get("win_rate", 0),
                    "mean": s.get("mean", 0),
                    "median": s.get("median", 0),
                }
            out[col][k] = rec
    return out


def tradability(ev: pl.DataFrame) -> dict:
    """涨停不可买 + 次日开盘买入口径。"""
    ev = ev.with_columns(
        (pl.col("next_limit_n").fill_null(0) > 0).alias("next_limit_buy")
    )
    n = len(ev)
    n_limit_event = ev.filter(pl.col("limit_today")).height
    n_limit_next = ev.filter(pl.col("next_limit_buy")).height
    tradable = ev.filter(~pl.col("limit_today") & ~pl.col("next_limit_buy") & pl.col("next_open").is_not_null())
    return {
        "n_total": n,
        "n_event_limit_up": n_limit_event,
        "pct_event_limit_up": round(n_limit_event / n, 4) if n else 0,
        "n_next_day_limit_up": n_limit_next,
        "pct_next_day_limit_up": round(n_limit_next / n, 4) if n else 0,
        "n_tradable": len(tradable),
        "close_buy_f5": brs.stats(ev, "f5").get("f5", {}),
        "nextopen_buy_all_f5": brs.stats(ev, "exec5").get("exec5", {}),
        "nextopen_buy_tradable_f5": brs.stats(tradable, "exec5").get("exec5", {}),
        "nextopen_buy_tradable_f10": brs.stats(tradable, "exec10").get("exec10", {}),
        "nextopen_buy_tradable_ex2024_f5": brs.stats(tradable.filter(pl.col("date").dt.year() != 2024), "exec5").get("exec5", {}),
    }


def trade_sim(events: pl.DataFrame, df: pl.DataFrame, tp: float, sl: float, hold: int) -> dict:
    """次日开盘买入 → 止损/止盈/到期卖出。同日同时触发按先止损保守处理。
    用逐笔 Python 循环保证触发日/成交价精确，避免 polars group_by.first 顺序不稳。"""
    if events.is_empty():
        return {"summary": {}, "trades": [], "by_state": {}}
    ev = events.select(["symbol", "date", "seq"]).unique().rename({"seq": "e_seq"})
    exp = ev.with_columns(pl.int_ranges(1, hold + 1).alias("k")).explode("k")
    exp = exp.with_columns((pl.col("e_seq") + pl.col("k")).cast(pl.Int32).alias("seq"))
    path = exp.join(
        df.select(["symbol", "seq", "date", "open", "high", "low", "close", "consecutive_limit_ups"]),
        on=["symbol", "seq"], how="inner"
    ).sort(["symbol", "e_seq", "k"])
    if path.is_empty():
        return {"summary": {}, "trades": [], "by_state": {}}
    groups: dict = {}
    for r in path.iter_rows(named=True):
        groups.setdefault((r["symbol"], r["e_seq"]), []).append(r)
    trades = []
    for (sym, _), seq_rows in groups.items():
        seq_rows.sort(key=lambda x: x["k"])
        day1 = seq_rows[0]
        if day1["k"] != 1:
            continue
        if (day1["consecutive_limit_ups"] or 0) > 0:  # 买入日涨停买不进
            continue
        entry = day1["open"]
        if not entry:
            continue
        sl_px, tp_px = entry * (1 + sl), entry * (1 + tp)
        exit_px, reason, sell_date = None, None, None
        for r in seq_rows[1:]:  # T+1：从次日开始检查
            if r["low"] <= sl_px:
                exit_px = min(r["open"], sl_px)  # 跳空低开按开盘价成交
                reason, sell_date = "stop", r["date"]
                break
            if r["high"] >= tp_px:
                exit_px = max(r["open"], tp_px)
                reason, sell_date = "take", r["date"]
                break
        if exit_px is None:  # 到期收盘卖出
            r = seq_rows[-1]
            exit_px, reason, sell_date = r["close"], "time", r["date"]
        trades.append({
            "symbol": sym, "buy_date": str(day1["date"]), "sell_date": str(sell_date),
            "entry": round(entry, 3), "exit": round(exit_px, 3),
            "pnl": round(exit_px / entry - 1, 4), "reason": reason,
        })
    trades.sort(key=lambda x: x["buy_date"])
    pnls = [t["pnl"] for t in trades]
    if not pnls:
        return {"summary": {}, "trades": [], "by_state": {}}
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p <= 0]
    summary = {
        "n": len(pnls),
        "win_rate": round(len(wins) / len(pnls), 4),
        "mean": round(sum(pnls) / len(pnls), 4),
        "median": round(sorted(pnls)[len(pnls) // 2], 4),
        "avg_win": round(sum(wins) / len(wins), 4) if wins else 0,
        "avg_loss": round(sum(losses) / len(losses), 4) if losses else 0,
        "profit_factor": round(sum(wins) / abs(sum(losses)), 2) if losses and sum(losses) else None,
        "expectancy": round(sum(pnls) / len(pnls), 4),
        "exit_counts": {r: sum(1 for t in trades if t["reason"] == r) for r in ["stop", "take", "time"]},
    }
    # 按市场状态分层
    emap = events.select(["symbol", "date"]).with_columns(
        pl.col("date").cast(pl.Utf8).alias("_d")
    ).join(regime_cache.select(["date", "state"]).with_columns(
        pl.col("date").cast(pl.Utf8).alias("_d")
    ).select(["_d", "state"]), on="_d", how="left").select(["symbol", "_d", "state"])
    by_state = {}
    for t in trades:
        s = emap.filter((pl.col("symbol") == t["symbol"]) & (pl.col("_d") == t["buy_date"][:10]))
        st = s["state"][0] if s.height and s["state"][0] is not None else "unknown"
        by_state.setdefault(st, []).append(t["pnl"])
    by_state = {k: {"n": len(v), "win_rate": round(sum(1 for x in v if x > 0) / len(v), 4),
                    "mean": round(sum(v) / len(v), 4)} for k, v in by_state.items()}
    return {"summary": summary, "trades": trades[:400], "by_state": by_state}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2015-01-01")
    ap.add_argument("--end", default="2026-12-14")
    ap.add_argument("--out", default=str(ROOT / "out" / "bottom_reversal_enhance.json"))
    args = ap.parse_args()
    t0 = time.time()
    base_args = SimpleNamespace(
        crash_pct=0.05, rise_pct=0.03, volume_mult=1.5, vol_window=20,
        bottom_window=60, bottom_pct=0.25, confirm_days=3,
    )

    print("[加载] 日线（含涨停标记）...", flush=True)
    df = load_daily_full(args.start, args.end)
    df = add_exec_cols(df)
    df = brs.add_features(df, base_args)
    print(f"[加载] {len(df)} 行 / {df['symbol'].n_unique()} 只 ({time.time()-t0:.1f}s)", flush=True)

    a, b = local_events(df, 0.05, 1.5, 0.25, 0.03, 3)
    print(f"[事件] A={len(a)} B={len(b)}", flush=True)

    regime_cache = pl.read_parquet(DATA / "regime_history/part.parquet").select(["date", "state"])
    regime_full = pl.read_parquet(DATA / "regime_history/part.parquet")

    print("[1/4] 市场状态分层...", flush=True)
    state_a = state_layers(a, regime_full)
    state_b = state_layers(b, regime_full)

    print("[2/4] 可成交性检验...", flush=True)
    trad_a = tradability(a)
    trad_b = tradability(b)

    print("[3/4] 参数网格稳健性...", flush=True)
    grid = []
    for crash in [0.03, 0.05, 0.07]:
        for vr in [1.2, 1.5, 2.0]:
            for bottom in [0.15, 0.25, 0.35]:
                ga, gb = local_events(df, crash, vr, bottom, 0.03, 3)
                sa = brs.stats(ga, "f5").get("f5", {})
                sb = brs.stats(gb, "f5").get("f5", {})
                sa_ex = brs.stats(ga.filter(pl.col("date").dt.year() != 2024), "f5").get("f5", {})
                sb_ex = brs.stats(gb.filter(pl.col("date").dt.year() != 2024), "f5").get("f5", {})
                grid.append({
                    "crash": crash, "vol_mult": vr, "bottom": bottom,
                    "A_n": sa.get("n", 0), "A_win": sa.get("win_rate", 0), "A_mean": sa.get("mean", 0),
                    "B_n": sb.get("n", 0), "B_win": sb.get("win_rate", 0), "B_mean": sb.get("mean", 0),
                    "A_ex24_win": sa_ex.get("win_rate", 0), "A_ex24_mean": sa_ex.get("mean", 0),
                    "B_ex24_win": sb_ex.get("win_rate", 0), "B_ex24_mean": sb_ex.get("mean", 0),
                })

    print("[4/4] 交易化模拟（+10/-5，持有10日）...", flush=True)
    sim_a = trade_sim(a, df, 0.10, -0.05, 10)
    sim_b = trade_sim(b, df, 0.10, -0.05, 10)
    sim_a_ex24 = trade_sim(a.filter(pl.col("date").dt.year() != 2024), df, 0.10, -0.05, 10)
    sim_b_ex24 = trade_sim(b.filter(pl.col("date").dt.year() != 2024), df, 0.10, -0.05, 10)
    sim_a_tp6 = trade_sim(a, df, 0.06, -0.05, 10)
    sim_a_sl8 = trade_sim(a, df, 0.10, -0.08, 10)

    result = {
        "params": {k: v for k, v in vars(base_args).items()},
        "period": [args.start, args.end],
        "event_count": {"A": len(a), "B": len(b)},
        "state_A": state_a, "state_B": state_b,
        "tradability_A": trad_a, "tradability_B": trad_b,
        "grid": grid,
        "sim_A": sim_a, "sim_B": sim_b,
        "sim_A_ex2024": {k: v for k, v in sim_a_ex24.items() if k != "trades"},
        "sim_B_ex2024": {k: v for k, v in sim_b_ex24.items() if k != "trades"},
        "sim_A_tp6": {k: v for k, v in sim_a_tp6.items() if k != "trades"},
        "sim_A_sl8": {k: v for k, v in sim_a_sl8.items() if k != "trades"},
        "elapsed_sec": round(time.time() - t0, 1),
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"→ {out} ({result['elapsed_sec']}s)", flush=True)
    for name, sim in [("A 交易化", sim_a), ("B 交易化", sim_b)]:
        s = sim["summary"]
        print(f"{name}: n={s.get('n',0)} 胜率={s.get('win_rate',0)*100:.1f}% 均={s.get('mean',0)*100:+.2f}% "
              f"PF={s.get('profit_factor')} {s.get('exit_counts',{})}")
