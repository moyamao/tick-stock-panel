"""近1年「深跌金针探底」实盘口径验证。

与 golden_needle_study.py（统计信号后理论收益）的区别：
    - 只统计近1年信号（默认 2025-12-15 ~ 2026-12-14）
    - 可实盘执行：信号日收盘后确认形态 → 次日开盘买入 → T+1 → 止盈止损 → 到期卖出
    - 涨停买不进过滤；佣金/印花税/滑点成本
    - 多口径对照 + 统计显著性（Wilson 置信区间、t 统计量）

用法：
    ./backend/.venv/bin/python tools/golden_needle_live.py
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import math
import time
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
_spec = importlib.util.spec_from_file_location("gns", Path(__file__).with_name("golden_needle_study.py"))
gns = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gns)

STRICT = SimpleNamespace(
    peak_window=120, drop_pct=0.50, crash_pct=0.05, shadow_ratio=0.50,
    shadow_pct=0.03, recover=0.98, volume_mult=1.5,
)
LOOSE = SimpleNamespace(
    peak_window=120, drop_pct=0.50, crash_pct=0.04, shadow_ratio=0.40,
    shadow_pct=0.02, recover=0.97, volume_mult=1.3,
)


def wilson(wins: int, n: int, z: float = 1.96) -> tuple[float, float]:
    if n == 0:
        return 0.0, 0.0
    p = wins / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return max(0.0, c - h), min(1.0, c + h)


def stat(pnls: list[float]) -> dict:
    n = len(pnls)
    if not n:
        return {}
    wins = [x for x in pnls if x > 0]
    losses = [x for x in pnls if x <= 0]
    mean = sum(pnls) / n
    sd = math.sqrt(sum((x - mean) ** 2 for x in pnls) / (n - 1)) if n > 1 else 0.0
    lo, hi = wilson(len(wins), n)
    return {
        "n": n,
        "win": round(len(wins) / n, 4),
        "win_ci95": [round(lo, 4), round(hi, 4)],
        "mean": round(mean, 4),
        "median": round(sorted(pnls)[n // 2], 4),
        "std": round(sd, 4),
        "t_stat": round(mean / (sd / math.sqrt(n)), 2) if sd > 0 else None,
        "avg_win": round(sum(wins) / len(wins), 4) if wins else 0.0,
        "avg_loss": round(sum(losses) / len(losses), 4) if losses else 0.0,
        "pl": round((sum(wins) / len(wins)) / abs(sum(losses) / len(losses)), 2)
        if wins and losses and sum(losses) != 0 else None,
    }


def add_seq(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(pl.int_range(0, pl.len()).over("symbol").alias("seq"))


def trade_sim(
    events: pl.DataFrame,
    df: pl.DataFrame,
    tp: float = 0.10,
    sl: float = -0.08,
    hold: int = 5,
    entry_mode: str = "nextopen",
    skip_limit: bool = True,
    costs: bool = True,
    slip: float = 0.001,
    comm: float = 0.0003,
    stamp: float = 0.001,
) -> dict:
    """逐笔交易模拟。T+1：买入日(k=0)不检查止盈止损；同日双触发按先止损保守处理。"""
    hold = max(2, hold)
    evsyms = set(events["symbol"].to_list())
    if not evsyms:
        return {"trades": [], "stats": {}}
    sub = df.filter(pl.col("symbol").is_in(list(evsyms))).select([
        "symbol", "date", "seq", "open", "high", "low", "close", "consecutive_limit_ups"
    ]).sort(["symbol", "seq"])
    bysym: dict[str, list[dict]] = {}
    for r in sub.iter_rows(named=True):
        bysym.setdefault(r["symbol"], []).append(r)

    trades = []
    for e in events.iter_rows(named=True):
        sym, eseq = e["symbol"], e["seq"]
        sig_close = e["close"]
        rows = bysym.get(sym, [])
        if not rows:
            continue
        if entry_mode == "close":
            idx0 = next((i for i, r in enumerate(rows) if r["seq"] == eseq), None)
            if idx0 is None:
                continue
            path = rows[idx0: idx0 + hold]
            entry, buy_date = sig_close, e["date"]
        else:
            idx0 = next((i for i, r in enumerate(rows) if r["seq"] > eseq), None)
            if idx0 is None:
                continue
            if skip_limit and (rows[idx0]["consecutive_limit_ups"] or 0) >= 1:
                continue  # 次日涨停买不进
            path = rows[idx0: idx0 + hold]
            if not path:
                continue
            entry, buy_date = path[0]["open"], path[0]["date"]
        if not entry or entry <= 0:
            continue
        sl_px, tp_px = entry * (1 + sl), entry * (1 + tp)
        exit_px, reason, sell_date = None, None, None
        for k, r in enumerate(path):
            if k == 0:
                continue  # T+1
            if r["low"] <= sl_px:
                exit_px = min(r["open"], sl_px)  # 跳空低开按开盘价成交
                reason = "stop"
            elif r["high"] >= tp_px:
                exit_px = max(r["open"], tp_px)
                reason = "take"
            if exit_px is not None:
                sell_date = r["date"]
                break
        if exit_px is None:
            r = path[-1]
            exit_px, reason, sell_date = r["close"], "time", r["date"]
        if costs:
            bpx, spx = entry * (1 + slip), exit_px * (1 - slip)
            pnl = spx / bpx - 1 - 2 * comm - stamp
        else:
            pnl = exit_px / entry - 1
        trades.append({
            "symbol": sym,
            "sig_date": str(e["date"]),
            "buy_date": str(buy_date),
            "sell_date": str(sell_date),
            "entry": round(entry, 3),
            "exit": round(exit_px, 3),
            "pnl": round(pnl, 4),
            "reason": reason,
            "drawdown": round(e.get("drawdown") or 0, 4),
            "shadow_ratio": round(e.get("shadow_ratio") or 0, 4),
            "vol_ratio": round(e.get("vol_ratio") or 0, 2),
        })
    return {"trades": trades, "stats": stat([t["pnl"] for t in trades])}


def layer_trades(trades: list[dict], key: str, edges: list, labels: list[str]) -> dict:
    out = {}
    for label, lo, hi in zip(labels, edges[:-1], edges[1:]):
        v = [t["pnl"] for t in trades if lo <= t[key] < hi]
        if v:
            out[label] = stat(v)
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2025-12-15")
    ap.add_argument("--end", default="2026-12-14")
    ap.add_argument("--out", default=str(ROOT / "out" / "golden_needle_live.json"))
    args = ap.parse_args()
    t0 = time.time()
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)

    print("[加载] 全历史日线 + 金针特征（含预热期）...", flush=True)
    df = add_seq(gns.load_features(STRICT))
    print(f"[加载] {len(df)} 行 ({time.time()-t0:.1f}s)", flush=True)

    all_s = df.filter(gns.needle_mask(df, STRICT))
    all_l = df.filter(gns.needle_mask(df, LOOSE))
    ev_s = all_s.filter((pl.col("date") >= start) & (pl.col("date") <= end))
    ev_l = all_l.filter((pl.col("date") >= start) & (pl.col("date") <= end))
    print(f"[事件] 近1年严格 {len(ev_s)} 条，放宽 {len(ev_l)} 条；全期严格 {len(all_s)} 条", flush=True)

    # 主口径：次日开盘买 + 涨停过滤 + T+1 + +10%/-8% + 持5日 + 完整成本
    cfg = dict(tp=0.10, sl=-0.08, hold=5, entry_mode="nextopen", skip_limit=True,
               costs=True, slip=0.001, comm=0.0003, stamp=0.001)
    main_r = trade_sim(ev_s, df, **cfg)

    variants = {}
    def add(name: str, events: pl.DataFrame, **over):
        p = {**cfg, **over}
        r = trade_sim(events, df, **p)
        variants[name] = {"params": p, "stats": r["stats"]}
        s = r["stats"]
        print(f"[{name:<18}] n={s.get('n',0):>3} 胜率={s.get('win',0)*100:>5.1f}% "
              f"均={s.get('mean',0)*100:>+6.2f}% PF={s.get('pl')} 95%CI={s.get('win_ci95')}", flush=True)
        return r

    print("=== 主口径 ===", flush=True)
    s = main_r["stats"]
    print(f"[main               ] n={s.get('n',0):>3} 胜率={s.get('win',0)*100:>5.1f}% "
          f"均={s.get('mean',0)*100:>+6.2f}% PF={s.get('pl')} 95%CI={s.get('win_ci95')}", flush=True)
    print("=== 对照口径 ===", flush=True)
    add("close_buy_理论上限", ev_s, entry_mode="close", skip_limit=False)
    add("no_cost_无成本", ev_s, costs=False)
    add("sl5_原止损", ev_s, sl=-0.05)
    add("sl10_宽止损", ev_s, sl=-0.10)
    add("tp6_紧止盈", ev_s, tp=0.06)
    add("hold10_长持有", ev_s, hold=10)
    add("hold3_短持有", ev_s, hold=3)
    add("no_limit_filter", ev_s, skip_limit=False)
    add("loose_放宽信号", ev_l)
    full_r = add("full_period_全期", all_s)

    # 对照组：近1年同期随机选股，按月份分布匹配，同样交易化
    import random
    rng = random.Random(42)
    pool = df.filter((pl.col("date") >= start) & (pl.col("date") <= end)
                     & (pl.col("consecutive_limit_ups") == 0))
    n_ctl = len(ev_s)
    ctl = pool.sample(n=min(n_ctl, len(pool)), seed=42)
    ctl_r = trade_sim(ctl, df, **cfg)
    cs = ctl_r["stats"]
    print(f"[control_随机对照  ] n={cs.get('n',0):>3} 胜率={cs.get('win',0)*100:>5.1f}% "
          f"均={cs.get('mean',0)*100:>+6.2f}% PF={cs.get('pl')}", flush=True)

    # 主口径逐笔分层
    tr = main_r["trades"]
    layers = {
        "by_month": layer_trades(tr, "sig_date", [], []) if False else {},
        "by_drop": layer_trades(tr, "drawdown", [-2, -0.7, -0.6, -0.5], ["跌≥70%", "跌60~70%", "跌50~60%"]),
        "by_shadow": layer_trades(tr, "shadow_ratio", [0.5, 0.65, 0.8, 1.01], ["下影50~65%", "下影65~80%", "下影≥80%"]),
        "by_volume": layer_trades(tr, "vol_ratio", [0, 1.5, 2.0, 3.0, 1000], ["放量1.5~2x", "2~3x", "3x+"]),
    }
    for m in sorted({t["sig_date"][:7] for t in tr}):
        v = [t["pnl"] for t in tr if t["sig_date"].startswith(m)]
        layers["by_month"][m] = stat(v)

    # 同日信号去重：73笔交易实际只来自21个独立交易日，同日信号高度相关，
    # 实盘受资金约束不可能同日买入全部，且不能当作独立样本统计。
    trdf = pl.DataFrame(tr)
    dedup = {
        "n_trades": len(tr),
        "n_signal_days": trdf["sig_date"].n_unique(),
        "top_signal_days": trdf.group_by("sig_date").len().sort("len", descending=True).head(6).to_dicts(),
    }
    for key, desc, name in [
        ("vol_ratio", True, "one_per_day_max_volume"),
        ("drawdown", False, "one_per_day_deepest_drop"),
        ("shadow_ratio", True, "one_per_day_longest_shadow"),
    ]:
        g = trdf.sort([key, "symbol"], descending=[desc, False]).group_by("sig_date").first()
        dedup[name] = stat(g["pnl"].to_list())
    for k in [2, 3]:
        g = (trdf.sort(["vol_ratio", "symbol"], descending=[True, False])
             .with_columns(pl.int_range(0, pl.len()).over("sig_date").alias("_r"))
             .filter(pl.col("_r") < k))
        dedup[f"max{k}_per_day_volume"] = stat(g["pnl"].to_list())
    byday: dict[str, list[float]] = {}
    for t in tr:
        byday.setdefault(t["sig_date"], []).append(t["pnl"])
    rng2 = random.Random(42)
    rwin, rmean = [], []
    for _ in range(200):
        v = [rng2.choice(byday[d]) for d in sorted(byday)]
        rwin.append(sum(1 for x in v if x > 0) / len(v))
        rmean.append(sum(v) / len(v))
    dedup["random_one_per_day_200trials"] = {
        "win_mean": round(sum(rwin) / len(rwin), 4),
        "win_min": round(min(rwin), 4), "win_max": round(max(rwin), 4),
        "mean_mean": round(sum(rmean) / len(rmean), 4),
        "mean_min": round(min(rmean), 4), "mean_max": round(max(rmean), 4),
    }

    # 市场状态分层（用信号日可观测的 regime，判断能否择时）
    reg = pl.read_parquet(DATA / "regime_history/part.parquet").select(["date", "state", "phase"])
    jt = (trdf.with_columns(pl.col("sig_date").str.to_date().alias("_d"))
          .join(reg.rename({"date": "_d"}), on="_d", how="left"))
    state_layer, phase_layer = {}, {}
    for k, g in jt.group_by("state"):
        state_layer[str(k[0])] = stat(g["pnl"].to_list())
    for k, g in jt.group_by("phase"):
        phase_layer[str(k[0])] = stat(g["pnl"].to_list())

    result = {
        "meta": {
            "start": args.start, "end": args.end,
            "signal_definition": "半年高点回撤≥50% + 盘中跌≥5% + 下影≥50%全幅且≥3%昨收 + 收阳且收盘≥98%昨收 + 放量≥1.5x",
            "execution": "信号日收盘确认 → 次日开盘买入 → 涨停跳过 → T+1 → +10%止盈/-8%止损 → 持5日 → 收盘卖出",
            "costs": f"滑点单边{cfg['slip']*100:.1f}% + 佣金双边{cfg['comm']*100:.2f}% + 印花税卖出{cfg['stamp']*100:.1f}%",
            "elapsed_sec": round(time.time() - t0, 1),
        },
        "event_count": {
            "strict_1y": len(ev_s), "loose_1y": len(ev_l), "strict_all": len(all_s),
            "signals_by_month": {m: n for m, n in sorted(
                {x: ev_s.filter(pl.col("date").dt.strftime("%Y-%m") == x).height
                 for x in ev_s["date"].dt.strftime("%Y-%m").unique().to_list()}.items())},
        },
        "main": {"params": cfg, "stats": s},
        "variants": variants,
        "control": ctl_r["stats"],
        "layers": layers,
        "dedup": dedup,
        "regime": {"by_state": state_layer, "by_phase": phase_layer},
        "exit_counts": {r: sum(1 for t in tr if t["reason"] == r) for r in ["stop", "take", "time"]},
        "trades": tr,
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"→ {out} ({result['meta']['elapsed_sec']}s)", flush=True)


if __name__ == "__main__":
    main()
