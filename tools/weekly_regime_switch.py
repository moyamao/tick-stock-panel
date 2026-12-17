"""周线探底+放量确认策略：修正后的市场状态开关 · 近1年实盘对照。

上一版(weekly_probe_breakout_study.py)用的开关是单日 state ∈ {strong, lean_strong}
且 phase == repair。本脚本按 2026-12-14 的结论修正两处：
  1) state 改用 score 的 3/5 日均线（或连续N日），不再用单日标签（单日噪声极大）
  2) phase 不再把 repair（兜底档，历史占51%、近1年占88%）当成"有效状态"

对照开关（同一实盘口径：次日开盘买+涨停跳过+T+1+10%止盈/-8%止损+0.36%成本）：
  base        无过滤
  old         旧开关：单日 state∈{strong,lean_strong} 且 phase==repair
  state_only  仅单日 state∈{strong,lean_strong}（去掉phase条件）
  sma3_45/55/60   score 3日均 ≥ 阈值
  sma5_55     score 5日均 ≥ 55
  streak3     连续3日 state∈{strong,lean_strong}
  sma3_55_noebb   sma3≥55 且 phase!=ebb
  phase_up    仅 phase∈{ignite,rally}（repair 不算）
  combo       sma3≥55 且 phase∈{ignite,rally}

每个开关同时报：事件数、成交笔数、独立信号日数、全部笔胜率、每日1笔(放量优先)胜率。

用法：
    ./backend/.venv/bin/python tools/weekly_regime_switch.py
"""
from __future__ import annotations

import json
import random
import time
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"


def load_mod(name: str):
    import importlib.util
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


wp = load_mod("weekly_probe_breakout_study")
gnl = load_mod("golden_needle_live")


def build_regime() -> pl.DataFrame:
    """regime 时序 → 加 score 均线 / 连续偏强天数 / 阶段标记。"""
    reg = pl.read_parquet(DATA / "regime_history/part.parquet").sort("date")
    reg = reg.with_columns([
        pl.col("score").cast(pl.Float64).alias("_s"),
        pl.col("state").is_in(["strong", "lean_strong"]).cast(pl.Int8).alias("_pos"),
        pl.col("phase").is_in(["ignite", "rally"]).cast(pl.Int8).alias("_up_phase"),
    ])
    reg = reg.with_columns([
        pl.col("_s").rolling_mean(3).alias("sma3"),
        pl.col("_s").rolling_mean(5).alias("sma5"),
        pl.col("_pos").rolling_min(3).alias("streak3"),
    ])
    return reg.select(["date", "state", "phase", "score", "sma3", "sma5", "streak3", "_pos", "_up_phase"])


def attach(ev: pl.DataFrame, reg: pl.DataFrame) -> pl.DataFrame:
    return (ev.with_columns(pl.col("date").alias("_d"))
               .join(reg.rename({"date": "_d"}), on="_d", how="left"))


# 开关定义：返回布尔表达式（对带 regime 列的事件表）
SWITCHES = {
    "base":         lambda: pl.lit(True),
    "old":          lambda: (pl.col("_pos") == 1) & (pl.col("phase") == "repair"),
    "state_only":   lambda: (pl.col("_pos") == 1),
    "sma3_45":      lambda: (pl.col("sma3") >= 45),
    "sma3_55":      lambda: (pl.col("sma3") >= 55),
    "sma3_60":      lambda: (pl.col("sma3") >= 60),
    "sma5_55":      lambda: (pl.col("sma5") >= 55),
    "streak3":      lambda: (pl.col("streak3") == 1),
    "sma3_55_noebb": lambda: (pl.col("sma3") >= 55) & (pl.col("phase") != "ebb"),
    "phase_up":     lambda: (pl.col("_up_phase") == 1),
    "combo":        lambda: (pl.col("sma3") >= 55) & (pl.col("_up_phase") == 1),
}


def summarize(name: str, ev_sub: pl.DataFrame, df: pl.DataFrame, cfg: dict,
              reg_days: int) -> dict:
    """跑实盘模拟 + 独立信号日统计。"""
    n_ev = len(ev_sub)
    n_days = ev_sub["date"].n_unique() if n_ev else 0
    if n_ev == 0:
        return {"switch": name, "n_events": 0, "n_days": 0, "note": "样本为空"}
    sim = gnl.trade_sim(ev_sub, df, **cfg)
    tr = sim["trades"]
    stats = sim["stats"]
    out = {
        "switch": name,
        "n_events": n_ev,
        "n_days": n_days,
        "n_trades": stats.get("n", 0),
        "win": stats.get("win"),
        "win_ci95": stats.get("win_ci95"),
        "mean": stats.get("mean"),
        "median": stats.get("median"),
        "t_stat": stats.get("t_stat"),
        "pl": stats.get("pl"),
        "exit_counts": {r: sum(1 for t in tr if t["reason"] == r) for r in ["stop", "take", "time"]},
    }
    # 每日1笔（放量优先）—— 修掉同日聚集信号被当独立样本的问题
    trdf = pl.DataFrame(tr) if tr else pl.DataFrame({"sig_date": [], "pnl": [], "vol_ratio": []})
    if tr:
        g = trdf.sort(["vol_ratio", "symbol"], descending=[True, False]).group_by("sig_date").first()
        out["one_per_day"] = gnl.stat(g["pnl"].to_list())
        out["n_trade_days"] = trdf["sig_date"].n_unique()
    else:
        out["one_per_day"] = {}
        out["n_trade_days"] = 0
    return out


def main() -> None:
    t0 = time.time()
    print("[加载] 全历史日线 + 周线聚合 ...", flush=True)
    df, wk = wp.build(wp.W)
    ev = wp.confirm_events(df, wk, wp.W)
    start, end = date(2025, 12, 15), date(2026, 12, 14)
    ev1 = ev.filter((pl.col("date") >= start) & (pl.col("date") <= end))
    print(f"[事件] 近1年 {len(ev1)} 条 / {ev1['date'].n_unique()} 个独立信号日", flush=True)

    reg = build_regime()
    joined = attach(ev1, reg)
    n_match = joined["state"].drop_nulls().len()
    print(f"[对齐] regime 覆盖 {n_match}/{len(joined)} 条（其余日期无状态数据）", flush=True)

    cfg = dict(tp=0.10, sl=-0.08, hold=5, entry_mode="nextopen", skip_limit=True,
               costs=True, slip=0.001, comm=0.0003, stamp=0.001)
    results = []
    for name, fn in SWITCHES.items():
        sub = joined.filter(fn())
        r = summarize(name, sub, df, cfg, n_match)
        results.append(r)
        w = r.get("win")
        m = r.get("mean")
        o = r.get("one_per_day", {})
        print(f"[{name:<15}] 事件{r['n_events']:>4} 日{r['n_days']:>3} 成交{r.get('n_trades',0):>4} "
              f"胜率={w*100:>5.1f}% 均={m*100:>+6.2f}% "
              f"| 每日1笔 n={o.get('n',0):>3} 胜率={o.get('win',0)*100:>5.1f}% 均={o.get('mean',0)*100:>+6.2f}%",
              flush=True)

    # 全期对照（同一开关，确认不是只在近1年调参）—— 用剔2024口径
    full_joined = attach(ev.filter(pl.col("date").dt.year() != 2024), reg)
    full_res = []
    for name in ["base", "old", "sma3_55", "streak3", "phase_up", "combo"]:
        sub = full_joined.filter(SWITCHES[name]())
        r = summarize(name, sub, df, cfg, n_match)
        full_res.append({k: r[k] for k in ["switch", "n_events", "n_trades", "win", "mean", "t_stat", "one_per_day", "n_trade_days"]})
    print("[全期剔2024对照]", flush=True)
    for r in full_res:
        o = r.get("one_per_day", {})
        print(f"  {r['switch']:<12} n={r['n_trades']:>5} 胜率={r['win']*100:>5.1f}% 均={r['mean']*100:>+6.2f}% "
              f"| 每日1笔 n={o.get('n',0):>4} 胜率={o.get('win',0)*100:>5.1f}% 均={o.get('mean',0)*100:>+6.2f}%", flush=True)

    # 逐笔（base / sma3_55 / combo 三个代表）
    trades_by = {}
    for name in ["base", "sma3_55", "combo"]:
        sub = joined.filter(SWITCHES[name]())
        sim = gnl.trade_sim(sub, df, **cfg)
        trades_by[name] = sim["trades"]

    result = {
        "meta": {
            "start": str(start), "end": str(end),
            "params": cfg,
            "note": "score均线用regime当日收盘值，事件确认亦收盘后，次日开盘买 → 不构成前视",
            "regime_match": n_match,
            "elapsed_sec": round(time.time() - t0, 1),
        },
        "switches": results,
        "full_ex2024": full_res,
        "trades": trades_by,
        "regime_dist": {
            "phase": reg.filter(pl.col("date") >= start).group_by("phase").len().sort("len", descending=True).to_dicts(),
            "state": reg.filter(pl.col("date") >= start).group_by("state").len().sort("len", descending=True).to_dicts(),
        },
    }
    out = ROOT / "out" / "weekly_regime_switch.json"
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"→ {out} ({result['meta']['elapsed_sec']}s)", flush=True)


if __name__ == "__main__":
    main()
