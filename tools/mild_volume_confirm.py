"""确认口径改造：把「单日放量上涨确认」换成「连续2日温和放量+不追高」。

用户方向（2026-12-14）：上一轮建议把周线形态后的确认从「当日放量上涨」（涨≥3%+量≥1.5x，
容易追到涨停日损耗）改成「连续2日温和放量+不追高」，看能否把近1年实盘胜率从38.9%拉回来。

新口径（事件日 = 连续2日窗口的第2日收盘，形态与确认均收盘可知，无前视）：
    - 温和放量单日：量比∈[vol_lo, vol_hi]、涨幅∈[ret_lo, ret_hi]、收阳
    - 连续2日：第t日和第t+1日都满足上述单日条件
    - 周线形态后 confirm_days 日内首个「连续2日窗口」，事件日=窗口第2日

对照口径：旧 confirm_events（单日涨≥3%+量≥1.5x+收阳）。

实盘口径统一：次日开盘买+涨停跳过+T+1+10%止盈/-8%止损+5日上限+0.36%成本。
所有口径都报：全期、近1年、独立信号日数、每日1笔去重、t统计。

用法：
    ./backend/.venv/bin/python tools/mild_volume_confirm.py
"""
from __future__ import annotations

import importlib.util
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
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


wp = load_mod("weekly_probe_breakout_study")
gnl = load_mod("golden_needle_live")

# 确认口径候选（vol=[量比下界,上界]，ret=[涨幅下界,上界]）
VARIANTS = {
    "old_single": None,  # 用旧 confirm_events
    "mild_base":  SimpleNamespace(m_vol_lo=1.1, m_vol_hi=1.8, m_ret_lo=0.005, m_ret_hi=0.04),
    "mild_strict":SimpleNamespace(m_vol_lo=1.2, m_vol_hi=1.5, m_ret_lo=0.005, m_ret_hi=0.03),
    "mild_wide":  SimpleNamespace(m_vol_lo=1.0, m_vol_hi=1.8, m_ret_lo=0.005, m_ret_hi=0.05),
    "mild_mid":   SimpleNamespace(m_vol_lo=1.2, m_vol_hi=2.0, m_ret_lo=0.005, m_ret_hi=0.04),
}

CLOSE_COLS = ["symbol", "seq", "date", "close", "open", "ret", "vol_ratio", "drawdown",
              "consecutive_limit_ups", "f1", "f3", "f5", "f10", "f20"]


def mild_events(df: pl.DataFrame, wk: pl.DataFrame, a, cfg) -> pl.DataFrame:
    """连续2日温和放量+不追高，事件日=第2日。"""
    day = df.filter(
        (pl.col("vol_ratio") >= a.m_vol_lo) & (pl.col("vol_ratio") <= a.m_vol_hi)
        & (pl.col("ret") >= a.m_ret_lo) & (pl.col("ret") <= a.m_ret_hi)
        & (pl.col("close") > pl.col("open"))
    )
    cols = [c for c in CLOSE_COLS + ["shadow_ratio"] if c in day.columns]
    # 第1日：满足条件的seq，期望下一日(seq+1)也满足
    d1 = day.select(["symbol", (pl.col("seq") + 1).alias("seq2")])
    # 第2日：作为确认日，携带全部特征
    d2 = day.select(cols).rename({"seq": "seq2", "date": "date2", "close": "close2"})
    pair = d1.join(d2, on=["symbol", "seq2"], how="inner")

    ws = (wk.with_columns([
        pl.when(
            (pl.col("body_ratio") <= cfg.cross_body)
            & (pl.col("lower_ratio") >= cfg.cross_shadow)
            & (pl.col("upper_ratio") >= cfg.cross_shadow)
        ).then(pl.lit("cross"))
        .when(
            (pl.col("lower_ratio") >= cfg.hammer_lower)
            & (pl.col("upper_ratio") <= cfg.hammer_upper)
            & (pl.col("body_ratio") <= cfg.hammer_body)
        ).then(pl.lit("hammer"))
        .otherwise(pl.lit(None)).alias("wk_type"),
        (pl.col("lower") / pl.col("rng")).alias("shadow_ratio"),
    ]).filter(pl.col("wk_type").is_not_null() & (pl.col("w_drawdown") <= -cfg.drop_pct))
       .select(["symbol", "seq", "date", "wk_type", "w_drawdown"])
       .rename({"seq": "wk_seq", "date": "wk_date"}))

    j = pair.join(ws, on="symbol", how="inner")
    j = (j.filter((pl.col("seq2") > pl.col("wk_seq"))
                  & (pl.col("seq2") <= pl.col("wk_seq") + cfg.confirm_days))
         .sort(["symbol", "wk_date", "seq2"])
         .group_by(["symbol", "wk_date"]).first()
         .rename({"seq2": "seq", "date2": "date", "close2": "close"}))
    return j


def trade_stats(ev1: pl.DataFrame, df: pl.DataFrame, cfg_cost: dict) -> dict:
    sim = gnl.trade_sim(ev1, df, **cfg_cost)
    tr = sim["trades"]
    trdf = pl.DataFrame(tr) if tr else pl.DataFrame({"sig_date": [], "pnl": []})
    n_days = trdf["sig_date"].n_unique()
    out = {"stats": sim["stats"], "n_trades": len(tr), "n_signal_days": n_days}
    # 每日1笔：按vol_ratio最大 / drawdown最深
    for k, desc, name in [
        ("vol_ratio", True, "one_per_day_max_volume"),
        ("drawdown", False, "one_per_day_deepest_drop"),
    ]:
        if tr and k in trdf.columns:
            g = trdf.sort([k, "symbol"], descending=[desc, False]).group_by("sig_date").first()
            out[name] = gnl.stat(g["pnl"].to_list())
    # 随机每日1笔 200次
    byday: dict[str, list[float]] = {}
    for t in tr:
        byday.setdefault(t["sig_date"], []).append(t["pnl"])
    if byday:
        r2 = random.Random(42)
        rw, rm = [], []
        for _ in range(200):
            v = [r2.choice(byday[d]) for d in sorted(byday)]
            rw.append(sum(1 for x in v if x > 0) / len(v))
            rm.append(sum(v) / len(v))
        out["random_one_per_day_200trials"] = {
            "win_mean": round(sum(rw) / len(rw), 4),
            "win_min": round(min(rw), 4), "win_max": round(max(rw), 4),
            "mean_mean": round(sum(rm) / len(rm), 4),
        }
    out["trades"] = tr
    return out


def main() -> None:
    t0 = time.time()
    print("[加载] 全历史日线+周线 ...", flush=True)
    df, wk = wp.build(wp.W)
    print(f"[加载] 日线{len(df)} 周线{len(wk)} ({time.time()-t0:.1f}s)", flush=True)

    cfg_cost = dict(tp=0.10, sl=-0.08, hold=5, entry_mode="nextopen", skip_limit=True,
                    costs=True, slip=0.001, comm=0.0003, stamp=0.001)
    start, end = date(2025, 12, 15), date(2026, 12, 14)

    result: dict = {"params": cfg_cost, "period": [str(start), str(end)], "variants": {},
                    "meta": {"elapsed_sec": 0}}

    for name, a in VARIANTS.items():
        if a is None:
            ev = wp.confirm_events(df, wk, wp.W)
            desc = "旧:单日涨≥3%+量≥1.5x+收阳"
        else:
            ev = mild_events(df, wk, a, wp.W)
            desc = f"新:连续2日 量比[{a.m_vol_lo},{a.m_vol_hi}] 涨幅[{a.m_ret_lo},{a.m_ret_hi}] 收阳"
        ex24 = ev.filter(pl.col("date").dt.year() != 2024)
        ev1 = ev.filter((pl.col("date") >= start) & (pl.col("date") <= end))
        # 全期理论 f5
        th_all = wp.horizons(ev)["f5"]
        th_ex24 = wp.horizons(ex24)["f5"]
        th_1y = wp.horizons(ev1)["f5"]
        # 全期实盘（剔2024）+ 近1年实盘
        full_ex = trade_stats(ex24, df, cfg_cost)  # 含每日1笔去重
        live_full_ex = full_ex["stats"]
        live1 = trade_stats(ev1, df, cfg_cost)
        s1 = live1["stats"]
        od = live1.get("one_per_day_max_volume", {})
        rnd = live1.get("random_one_per_day_200trials", {})
        result["variants"][name] = {
            "desc": desc,
            "n_total": len(ev), "n_ex2024": len(ex24), "n_1y": len(ev1),
            "theory_all": th_all, "theory_ex2024": th_ex24, "theory_1y": th_1y,
            "live_full_ex2024": live_full_ex,
            "live_full_ex2024_dedup": {k: full_ex[k] for k in ["one_per_day_max_volume",
                                                               "one_per_day_deepest_drop",
                                                               "random_one_per_day_200trials"]},
            "live_1y": {k: live1[k] for k in ["n_trades", "n_signal_days", "stats",
                                              "one_per_day_max_volume", "one_per_day_deepest_drop",
                                              "random_one_per_day_200trials"]},
            "trades_1y": live1["trades"],
        }
        print(f"[{name:<12}] n={len(ev):>5} 近1年{len(ev1):>4}笔/{live1['n_signal_days']:>2}日 "
              f"实盘胜率={s1.get('win',0)*100:>5.1f}% 均={s1.get('mean',0)*100:>+6.2f}% "
              f"每日1笔={od.get('win',0)*100:>5.1f}%/{od.get('mean',0)*100:>+6.2f}% "
              f"随机1笔={rnd.get('win_mean',0)*100:>5.1f}%/{rnd.get('mean_mean',0)*100:>+6.2f}%", flush=True)

    # 诊断：近1年按独立信号日拆解，看改善是否靠少数日子（选日不选股）
    diag = {}
    for name in ["old_single", "mild_base", "mild_mid", "mild_wide"]:
        ts = result["variants"][name]["trades_1y"]
        byday: dict[str, list[float]] = {}
        for t in ts:
            byday.setdefault(t["sig_date"], []).append(t["pnl"])
        days = []
        for d in sorted(byday):
            v = byday[d]
            days.append({"date": d, "n": len(v), "win": sum(1 for x in v if x > 0) / len(v),
                         "mean": sum(v) / len(v)})
        # 正贡献集中在几日：按日均收益排序，前3日的合计贡献占比
        pos = sorted([x for x in days if x["mean"] > 0], key=lambda x: -x["mean"] * x["n"])
        tot_pos = sum(x["mean"] * x["n"] for x in pos)
        top3 = sum(x["mean"] * x["n"] for x in pos[:3])
        diag[name] = {
            "n_days": len(days),
            "top3_pos_share": round(top3 / tot_pos, 3) if tot_pos > 0 else 0,
            "top_days": pos[:6],
            "all_days": days,
        }
    result["day_concentration"] = diag

    result["meta"]["elapsed_sec"] = round(time.time() - t0, 1)
    out = ROOT / "out" / "mild_volume_confirm.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"→ {out} ({result['meta']['elapsed_sec']}s)", flush=True)


if __name__ == "__main__":
    main()
