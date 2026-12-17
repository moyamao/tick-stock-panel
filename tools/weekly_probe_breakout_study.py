"""深跌后「周线十字星/单针探底 → 日线放量上涨确认」事件研究 + 近1年实盘验证。

用户定义（2026-12-14 10:31）：
    - 深跌后（半年跌50~70%）
    - 出现周线十字形 / 单针探底等技术形态
    - 后面出现单日放量上涨（确认信号）
    - 问后面胜率

与之前形态的本质区别：周线定底部结构、日线等确认，多周期共振；不在探底当天进场，
而在放量上涨确认日进场，过滤掉"假探底后继续阴跌"的样本。

事件日 = 日线放量上涨确认日（无前视：收益从确认日算，形态与确认均为当日收盘可知）。

用法：
    ./backend/.venv/bin/python tools/weekly_probe_breakout_study.py
"""
from __future__ import annotations

import argparse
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
H = [1, 3, 5, 10, 20]


def load_mod(name: str):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


gns = load_mod("golden_needle_study")
ef = load_mod("extreme_rebound_filter")
gnl = load_mod("golden_needle_live")

W = SimpleNamespace(
    peak_window=120, drop_pct=0.50,
    cross_body=0.15, cross_shadow=0.30,          # 周线十字星
    hammer_lower=0.50, hammer_upper=0.15, hammer_body=0.30,  # 周线单针探底
    confirm_days=10, confirm_rise=0.03, confirm_vol=1.5,     # 日线放量上涨确认
)


def horizons(ev: pl.DataFrame) -> dict:
    out = {}
    for h in H:
        v = [x for x in ev[f"f{h}"].to_list() if x is not None]
        out[f"f{h}"] = gnl.stat(v)
    return out


def build(a) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    df = gns.load_features(SimpleNamespace(peak_window=a.peak_window))
    df = df.with_columns([
        pl.int_range(0, pl.len()).over("symbol").cast(pl.Int32).alias("seq"),
        (pl.col("close") / pl.col("prev_close") - 1).alias("ret"),
    ])
    # 周线聚合：每周最后一个交易日代表该周
    d2 = df.with_columns(pl.col("date").dt.truncate("1w").alias("week"))
    wk = (d2.group_by(["symbol", "week"], maintain_order=True).agg([
        pl.col("date").last().alias("date"),
        pl.col("seq").last().alias("seq"),
        pl.col("open").first().alias("w_open"),
        pl.col("high").max().alias("w_high"),
        pl.col("low").min().alias("w_low"),
        pl.col("close").last().alias("w_close"),
        pl.col("drawdown").last().alias("w_drawdown"),
    ]))
    wk = wk.with_columns([
        (pl.col("w_close") - pl.col("w_open")).abs().alias("body"),
        (pl.col("w_high") - pl.col("w_low")).alias("rng"),
        (pl.min_horizontal(pl.col("w_open"), pl.col("w_close")) - pl.col("w_low")).alias("lower"),
        (pl.col("w_high") - pl.max_horizontal(pl.col("w_open"), pl.col("w_close"))).alias("upper"),
    ]).with_columns([
        (pl.col("body") / pl.col("rng")).alias("body_ratio"),
        (pl.col("lower") / pl.col("rng")).alias("lower_ratio"),
        (pl.col("upper") / pl.col("rng")).alias("upper_ratio"),
    ])
    return df, wk


def week_mask(wk: pl.DataFrame, a) -> pl.Expr:
    cross = ((pl.col("body_ratio") <= a.cross_body)
             & (pl.col("lower_ratio") >= a.cross_shadow)
             & (pl.col("upper_ratio") >= a.cross_shadow))
    hammer = ((pl.col("lower_ratio") >= a.hammer_lower)
              & (pl.col("upper_ratio") <= a.hammer_upper)
              & (pl.col("body_ratio") <= a.hammer_body))
    return ((cross | hammer) & (pl.col("w_drawdown") <= -a.drop_pct))


def confirm_events(df: pl.DataFrame, wk: pl.DataFrame, a) -> pl.DataFrame:
    up = df.filter((pl.col("ret") >= a.confirm_rise)
                   & (pl.col("vol_ratio") >= a.confirm_vol)
                   & (pl.col("close") > pl.col("open")))
    cross = ((pl.col("body_ratio") <= a.cross_body)
             & (pl.col("lower_ratio") >= a.cross_shadow)
             & (pl.col("upper_ratio") >= a.cross_shadow))
    hammer = ((pl.col("lower_ratio") >= a.hammer_lower)
              & (pl.col("upper_ratio") <= a.hammer_upper)
              & (pl.col("body_ratio") <= a.hammer_body))
    ws = (wk.with_columns([
        pl.when(cross).then(pl.lit("cross"))
          .when(hammer).then(pl.lit("hammer"))
          .otherwise(pl.lit(None)).alias("wk_type"),
        (pl.col("lower") / pl.col("rng")).alias("shadow_ratio"),
    ]).filter(pl.col("wk_type").is_not_null() & (pl.col("w_drawdown") <= -a.drop_pct))
       .select(["symbol", "date", "seq", "wk_type", "w_drawdown", "shadow_ratio", "body_ratio"])
       .rename({"date": "wk_date", "seq": "wk_seq"}))
    j = ws.join(up.select([
        "symbol", "date", "seq", "ret", "vol_ratio", "close",
        "consecutive_limit_ups", "drawdown", "f1", "f3", "f5", "f10", "f20",
    ]), on="symbol", how="left")
    j = (j.filter((pl.col("seq") > pl.col("wk_seq"))
                  & (pl.col("seq") <= pl.col("wk_seq") + a.confirm_days))
         .sort(["symbol", "wk_date", "seq"])
         .group_by(["symbol", "wk_date"]).first())
    return j


def layer_events(ev: pl.DataFrame, col: str, edges: list, labels: list[str]) -> dict:
    out = {}
    for label, lo, hi in zip(labels, edges[:-1], edges[1:]):
        g = ev.filter((pl.col(col) >= lo) & (pl.col(col) < hi))
        if len(g):
            out[label] = {"n": len(g), **horizons(g)}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "out" / "weekly_probe_breakout.json"))
    args = ap.parse_args()
    t0 = time.time()
    print("[加载] 全历史日线 + 周线聚合 ...", flush=True)
    df, wk = build(W)
    print(f"[加载] 日线 {len(df)} 行 / 周线 {len(wk)} 行 ({time.time()-t0:.1f}s)", flush=True)

    ev = confirm_events(df, wk, W)
    print(f"[事件] 深跌周形态+日线放量确认 {len(ev)} 条", flush=True)
    for k, g in ev.group_by("wk_type"):
        print(f"  {k[0]}: {len(g)} 条", flush=True)

    blocked, panic = ef.build_block_dates(100, 10)
    ex24 = ev.filter(pl.col("date").dt.year() != 2024)
    flt = ev.filter(~pl.col("date").is_in(list(blocked)))

    # 对照组：按事件月份从同期日线随机抽等量的票
    rng = random.Random(42)
    months = sorted(set(ev["date"].dt.strftime("%Y-%m").to_list()))
    pool = df.filter(pl.col("date").dt.strftime("%Y-%m").is_in(months))
    ctl = pool.sample(n=min(len(ev), len(pool)), seed=42)

    byyear = {}
    for y, g in ev.group_by(pl.col("date").dt.year()):
        byyear[str(y)] = {"n": len(g), **horizons(g)}

    result = {
        "meta": {
            "definition": (
                f"深跌(120日高点回撤≥{W.drop_pct:.0%}) → 周线十字星(实体≤{W.cross_body:.0%}、上下影≥{W.cross_shadow:.0%})"
                f"或周线单针探底(下影≥{W.hammer_lower:.0%}、上影≤{W.hammer_upper:.0%}、实体≤{W.hammer_body:.0%})"
                f" → {W.confirm_days}日内首个日线放量上涨(涨≥{W.confirm_rise:.0%}、量≥{W.confirm_vol}x、收阳)确认"
            ),
            "event_day": "日线放量上涨确认日（形态与确认均当日收盘可知，无前视）",
            "filter": "跌停≥100家屏蔽10日",
            "elapsed_sec": 0,
        },
        "event_count": {"total": len(ev), "n_panic_days": len(panic)},
        "all": horizons(ev),
        "ex2024": horizons(ex24),
        "filtered_extreme": horizons(flt),
        "filtered_ex2024": horizons(flt.filter(pl.col("date").dt.year() != 2024)),
        "control": horizons(ctl),
        "by_type": {str(k[0]): {"n": len(g), **horizons(g)} for k, g in ev.group_by("wk_type")},
        "by_year": byyear,
        "by_drop": layer_events(ev, "w_drawdown", [-2, -0.7, -0.6, -0.5], ["跌≥70%", "跌60~70%", "跌50~60%"]),
        "by_confirm": layer_events(ev, "vol_ratio", [0, 1.5, 2.0, 3.0, 1000], ["确认放量1.5~2x", "2~3x", "3x+"]),
    }
    for k in ["all", "ex2024", "filtered_extreme", "control"]:
        s = (ex24 if k == "ex2024" else flt if k == "filtered_extreme" else ctl if k == "control" else ev)
        f5 = result[k]["f5"]
        print(f"[{k:<18}] n={f5['n']:>5} 胜率={f5['win']*100:>5.1f}% 均={f5['mean']*100:>+6.2f}% "
              f"中位={f5['median']*100:>+6.2f}% t={f5['t_stat']}", flush=True)

    # 参数网格：周形态参数 × 深跌门槛（确认条件固定）
    print("[网格] 十字星/单针参数 × 深跌门槛 ...", flush=True)
    grid = []
    for drop in [0.5, 0.6, 0.7]:
        for body in [0.10, 0.15, 0.20]:
            for shadow in [0.25, 0.30, 0.40]:
                aa = SimpleNamespace(**{**vars(W), "drop_pct": drop, "cross_body": body, "cross_shadow": shadow})
                gg = confirm_events(df, wk, aa)
                f = horizons(gg)["f5"]
                fe = horizons(gg.filter(pl.col("date").dt.year() != 2024))["f5"]
                ff = horizons(gg.filter(~pl.col("date").is_in(list(blocked))))["f5"]
                grid.append({
                    "drop": drop, "body": body, "shadow": shadow,
                    "n": f["n"], "win": f["win"], "mean": f["mean"],
                    "ex_n": fe["n"], "ex_win": fe["win"], "ex_mean": fe["mean"],
                    "flt_n": ff["n"], "flt_win": ff["win"], "flt_mean": ff["mean"],
                })
    result["grid"] = grid

    # 近1年实盘口径验证
    print("[实盘] 近1年验证 ...", flush=True)
    start, end = date(2025, 12, 15), date(2026, 12, 14)
    ev1 = ev.filter((pl.col("date") >= start) & (pl.col("date") <= end))
    cfg = dict(tp=0.10, sl=-0.08, hold=5, entry_mode="nextopen", skip_limit=True,
               costs=True, slip=0.001, comm=0.0003, stamp=0.001)
    sim = gnl.trade_sim(ev1, df, **cfg)
    tr = sim["trades"]
    wkmap = {(r["symbol"], str(r["date"])): r["wk_type"] for r in ev1.iter_rows(named=True)}
    for t in tr:
        t["wk_type"] = wkmap.get((t["symbol"], t["sig_date"]), "-")
    trdf = pl.DataFrame(tr) if tr else pl.DataFrame({"sig_date": [], "pnl": []})
    dedup = {"n_trades": len(tr), "n_signal_days": trdf["sig_date"].n_unique()}
    for k, desc, name in [
        ("vol_ratio", True, "one_per_day_max_volume"),
        ("drawdown", False, "one_per_day_deepest_drop"),
    ]:
        if tr:
            g = trdf.sort([k, "symbol"], descending=[desc, False]).group_by("sig_date").first()
            dedup[name] = gnl.stat(g["pnl"].to_list())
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
        dedup["random_one_per_day_200trials"] = {
            "win_mean": round(sum(rw) / len(rw), 4),
            "win_min": round(min(rw), 4), "win_max": round(max(rw), 4),
            "mean_mean": round(sum(rm) / len(rm), 4),
            "mean_min": round(min(rm), 4), "mean_max": round(max(rm), 4),
        }
    result["live"] = {
        "start": str(start), "end": str(end), "params": cfg,
        "event_count_1y": len(ev1), "stats": sim["stats"], "dedup": dedup,
        "exit_counts": {r: sum(1 for t in tr if t["reason"] == r) for r in ["stop", "take", "time"]},
        "trades": tr,
    }
    ls = sim["stats"]
    print(f"[实盘 近1年] n={ls.get('n',0)} 胜率={ls.get('win',0)*100:.1f}% 均={ls.get('mean',0)*100:+.2f}% "
          f"独立信号日={dedup['n_signal_days']}", flush=True)

    # 拆解「全期有效 / 近1年失效」：全期同口径实盘 + 近1年理论对照 + 市场状态分层
    full_sim = gnl.trade_sim(ev, df, **cfg)
    full_ex24_sim = gnl.trade_sim(ev.filter(pl.col("date").dt.year() != 2024), df, **cfg)
    result["live_full"] = {
        "all": full_sim["stats"],
        "ex2024": full_ex24_sim["stats"],
        "recent_1y_theory": {h: horizons(ev1)[h] for h in ["f1", "f3", "f5", "f10", "f20"]},
    }
    reg = pl.read_parquet(DATA / "regime_history/part.parquet").select(["date", "state", "phase"])
    jr = (ev.with_columns(pl.col("date").alias("_d"))
          .join(reg.rename({"date": "_d"}), on="_d", how="left")
          .filter(pl.col("date").dt.year() != 2024))
    result["regime_theory_ex2024"] = {
        "by_state": {str(k[0]): {"n": len(g), **horizons(g)} for k, g in jr.group_by("state") if len(g) >= 30},
        "by_phase": {str(k[0]): {"n": len(g), **horizons(g)} for k, g in jr.group_by("phase") if len(g) >= 30},
    }
    result["by_confirm_rise"] = layer_events(
        ev, "ret", [0.03, 0.05, 0.07, 0.10, 1.0],
        ["确认涨3~5%", "涨5~7%", "涨7~10%", "涨停/涨10%+"],
    )
    print(f"[全期实盘] 全期 {full_sim['stats']['win']*100:.1f}%/{full_sim['stats']['mean']*100:+.2f}% "
          f"剔2024 {full_ex24_sim['stats']['win']*100:.1f}%/{full_ex24_sim['stats']['mean']*100:+.2f}%", flush=True)

    result["meta"]["elapsed_sec"] = round(time.time() - t0, 1)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"→ {out} ({result['meta']['elapsed_sec']}s)", flush=True)


if __name__ == "__main__":
    main()
