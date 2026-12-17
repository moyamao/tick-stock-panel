"""「深跌 + 金针探底 + 放量」形态前瞻收益研究。

用户定义（2026-12-14 10:13）：
    - 半年左右下跌超过 50~70%（长期深度下跌）
    - 某日(周)再大幅下跌
    - 当天拉回（金针探底：长下影线、收盘拉回）
    - 伴随放量
    - 问：后面胜率如何

形态量化（参数化）：
    1. 半年深跌：close / rolling_max(high, peak_window=120) - 1 <= -drop_pct (默认50%)
    2. 当日再急跌：盘中最低较昨收 <= -crash_pct (默认5%)
    3. 金针探底（K线结构，关键）：
       a. 下影线占全幅比例 >= shadow_ratio (默认0.5)：(min(open,close)-low)/(high-low)
       b. 下影线长度相对昨收 >= shadow_pct (默认0.03)
       c. 收盘拉回：close > open（收阳）且 close >= prev_close*recover（默认0.98，接近收平/翻红）
    4. 放量：amount / MA20 >= volume_mult (默认1.5)

两个版本：严格版（用户原话口径）与放宽版（看稳健性）。
双重过滤验证：① 剔除2024 ② 极端跌停行情过滤（≥100家跌停后屏蔽10日，事前可观测）。

用法：
    ./backend/.venv/bin/python tools/golden_needle_study.py
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
import importlib.util
_spec = importlib.util.spec_from_file_location("brs", Path(__file__).with_name("bottom_reversal_study.py"))
brs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(brs)
_spec2 = importlib.util.spec_from_file_location("ef", Path(__file__).with_name("extreme_rebound_filter.py"))
ef = importlib.util.module_from_spec(_spec2)
_spec2.loader.exec_module(ef)

HORIZONS = [1, 3, 5, 10, 20]


def load_features(a) -> pl.DataFrame:
    frames = []
    for p in sorted((DATA / "kline_daily_enriched").glob("date=*/part.parquet")):
        d = p.parent.name.split("=")[1]
        if "2011-01-01" <= d <= "2026-12-14":
            frames.append(pl.read_parquet(
                p, columns=["symbol", "date", "open", "high", "low", "close",
                            "amount", "raw_close", "consecutive_limit_ups"]
            ))
    df = pl.concat(frames).sort(["symbol", "date"])
    inst = pl.read_parquet(DATA / "instruments/instruments.parquet", columns=["symbol", "name"])
    st = set(inst.filter(pl.col("name").str.contains("ST"))["symbol"].to_list())
    df = df.filter(~pl.col("symbol").is_in(st) & (pl.col("raw_close") >= 2))

    df = df.with_columns([
        pl.col("high").rolling_max(a.peak_window).over("symbol").alias("peak"),
        pl.col("close").shift(1).over("symbol").alias("prev_close"),
        pl.col("amount").rolling_mean(20).over("symbol").alias("vol_ma"),
    ])
    df = df.with_columns([
        (pl.col("close") / pl.col("peak") - 1).alias("drawdown"),
        (pl.col("amount") / pl.col("vol_ma")).alias("vol_ratio"),
        (pl.col("low") / pl.col("prev_close") - 1).alias("low_ret"),
        # 金针探底 K线结构
        ((pl.min_horizontal(pl.col("open"), pl.col("close")) - pl.col("low")) /
         (pl.col("high") - pl.col("low"))).alias("shadow_ratio"),
        ((pl.min_horizontal(pl.col("open"), pl.col("close")) - pl.col("low")) /
         pl.col("prev_close")).alias("shadow_pct"),
        (pl.col("close") / pl.col("prev_close")).alias("close_vs_prev"),
    ])
    for h in HORIZONS:
        df = df.with_columns(
            (pl.col("close").shift(-h).over("symbol") / pl.col("close") - 1).alias(f"f{h}")
        )
    return df


def needle_mask(df: pl.DataFrame, a) -> pl.Expr:
    return (
        (pl.col("drawdown") <= -a.drop_pct)
        & (pl.col("low_ret") <= -a.crash_pct)
        & (pl.col("shadow_ratio") >= a.shadow_ratio)
        & (pl.col("shadow_pct") >= a.shadow_pct)
        & (pl.col("close") > pl.col("open"))
        & (pl.col("close_vs_prev") >= a.recover)
        & (pl.col("vol_ratio") >= a.volume_mult)
    )


def summarize(ev: pl.DataFrame) -> dict:
    out = {}
    for h in HORIZONS:
        v = [x for x in ev[f"f{h}"].to_list() if x is not None]
        if not v:
            continue
        wins = [x for x in v if x > 0]
        losses = [x for x in v if x <= 0]
        out[f"f{h}"] = {
            "n": len(v),
            "win": round(len(wins) / len(v), 4),
            "mean": round(sum(v) / len(v), 4),
            "median": round(sorted(v)[len(v) // 2], 4),
            "avg_win": round(sum(wins) / len(wins), 4) if wins else 0,
            "avg_loss": round(sum(losses) / len(losses), 4) if losses else 0,
            "pl": round((sum(wins) / len(wins)) / abs(sum(losses) / len(losses)), 2)
            if wins and losses and sum(losses) != 0 else None,
        }
    return out


def layer(ev: pl.DataFrame, col: str, edges: list, labels: list[str]) -> dict:
    out = {}
    for label, lo, hi in zip(labels, edges[:-1], edges[1:]):
        g = ev.filter((pl.col(col) >= lo) & (pl.col(col) < hi))
        if len(g):
            f5 = summarize(g)["f5"]
            out[label] = {"n": len(g), "win": f5["win"], "mean": f5["mean"], "median": f5["median"]}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "out" / "golden_needle_study.json"))
    args = ap.parse_args()
    t0 = time.time()
    strict = SimpleNamespace(
        peak_window=120, drop_pct=0.50, crash_pct=0.05, shadow_ratio=0.50,
        shadow_pct=0.03, recover=0.98, volume_mult=1.5,
    )
    loose = SimpleNamespace(
        peak_window=120, drop_pct=0.50, crash_pct=0.04, shadow_ratio=0.40,
        shadow_pct=0.02, recover=0.97, volume_mult=1.3,
    )
    print("[加载] 全历史日线 + 金针特征 ...", flush=True)
    df = load_features(strict)
    print(f"[加载] {len(df)} 行 ({time.time()-t0:.1f}s)", flush=True)

    ev_s = df.filter(needle_mask(df, strict))
    ev_l = df.filter(needle_mask(df, loose))
    print(f"[事件] 严格版 {len(ev_s)} 条，放宽版 {len(ev_l)} 条", flush=True)

    blocked, panic_days = ef.build_block_dates(100, 10)

    result = {
        "params": {"strict": vars(strict), "loose": vars(loose), "filter": "跌停>=100家屏蔽10日"},
        "event_count": {"strict": len(ev_s), "loose": len(ev_l)},
        "n_panic_days": len(panic_days),
        "versions": {},
        "elapsed_sec": 0,
    }
    for name, ev in [("strict", ev_s), ("loose", ev_l)]:
        ex24 = ev.filter(pl.col("date").dt.year() != 2024)
        filtered = ev.filter(~pl.col("date").is_in(list(blocked)))
        # 对照组：同期同月随机
        n = len(ev)
        import random
        rng = random.Random(42)
        dates = df.select("date").unique().to_series().to_list()
        by_month = {}
        for d in dates:
            by_month.setdefault(str(d)[:7], []).append(d)
        picks = []
        for month, ds in sorted(by_month.items()):
            k = max(1, round(n * len(ds) / len(dates)))
            picks += [rng.choice(ds) for _ in range(k)]
        ctl_dates = set(picks[:n * 2])
        ctl = df.filter(pl.col("date").is_in(list(ctl_dates))).sample(n=min(n, len(df.filter(pl.col("date").is_in(list(ctl_dates))))), seed=42)

        byyear = {}
        for y, g in ev.group_by(pl.col("date").dt.year()):
            byyear[str(y)] = {"n": len(g), **summarize(g)}
        result["versions"][name] = {
            "all": summarize(ev),
            "ex2024": summarize(ex24),
            "filtered_extreme": summarize(filtered),
            "filtered_ex2024": summarize(filtered.filter(pl.col("date").dt.year() != 2024)),
            "control": summarize(ctl),
            "by_year": byyear,
            "by_drop": layer(ev, "drawdown", [-2, -0.7, -0.6, -0.5], ["跌≥70%", "跌60~70%", "跌50~60%"]),
            "by_shadow": layer(ev, "shadow_ratio", [0.5, 0.65, 0.8, 1.01], ["下影50~65%", "下影65~80%", "下影≥80%"]),
            "by_volume": layer(ev, "vol_ratio", [0, 1.5, 2.0, 3.0, 100], ["放量1.5~2x", "2~3x", "3x+"]),
        }
        for k in ["all", "ex2024", "filtered_extreme", "control"]:
            f5 = result["versions"][name][k].get("f5", {})
            print(f"[{name:<7} {k:<17}] n={f5.get('n',0):>5} 胜率={f5.get('win',0)*100:>5.1f}% "
                  f"均={f5.get('mean',0)*100:>+6.2f}% 中位={f5.get('median',0)*100:>+6.2f}%", flush=True)

    # 参数网格：drop × shadow_ratio × volume（严格基准，看剔2024与过滤后是否稳定）
    print("[网格] drop × shadow × volume ...", flush=True)
    grid = []
    for drop in [0.5, 0.6, 0.7]:
        for shadow in [0.4, 0.5, 0.6]:
            for vol in [1.3, 1.5, 2.0]:
                aa = SimpleNamespace(**{**vars(strict), "drop_pct": drop, "shadow_ratio": shadow, "volume_mult": vol})
                g = df.filter(needle_mask(df, aa))
                f_all = summarize(g)["f5"]
                f_ex = summarize(g.filter(pl.col("date").dt.year() != 2024))["f5"]
                f_flt = summarize(g.filter(~pl.col("date").is_in(list(blocked))))["f5"]
                grid.append({
                    "drop": drop, "shadow": shadow, "vol": vol,
                    "n": f_all["n"], "win": f_all["win"], "mean": f_all["mean"],
                    "ex24_n": f_ex["n"], "ex24_win": f_ex["win"], "ex24_mean": f_ex["mean"],
                    "flt_n": f_flt["n"], "flt_win": f_flt["win"], "flt_mean": f_flt["mean"],
                })
    result["grid"] = grid
    result["elapsed_sec"] = round(time.time() - t0, 1)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"→ {out} ({result['elapsed_sec']}s)", flush=True)


if __name__ == "__main__":
    main()
