"""「较长时间大幅下跌后的底部」+ 杀跌放量上涨 形态研究（重定义底部）。

用户澄清（2026-12-14）：底部 = 经过较长时间的一段大幅下跌之后的位置，
而不是「处于近 N 日价格区间的低分位」（旧口径可能只是刚跌一两天）。

旧口径 bottom_pos：close 在近60日 [low_min, high_max] 区间的分位 ≤25%
新口径 downtrend bottom（四个条件同时满足）：
    1. 从前期高点回撤够深：close / rolling_max(high, peak_window) - 1 <= -drop_pct
    2. 下跌持续够久：峰值出现在至少 min_duration 个交易日之前
    3. 均线空头排列：MA5 < MA20 < MA60
    4. 处于近期低位：close 在近 low_window 日区间分位 <= low_pct（避免反弹到半山腰还叫底部）

信号（杀跌+放量上涨）保持不变，只替换底部定义，看真实"长期下跌底部"后的胜率/盈利。

用法：
    ./backend/.venv/bin/python tools/bottom_trend_study.py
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
import importlib.util
_spec = importlib.util.spec_from_file_location("brs", Path(__file__).with_name("bottom_reversal_study.py"))
brs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(brs)


def load_and_base(start: str, end: str, a) -> pl.DataFrame:
    """加载日线，加基础特征（ret/vol_ratio/旧bottom_pos/f1..f20）与趋势特征。"""
    frames = []
    for p in sorted((DATA / "kline_daily_enriched").glob("date=*/part.parquet")):
        d = p.parent.name.split("=")[1]
        if start <= d <= end:
            frames.append(pl.read_parquet(
                p, columns=["symbol", "date", "open", "high", "low", "close",
                            "amount", "raw_close", "consecutive_limit_ups"]
            ))
    df = pl.concat(frames).sort(["symbol", "date"])
    inst = pl.read_parquet(DATA / "instruments/instruments.parquet", columns=["symbol", "name"])
    st = set(inst.filter(pl.col("name").str.contains("ST"))["symbol"].to_list())
    df = df.filter(~pl.col("symbol").is_in(st) & (pl.col("raw_close") >= 2))
    df = brs.add_features(df, a)  # prev_close/ret/low_ret/vol_ratio/bottom_pos/f1..f20/had_crash_recent

    # ── 趋势性下跌特征 ──
    # 前期高点（过去 peak_window 日的最高价）及其出现位置
    df = df.with_columns(
        pl.col("high").rolling_max(a.peak_window).over("symbol").alias("peak_high")
    )
    # 距离峰值天数：peak_high 最近一次出现的日期距今天数（用 argmax 近似）
    # polars 无 rolling argmax，改用：过去 peak_window 内最高价出现在 shift(k) 处的判断
    # 简化：用 peak_high 是否 >= 过去 peak_window 内某天 high，取最后一次出现的偏移
    df = df.with_columns(
        (pl.col("close") / pl.col("peak_high") - 1).alias("drawdown")
    )
    # 均线
    for n in [5, 20, 60]:
        df = df.with_columns(pl.col("close").rolling_mean(n).over("symbol").alias(f"ma{n}"))
    df = df.with_columns(
        ((pl.col("ma5") < pl.col("ma20")) & (pl.col("ma20") < pl.col("ma60"))).alias("ma_bear")
    )
    # 近 low_window 日区间低位分位（用现有 bottom_pos 但窗口可不同，这里复用 bottom_pos 定义的 low_window）
    return df


def add_duration(df: pl.DataFrame, peak_window: int, min_duration: int) -> pl.DataFrame:
    """峰值距今天数 >= min_duration：即 peak_high 至少出现在 min_duration 天前。
    用 rolling_max(high.shift(min_duration), peak_window) 近似——若 shift 后的滚动峰值
    仍等于当前峰值，说明峰值在 min_duration 天前就形成了。"""
    df = df.with_columns(
        pl.col("high").shift(min_duration).rolling_max(peak_window).over("symbol").alias("peak_high_shifted")
    )
    # 距离峰值足够久：当前峰值在 min_duration 天前已形成（shift 后的峰值 == 当前峰值）
    df = df.with_columns(
        ((pl.col("peak_high_shifted") - pl.col("peak_high")).abs() < 1e-6).alias("peak_aged")
    )
    return df


def bottom_mask(df: pl.DataFrame, a, aged: bool = True) -> pl.Expr:
    cond = (
        (pl.col("drawdown") <= -a.drop_pct)
        & pl.col("ma_bear")
        & (pl.col("bottom_pos") <= a.low_pct)
    )
    if aged:
        cond = cond & pl.col("peak_aged")
    return cond


def find_signals(df: pl.DataFrame, a, bottom_expr: pl.Expr) -> tuple[pl.DataFrame, pl.DataFrame]:
    """信号不变：A 日内V反转 / B 跨日反转，只换底部过滤条件。"""
    base_a = (
        (pl.col("low_ret") <= -a.crash_pct) & (pl.col("close") > pl.col("open"))
        & (pl.col("ret") > 0) & (pl.col("vol_ratio") >= a.volume_mult)
    )
    base_b = (
        (pl.col("ret") >= a.rise_pct) & (pl.col("vol_ratio") >= a.volume_mult)
        & pl.col("had_crash_recent")
    )
    return (
        df.filter(base_a & bottom_expr),
        df.filter(base_b & bottom_expr),
    )


def layer_by(df: pl.DataFrame, col: str, bins: list, labels: list[str]) -> dict:
    out = {}
    for label, lo, hi in zip(labels, bins[:-1], bins[1:]):
        g = df.filter((pl.col(col) >= lo) & (pl.col(col) < hi))
        if len(g):
            s = brs.stats(g, "f5").get("f5", {})
            out[label] = {"n": len(g), "win": s.get("win_rate", 0), "mean": s.get("mean", 0),
                          "median": s.get("median", 0)}
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2015-01-01")
    ap.add_argument("--end", default="2026-12-14")
    ap.add_argument("--out", default=str(ROOT / "out" / "bottom_trend_study.json"))
    args = ap.parse_args()
    t0 = time.time()
    a = SimpleNamespace(
        crash_pct=0.05, rise_pct=0.03, volume_mult=1.5, vol_window=20,
        bottom_window=60, bottom_pct=0.25, confirm_days=3,   # 基础研究参数（含旧 bottom_pos 口径）
        peak_window=120, drop_pct=0.30, min_duration=15, low_pct=0.20,  # 新趋势底部参数
    )
    print("[加载] 日线 + 趋势特征 ...", flush=True)
    df = load_and_base(args.start, args.end, a)
    df = add_duration(df, a.peak_window, a.min_duration)
    print(f"[加载] {len(df)} 行 ({time.time()-t0:.1f}s)", flush=True)

    # 四种底部口径对照
    old_expr = (pl.col("bottom_pos") <= a.bottom_pct)
    new_expr = bottom_mask(df, a, aged=True)
    new_noage = bottom_mask(df, a, aged=False)
    strict_expr = (
        (pl.col("drawdown") <= -0.40)
        & pl.col("peak_aged") & pl.col("ma_bear")
        & (pl.col("bottom_pos") <= 0.10)
    )

    variants = {
        "no_bottom": pl.lit(True),
        "old_range_low": old_expr,
        "new_downtrend": new_expr,
        "new_no_duration": new_noage,
        "strict_downtrend": strict_expr,
    }
    result = {
        "params": {k: v for k, v in vars(a).items()},
        "period": [args.start, args.end],
        "variants": {},
        "A_by_dropdepth": {}, "A_by_year": {}, "A_by_phase": {},
        "grid": [],
        "elapsed_sec": 0,
    }
    regime = pl.read_parquet(DATA / "regime_history/part.parquet").select(["date", "phase"])

    for name, bexpr in variants.items():
        sa, sb = find_signals(df, a, bexpr)
        f5a = brs.stats(sa, "f5").get("f5", {})
        f5b = brs.stats(sb, "f5").get("f5", {})
        sa_ex = sa.filter(pl.col("date").dt.year() != 2024)
        f5a_ex = brs.stats(sa_ex, "f5").get("f5", {})
        st_a = {k: brs.stats(g, "f5").get("f5", {}) for k, g in sa.group_by(pl.col("date").dt.year())}
        result["variants"][name] = {
            "A_n": len(sa), "A_win": f5a.get("win_rate", 0), "A_mean": f5a.get("mean", 0),
            "A_median": f5a.get("median", 0),
            "A_ex24_n": len(sa_ex), "A_ex24_win": f5a_ex.get("win_rate", 0), "A_ex24_mean": f5a_ex.get("mean", 0),
            "B_n": len(sb), "B_win": f5b.get("win_rate", 0), "B_mean": f5b.get("mean", 0),
            "A_all_horizons": brs.stats(sa),
            "B_all_horizons": brs.stats(sb),
            "A_by_year": {str(k): {"n": len(g), **brs.stats(g, "f5")} for k, g in sa.group_by(pl.col("date").dt.year())},
        }
        print(f"[{name:<16}] A={len(sa):>5} 胜率={f5a.get('win_rate',0)*100:>5.1f}% 均={f5a.get('mean',0)*100:>+6.2f}% "
              f"| 剔2024 n={len(sa_ex):>5} 胜率={f5a_ex.get('win_rate',0)*100:>5.1f}% 均={f5a_ex.get('mean',0)*100:>+6.2f}%", flush=True)

    # 新口径下的分层（跌幅深度 / 年份 / 市场阶段）
    _, sa_new = (None, df.filter(new_expr))  # placeholder prevent unused
    sa_sig, _ = find_signals(df, a, new_expr)
    result["A_by_dropdepth"] = layer_by(sa_sig, "drawdown", [-1.0, -0.50, -0.40, -0.30, -0.20, 0],
                                          ["跌≥50%", "跌40~50%", "跌30~40%", "跌20~30%", "跌<20%"])
    result["A_by_year"] = {str(k): {"n": len(g), **brs.stats(g, "f5")}
                           for k, g in sa_sig.group_by(pl.col("date").dt.year())}
    sa_phase = sa_sig.join(regime, on="date", how="left")
    result["A_by_phase"] = {str(k): {"n": len(g), **brs.stats(g, "f5")}
                            for k, g in sa_phase.group_by(pl.col("phase"))}

    # 参数网格：drop_pct × min_duration × low_pct（A 形态，剔2024）
    print("[网格] drop × duration × low ...", flush=True)
    for drop in [0.20, 0.30, 0.40]:
        for dur in [10, 15, 30]:
            for low in [0.10, 0.20, 0.30]:
                aa = SimpleNamespace(**{**vars(a), "drop_pct": drop, "min_duration": dur, "low_pct": low})
                d2 = add_duration(df, aa.peak_window, dur)
                expr = bottom_mask(d2, aa, aged=True)
                ga, _ = find_signals(d2, aa, expr)
                f = brs.stats(ga, "f5").get("f5", {})
                fe = brs.stats(ga.filter(pl.col("date").dt.year() != 2024), "f5").get("f5", {})
                result["grid"].append({
                    "drop": drop, "dur": dur, "low": low,
                    "n": f.get("n", 0), "win": f.get("win_rate", 0), "mean": f.get("mean", 0),
                    "ex24_n": fe.get("n", 0), "ex24_win": fe.get("win_rate", 0), "ex24_mean": fe.get("mean", 0),
                })

    result["elapsed_sec"] = round(time.time() - t0, 1)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"→ {out} ({result['elapsed_sec']}s)", flush=True)


if __name__ == "__main__":
    main()
