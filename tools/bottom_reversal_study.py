"""「底部突然杀跌 → 放量上涨」形态事件研究。

用户口径（2026-12-14）：底部出现突然杀跌，然后放量上涨的票，分析出现后的胜率和盈利。

两种形态（分开统计，不混为一谈）：
    A 日内V反转：当日盘中最低价较昨收跌幅 >= crash_pct（突然杀跌），
       但收盘翻红（close > open 且 close > 昨收）→ 当天完成杀跌+放量上涨；
       成交额 >= 前 N 日均额 * volume_mult。
    B 跨日反转：T 日大跌（跌幅 >= crash_pct）创近期新低，
       T+1~T+confirm_days 内出现放量上涨日（涨幅 >= rise_pct 且放量），
       以放量上涨日收盘为事件日。

「底部」约束：事件日前 low 处于近 bottom_window 日价格的低分位（<= bottom_pct）。

统计：事件日后 1/3/5/10/20 日的前瞻收益（相对事件日收盘）、胜率、盈亏比，
并按年份、底部深度、放量倍数分层。对照组：同期全市场随机样本（同数量、同月份分布）。

用法：
    ./backend/.venv/bin/python tools/bottom_reversal_study.py --start 2015-01-01 --end 2026-12-14
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
HORIZONS = [1, 3, 5, 10, 20]


def load_daily(start: str, end: str) -> pl.DataFrame:
    frames = []
    for p in sorted((DATA / "kline_daily_enriched").glob("date=*/part.parquet")):
        d = p.parent.name.split("=")[1]
        if start <= d <= end:
            frames.append(pl.read_parquet(
                p, columns=["symbol", "date", "open", "high", "low", "close", "amount", "raw_close"]
            ))
    if not frames:
        raise SystemExit("没有日线数据")
    df = pl.concat(frames).sort(["symbol", "date"])
    # 剔除 ST（用 raw_close>2 近似过滤仙股 + 名称过滤在后面）
    inst = pl.read_parquet(DATA / "instruments/instruments.parquet", columns=["symbol", "name"])
    st = set(inst.filter(pl.col("name").str.contains("ST"))["symbol"].to_list())
    df = df.filter(~pl.col("symbol").is_in(st) & (pl.col("raw_close") >= 2))
    return df


def add_features(df: pl.DataFrame, args) -> pl.DataFrame:
    w = args.bottom_window
    df = df.with_columns([
        pl.col("close").shift(1).over("symbol").alias("prev_close"),
        pl.col("amount").shift(1).over("symbol").alias("prev_amount"),
        pl.col("amount").rolling_mean(args.vol_window).over("symbol").alias("vol_ma"),
        pl.col("low").rolling_min(w).over("symbol").alias("low_min"),
        pl.col("high").rolling_max(w).over("symbol").alias("high_max"),
        pl.col("close").rolling_min(w).over("symbol").alias("close_min"),
    ])
    df = df.with_columns([
        (pl.col("close") / pl.col("prev_close") - 1).alias("ret"),
        (pl.col("low") / pl.col("prev_close") - 1).alias("low_ret"),
        (pl.col("amount") / pl.col("vol_ma")).alias("vol_ratio"),
        # 底部位置：当前收盘在近 w 日高低区间中的分位（0=最低）
        ((pl.col("close") - pl.col("low_min")) /
         (pl.col("high_max") - pl.col("low_min"))).alias("bottom_pos"),
    ])
    # 前瞻收益（相对当日收盘）
    for h in HORIZONS:
        df = df.with_columns(
            (pl.col("close").shift(-h).over("symbol") / pl.col("close") - 1).alias(f"f{h}")
        )
    # 过去 N 日内是否出现过大跌（用于 B 形态确认，避免前视偏差）
    # 事件日 = 放量上涨日，前瞻收益从该日收盘起算
    crash_up = (pl.col("ret") <= -args.crash_pct) & (pl.col("bottom_pos") <= args.bottom_pct)
    df = df.with_columns(
        pl.max_horizontal([
            crash_up.shift(k).over("symbol").fill_null(False)
            for k in range(1, args.confirm_days + 1)
        ]).alias("had_crash_recent")
    )
    return df


def find_events(df: pl.DataFrame, args) -> tuple[pl.DataFrame, pl.DataFrame]:
    # ── A 日内V反转：盘中杀跌 + 收盘翻红 + 放量 ──────────────
    a = df.filter(
        (pl.col("low_ret") <= -args.crash_pct)
        & (pl.col("close") > pl.col("open"))
        & (pl.col("ret") > 0)
        & (pl.col("vol_ratio") >= args.volume_mult)
        & (pl.col("bottom_pos") <= args.bottom_pct)
        & (pl.col("prev_close").is_not_null())
        & (pl.col("vol_ma").is_not_null())
    )
    # ── B 跨日反转：前 confirm_days 日内有大跌，当日放量上涨 ──
    # 事件日 = 当日（放量上涨日），前瞻收益从当日收盘起算，无前视偏差
    b = df.filter(
        (pl.col("ret") >= args.rise_pct)
        & (pl.col("vol_ratio") >= args.volume_mult)
        & pl.col("had_crash_recent")
        & (pl.col("bottom_pos") <= args.bottom_pct)
        & (pl.col("prev_close").is_not_null())
        & (pl.col("vol_ma").is_not_null())
    )
    return a, b


def stats(ev: pl.DataFrame, col: str = "") -> dict:
    """统计前瞻收益。col 为空表示用 f1..f20。"""
    out = {}
    keys = [col] if col else [f"f{h}" for h in HORIZONS]
    for k in keys:
        if k not in ev.columns:
            continue
        v = [x for x in ev[k].to_list() if x is not None]
        if not v:
            continue
        wins = [x for x in v if x > 0]
        losses = [x for x in v if x <= 0]
        out[k] = {
            "n": len(v),
            "win_rate": round(len(wins) / len(v), 4),
            "mean": round(sum(v) / len(v), 4),
            "median": round(sorted(v)[len(v) // 2], 4),
            "avg_win": round(sum(wins) / len(wins), 4) if wins else 0,
            "avg_loss": round(sum(losses) / len(losses), 4) if losses else 0,
            "pl_ratio": round(
                (sum(wins) / len(wins)) / abs(sum(losses) / len(losses)), 2
            ) if wins and losses and sum(losses) != 0 else None,
        }
    return out


def control_group(df: pl.DataFrame, n: int, seed: int = 42) -> pl.DataFrame:
    """对照组：按月分层随机抽 n 个交易日样本。"""
    rng = random.Random(seed)
    dates = df.select("date").unique().to_series().to_list()
    by_month: dict[str, list] = {}
    for d in dates:
        by_month.setdefault(str(d)[:7], []).append(d)
    # 按每月交易日数比例分配
    total = len(dates)
    picks = []
    for month, ds in sorted(by_month.items()):
        k = max(1, round(n * len(ds) / total))
        picks += [(rng.choice(ds), rng.random()) for _ in range(k)]
    sample_dates = {d for d, _ in picks[:n * 2]}
    ctl = df.filter(pl.col("date").is_in(list(sample_dates)))
    return ctl.sample(n=min(n, len(ctl)), seed=seed)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2015-01-01")
    ap.add_argument("--end", default="2026-12-14")
    ap.add_argument("--crash-pct", type=float, default=0.05, help="杀跌幅度阈值（小数）")
    ap.add_argument("--rise-pct", type=float, default=0.03, help="放量上涨日涨幅阈值")
    ap.add_argument("--volume-mult", type=float, default=1.5, help="放量倍数（相对均额）")
    ap.add_argument("--vol-window", type=int, default=20)
    ap.add_argument("--bottom-window", type=int, default=60)
    ap.add_argument("--bottom-pct", type=float, default=0.25, help="底部位置分位上限")
    ap.add_argument("--confirm-days", type=int, default=3)
    ap.add_argument("--out", default=str(ROOT / "out" / "bottom_reversal_study.json"))
    args = ap.parse_args()
    t0 = time.time()

    print(f"[加载] 日线 {args.start} ~ {args.end} ...")
    df = load_daily(args.start, args.end)
    print(f"[加载] {len(df)} 行，{df['symbol'].n_unique()} 只股票 ({time.time()-t0:.1f}s)")
    df = add_features(df, args)
    a, b = find_events(df, args)
    print(f"[事件] A 日内V反转 {len(a)} 条，B 跨日反转 {len(b)} 条")

    n_ctl = max(len(a), len(b), 500)
    ctl = control_group(df, n_ctl)

    # 分层：按年份
    a_year = {}
    for y, g in a.group_by(pl.col("date").dt.year()):
        a_year[str(y)] = {"n": len(g), **stats(g)}
    b_year = {}
    for y, g in b.group_by(pl.col("date").dt.year()):
        b_year[str(y)] = {"n": len(g), **stats(g)}

    # 分层：按底部深度（bottom_pos 分三档）
    a_depth = {}
    for label, lo, hi in [("深底 0~10%", 0, 0.10), ("中底 10~20%", 0.10, 0.20), ("浅底 20~25%", 0.20, 0.25)]:
        g = a.filter((pl.col("bottom_pos") >= lo) & (pl.col("bottom_pos") < hi))
        if len(g):
            a_depth[label] = {"n": len(g), **stats(g)}

    result = {
        "params": {k: v for k, v in vars(args).items() if k != "out"},
        "total_days": df["date"].n_unique(),
        "total_symbols": df["symbol"].n_unique(),
        "event_count": {"A_intraday_V": len(a), "B_cross_day": len(b)},
        "A_intraday_V": stats(a),
        "B_cross_day": stats(b),
        "control_random": stats(ctl),
        "A_by_year": a_year,
        "B_by_year": b_year,
        "A_by_depth": a_depth,
        "A_samples": a.select(["symbol", "date", "ret", "low_ret", "vol_ratio", "bottom_pos"] + [f"f{h}" for h in HORIZONS]).head(300).to_dicts(),
        "B_samples": b.select(["symbol", "date", "ret", "low_ret", "vol_ratio", "bottom_pos"] + [f"f{h}" for h in HORIZONS]).head(300).to_dicts(),
        "elapsed_sec": round(time.time() - t0, 1),
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    for name, ss in [("A 日内V反转", stats(a)), ("B 跨日反转", stats(b)), ("对照组", stats(ctl))]:
        f5 = ss.get("f5", {})
        f20 = ss.get("f20", {})
        print(f"{name}: n={f5.get('n',0)} 5日胜率={f5.get('win_rate',0)*100:.1f}% 5日均={f5.get('mean',0)*100:+.2f}% "
              f"20日胜率={f20.get('win_rate',0)*100:.1f}% 20日均={f20.get('mean',0)*100:+.2f}%")
    print(f"→ {out} ({result['elapsed_sec']}s)")


if __name__ == "__main__":
    main()
