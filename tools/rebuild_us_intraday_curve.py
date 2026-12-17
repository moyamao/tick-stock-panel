#!/usr/bin/env python3
"""把 data/us_intraday_curve 的历史分区聚合成「日内累计成交量占比曲线」。

输出 `backend/app/services/_us_intraday_curve_data.py`（自动生成，勿手工改）。

为什么需要：`volume_stats` 原来的 pace(节奏倍数) = 累计 ÷ 中位量 ÷ 时间进度，
用的是**线性**折算。美股日内不是均匀的 —— 实测 09:31 那一根就吃掉全天累计量的
20~36%（指数开盘集合竞价 + market-on-open 全部在这一分钟落袋），除以 11.3% 的
时间进度会把「正常开盘放量」放大成 1.7~3.3 倍。A 股那条曲线（intraday_curve.py）
解决的是同一个问题，这里按同一套口径做美股版本。

数据只有腾讯 `usMinute` 能持续提供（每日收盘后一条，见 us_intraday_curve_sync.py），
所以曲线天数会随天数慢慢长大。样本不足 `--min-days` 时**拒绝生成**，
避免用 1 天数据冒充中位曲线。

样本窗口：默认只用**最近 20 个完整交易日**（`--window`，0 = 全用）。
依据是「日间形状离散 vs 样本量」：实测 4 日样本的日间标准差 --- 开盘 30 分钟
SPX 1.3pp / NDX 2.7pp / DJIA 3.2pp（CV 15~22%）；按 sqrt(n) 收敛，n=20 时中位数的
标准误已降到 0.3~0.7pp（对 pace 约 2~5% 相对误差），再加到 63 天只能再降 1.8 倍
（1.3~2.8%），边际收益很小，却会把 3 个月前的市场结构、四巫日、半日市带进来。
所以形状曲线用 20 日滚动，日均量基线仍用 63 日 —— 两者目的不同，不要统一。

用法：
    backend/.venv/bin/python tools/rebuild_us_intraday_curve.py            # 生成
    backend/.venv/bin/python tools/rebuild_us_intraday_curve.py --print    # 只看不写
    backend/.venv/bin/python tools/rebuild_us_intraday_curve.py --min-days 5
    backend/.venv/bin/python tools/rebuild_us_intraday_curve.py --window 63  # 改窗口(0=全用)
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = ROOT / "data" / "us_intraday_curve"
OUT_PATH = ROOT / "backend" / "app" / "services" / "_us_intraday_curve_data.py"
SESSION_MINUTES = 390
N_POINTS = SESSION_MINUTES + 1  # 09:30..16:00, seq 0..390
DEFAULT_MIN_DAYS = 2
DEFAULT_WINDOW_DAYS = 20  # 形状曲线滚动窗口；0 = 不限


def load() -> pl.DataFrame:
    parts = sorted(SRC_DIR.glob("date=*/part.parquet"))
    if not parts:
        return pl.DataFrame()
    df = pl.concat([pl.read_parquet(p) for p in parts], how="vertical_relaxed")
    if "date" not in df.columns or "source" not in df.columns:
        raise SystemExit("分区缺少 date/source 列，请用最新版 us_intraday_curve_sync.py 重新采集")
    # 同一 (日期, 指数) 可能既有腾讯当日采集、又有历史回填来源 —— 每组只留一条来源,
    # 优先级 tx > av > yahoo（同源同口径优先）。注意粒度必须是「组」而不是「行」:
    # 若对整表 unique(date, index_code) 会把 391 根的序列压成 1 行。
    prio = pl.col("source").replace_strict({"tx": 0, "av": 1, "yahoo": 2}, default=9)
    df = df.with_columns(prio.alias("_prio"))
    best = df.group_by(["date", "index_code"]).agg(pl.col("_prio").min().alias("_best"))
    return (df.join(best, on=["date", "index_code"])
              .filter(pl.col("_prio") == pl.col("_best"))
              .drop(["_prio", "_best"]))


def build_curves(df: pl.DataFrame, min_days: int, source: str | None,
                 window: int = DEFAULT_WINDOW_DAYS
                 ) -> tuple[dict[str, tuple[float, ...]], dict[str, int], dict[str, str]]:
    """返回 (每指数中位曲线, 每指数天数, 每指数窗口起止)。

    window>0 时每指数只取最近 window 个完整交易日；不足则全用（不动 min_days 门槛）。
    """
    curves: dict[str, tuple[float, ...]] = {}
    days: dict[str, int] = {}
    spans: dict[str, str] = {}
    if df.is_empty():
        return curves, days, spans
    if "source" in df.columns and source:
        df = df.filter(pl.col("source") == source)
    # 只吃完整交易日: 半日市与盘中快照的曲线末端不是 1.0, 会污染中位数
    df = df.filter(pl.col("complete") & (pl.col("n_rows") >= N_POINTS))
    # 只保留 seq 0..390 且 share 单调不减
    df = df.filter((pl.col("seq") >= 0) & (pl.col("seq") <= SESSION_MINUTES))
    for code in sorted(df["index_code"].unique().to_list()):
        sub = df.filter(pl.col("index_code") == code)
        dates = sorted(sub["date"].unique().to_list())
        if window and len(dates) > window:
            # 只保留最近 window 天: 形状会随市场结构漂移, 取全量会把旧形态混进中位数
            keep = dates[-window:]
            sub = sub.filter(pl.col("date").is_in(keep))
            dates = keep
        if len(dates) < min_days:
            print(f"  {code:5} 跳过: 仅 {len(dates)} 日 < {min_days}")
            continue
        pivot = sub.pivot(values="share", index="seq", on="date", aggregate_function="first")
        # 补齐缺失 seq(极少数分钟没成交), 让每个 seq 都有值
        pivot = pivot.sort("seq").with_columns(
            [pl.col(c).fill_null(strategy="forward").fill_null(strategy="backward")
             for c in pivot.columns if c != "seq"]
        )
        share_cols = [c for c in pivot.columns if c != "seq"]
        if len(share_cols) < min_days:
            continue
        # 逐 seq 取跨日中位数。361~391 行, 纯 Python 足够快, 也不必为 median 引 numpy
        by_seq = {int(s): [v for v in vals if v is not None]
                  for s, *vals in zip(pivot["seq"].to_list(),
                                      *[pivot[c].to_list() for c in share_cols])}
        full = [0.0] * N_POINTS
        for seq, vals in by_seq.items():
            if not (0 <= seq < N_POINTS) or not vals:
                continue
            vals.sort()
            n = len(vals)
            full[int(seq)] = vals[n // 2] if n % 2 else (vals[n // 2 - 1] + vals[n // 2]) / 2
        # 强制单调 + 末端归一: 中位数偶尔会出现 0.9998 这种末端
        peak = 0.0
        for i in range(N_POINTS):
            peak = max(peak, full[i])
            full[i] = peak
        end = full[-1] if full[-1] > 0 else 1.0
        full = [round(min(1.0, v / end), 6) for v in full]
        curves[code] = tuple(full)
        days[code] = len(share_cols)
        spans[code] = f"{dates[0]}~{dates[-1]}"
    return curves, days, spans


def render(curves: dict[str, tuple[float, ...]], days: dict[str, int],
           spans: dict[str, str], window: int = DEFAULT_WINDOW_DAYS) -> str:
    all_days = sorted({d for d in days.values()})
    built_from = min((s[:10] for s in spans.values()), default="")
    built_to = max((s[-10:] for s in spans.values()), default="")
    head = [
        '"""美股三大指数日内成交量累积分布（自动生成，请勿手工编辑）。',
        "",
        "由 `tools/rebuild_us_intraday_curve.py` 生成，数据源 data/us_intraday_curve",
        "（腾讯 usMinute 收盘后逐日采集）。",
        "",
        "索引 = 交易分钟序号 seq：",
        "  seq=0     09:30 开盘（累计量为 0，仅作起点）",
        "  seq=1..390 09:31 .. 16:00 每分钟一个累计量",
        "末位恒为 1.0；数值为「该时点累计成交量 ÷ 全天成交量」的跨日中位数。",
        "",
        f"样本窗口：最近 {window} 个完整交易日" if window else "样本窗口：全部完整交易日",
        f"样本天数：{all_days}",
    ]
    for code in sorted(curves):
        head.append(f"  {code}: {days[code]} 日 ({spans[code]})")
    head += [
        "",
        "口径说明：美股开盘第一分钟（seq=1）含开盘集合竞价与 market-on-open，",
        "实测占全天 20~36%，线性折算在此处会高估 2~3 倍 —— 这是本曲线的全部意义。",
        '"""',
        "from __future__ import annotations",
        "",
        f"SESSION_MINUTES = {SESSION_MINUTES}",
        f"N_POINTS = {N_POINTS}",
        f"N_DAYS = {min(all_days) if all_days else 0}",
        f"WINDOW_DAYS = {window}",
        f"BUILT_FROM = {built_from!r}",
        f"BUILT_TO = {built_to!r}",
        "",
        "CURVES: dict[str, tuple[float, ...]] = {",
    ]
    for code in sorted(curves):
        vals = curves[code]
        head.append(f'    "{code}": (')
        for i in range(0, len(vals), 8):
            row = ", ".join(f"{v:.6f}" for v in vals[i:i + 8])
            head.append(f"        {row},")
        head.append("    ),")
    head.append("}")
    head.append("")
    head.append("CURVE_DAYS: dict[str, int] = {")
    for code in sorted(days):
        head.append(f'    "{code}": {days[code]},')
    head.append("}")
    head.append("")
    return "\n".join(head)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--min-days", type=int, default=DEFAULT_MIN_DAYS,
                    help=f"最少样本天数 (默认 {DEFAULT_MIN_DAYS})")
    ap.add_argument("--window", type=int, default=DEFAULT_WINDOW_DAYS,
                    help=f"只用最近 N 个完整交易日 (默认 {DEFAULT_WINDOW_DAYS}, 0=不限)")
    ap.add_argument("--source", choices=["tx", "yahoo", "av"], help="只用某一来源的分区")
    ap.add_argument("--print", dest="show", action="store_true", help="只打印不写文件")
    args = ap.parse_args()

    df = load()
    if df.is_empty():
        print(f"{SRC_DIR.relative_to(ROOT)} 下没有分区，先跑 us_intraday_curve_sync.py")
        return 1
    if args.window < 0:
        ap.error("--window 不能为负 (0 表示不限)")
    curves, days, spans = build_curves(df, args.min_days, args.source, args.window)
    if not curves:
        # 只数「完整交易日」: 分区目录里可能留着盘中/半日市的残留样本,
        # 它们会被 build_curves 过滤掉, 若仍按目录数报天数就会虚高、看着像快够 3 天了。
        ok = df.filter(pl.col("complete") & (pl.col("n_rows") >= N_POINTS))
        raw = len(df["date"].unique())
        note = f"（另有 {raw - len(ok['date'].unique())} 个不完整样本已忽略）" if raw > len(ok["date"].unique()) else ""
        print(f"可用样本不足 (阈值 {args.min_days} 日)，不生成文件。"
              f"完整交易日 {len(ok['date'].unique())} 天{note}。")
        return 2

    text = render(curves, days, spans, args.window)
    for code in sorted(curves):
        c = curves[code]
        marks = [1, 15, 30, 60, 120, 240, 390]
        line = "  ".join(f"{m:3d}min={c[m] * 100:5.1f}%" for m in marks if m < len(c))
        print(f"  {code:5} {days[code]:2d}日 {spans[code]}  {line}")
    if args.show:
        print()
        print(text[:1200] + " ...")
        return 0
    OUT_PATH.write_text(text, encoding="utf-8")
    print(f"写入 {OUT_PATH.relative_to(ROOT)} ({len(text)} B)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
