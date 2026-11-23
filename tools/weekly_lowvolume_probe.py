#!/usr/bin/env python3
"""周线地量回踩探针：周量创近13周新低 + 日线阳线量占优 + 单周无大跌。

## 策略假设（用户提出，2026-11-21）

- 周成交量为近三个月（13周）最低 —— 地量，抛压衰竭
- 日线看：阳线日的成交量之和 > 阴线日的成交量之和
- 单周没有出现大幅下跌（周跌幅 > -5%，可参数化）
- 每周挑 top5-10，信号出现后**下周一开盘买入**
- 持有 1~2 周；止盈=持有到期周五收盘；止损=收盘跌破 N 周线（默认20，可参数化，次日开盘执行）

## 与前面几轮的本质区别

前三轮都是「尾盘买 + 次日早卖」，已被证明隔夜段系统性为负（-0.36~-0.64%），
且分钟动能择时无效。本策略换成**周线级别的地量回调 + 持有 1-2 周**：
- 交易频率低 10 倍，成本占比小
- 不对抗隔夜效应，赚的是「缩量企稳后的周度反弹」
- 地量周本身周收益 -1.06%（已跌过一周），需验证是否真是「跌不动」而非「下跌中继」

## 口径（无未来函数）

- 周线由项目内 kline_daily_enriched 按自然周（周一~周五）聚合：
  周 open=周一开盘、close=周五收盘、volume=周内日量之和、日阴阳量按 (close>open)
- 价格全部前复权（enriched 的 open/close），同一股票序列内部直接算收益
- 信号在某周周五收盘后用**当周完整数据**确认；买入=下一周第一个交易日开盘
- MA(N) 周线逐周更新；持仓期内某日**收盘**跌破当周 MA(N) → **次日开盘**止损
- top 排序默认按地量程度（周量/前13周均量，越小越地量），可切 bull_share / 周跌幅
- 基准 = 同期全市场等权周收益累计

## 用法
    backend/.venv/bin/python tools/weekly_lowvolume_probe.py --days 60
    backend/.venv/bin/python tools/weekly_lowvolume_probe.py --start 2011-01-01 --end 2026-09-30
    backend/.venv/bin/python tools/weekly_lowvolume_probe.py --ma-period 30 --stop-mode ma --out data/logs/wlv30.parquet
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
ENRICHED_DIR = ROOT / "data" / "kline_daily_enriched"


def load_daily(start: str, end: str) -> pl.DataFrame:
    fs = sorted(ENRICHED_DIR.glob("date=*/part.parquet"))
    fs = [f for f in fs if start <= f.parent.name.split("=")[1] <= end]
    cols = ["symbol", "date", "open", "close", "volume", "raw_close"]
    out = pl.concat([pl.read_parquet(str(f), columns=cols) for f in fs])
    return out.sort(["symbol", "date"])


def build_weekly(d: pl.DataFrame, vol_window: int, ma_period: int) -> pl.DataFrame:
    d = d.with_columns([
        pl.col("date").dt.truncate("1w").alias("wk"),
        (pl.col("close") > pl.col("open")).cast(pl.Int8).alias("iy"),
    ])
    wk = d.group_by(["symbol", "wk"]).agg([
        pl.col("open").first().alias("wopen"),
        pl.col("close").last().alias("wclose"),
        pl.col("raw_close").last().alias("wraw"),
        (pl.col("iy") * pl.col("volume")).sum().alias("yv"),
        ((1 - pl.col("iy")) * pl.col("volume")).sum().alias("nv"),
        pl.col("volume").sum().alias("wvol"),
        pl.len().alias("ndays"),
    ]).sort(["symbol", "wk"])
    wk = wk.with_columns([
        (pl.col("wclose") / pl.col("wclose").shift(1).over("symbol") - 1).alias("wret"),
        (pl.col("yv") / (pl.col("yv") + pl.col("nv"))).fill_null(0.5).alias("bull_share"),
        pl.col("wclose").shift(1).rolling_mean(window_size=ma_period, min_samples=ma_period - 2)
          .over("symbol").alias("maw"),
        pl.col("wvol").shift(1).rolling_min(window_size=vol_window, min_samples=vol_window)
          .over("symbol").alias("vol_min_prev"),
        pl.col("wvol").shift(1).rolling_max(window_size=vol_window, min_samples=vol_window)
          .over("symbol").alias("vol_max_prev"),
        pl.col("wvol").shift(1).rolling_mean(window_size=vol_window, min_samples=vol_window)
          .over("symbol").alias("vol_ma_prev"),
        # 前期(信号周之前52周)高低点: 用 wclose 滚动窗口, 不含当周
        pl.col("wclose").shift(1).rolling_max(52).over("symbol").alias("hi52"),
        pl.col("wclose").shift(1).rolling_min(52).over("symbol").alias("lo52"),
    ])
    # wret 需上一步算完才能引用；std52 也要独立一步给 vol_ann52 用
    wk = wk.with_columns([
        pl.col("wret").abs().shift(1).rolling_max(52).over("symbol").alias("maxwk52"),
        pl.col("wret").shift(1).rolling_std(52).over("symbol").alias("std52"),
        (pl.col("hi52") / pl.col("lo52") - 1).alias("amp52"),
        (pl.col("wvol") < pl.col("vol_min_prev")).fill_null(False).alias("is_low"),
        (pl.col("wvol") > pl.col("vol_max_prev")).fill_null(False).alias("is_high"),
        (pl.col("wvol") / pl.col("vol_ma_prev")).alias("vol_ratio"),
        (pl.col("wk").cast(pl.Int64) // 7).alias("widx"),  # Date->天数, //7=周序号
    ])
    wk = wk.with_columns([(pl.col("std52") * 52 ** 0.5).alias("vol_ann52")])
    return wk


def run(args) -> int:
    t0 = time.time()
    print(f"[info] 载入日线 {args.start}~{args.end} ...", flush=True)
    d = load_daily(args.start, args.end)
    wk = build_weekly(d, args.vol_window, args.ma_period)
    print(f"[info] 日线 {d.height:,} 行 / 周线 {wk.height:,} 行 / "
          f"MA{args.ma_period} / {time.time()-t0:.1f}s", flush=True)

    # 止损线：每个交易日所在周的 MA(N) 周线值
    daily_wk = d.select(["symbol", "date", "open", "close"]).with_columns(
        pl.col("date").dt.truncate("1w").alias("wk")
    ).join(
        wk.select(["symbol", "wk", "maw"]), on=["symbol", "wk"], how="left"
    ).with_columns(
        (pl.col("wk").cast(pl.Int64) // 7).alias("widx")
    )

    # 信号：量能条件 + 阳线量占优 + 单周无大跌 + 有MA + 周内交易日足够
    # --vol-mode: low=地量(前N周最低) / high=放量创N周新高 / ratio=周量/前N周均量≥阈值 / none
    # --skip-filters 可逐项剥离条件，用于拆解各条件的增量贡献
    skip = set(x.strip() for x in (args.skip_filters or "").split(",") if x.strip())
    conds = []
    if "is_low" not in skip:
        if args.vol_mode == "low":
            conds.append(pl.col("is_low"))
        elif args.vol_mode == "high":
            conds.append(pl.col("is_high"))
        elif args.vol_mode == "ratio":
            conds.append(pl.col("vol_ratio") >= args.vol_ratio_min)
        # none: 不加量能条件
    if "bull" not in skip:
        conds.append(pl.col("bull_share") > args.bull_min)
    if "week_drop" not in skip:
        conds.append(pl.col("wret") > args.week_drop)
    if "week_rise" not in skip:
        conds.append(pl.col("wret") < args.week_rise)
    # maw / ndays 必须保留：止损线依赖 maw，ndays 过滤停牌周
    conds += [pl.col("maw").is_not_null(), pl.col("ndays") >= 3]
    sig_filter = conds[0]
    for c in conds[1:]:
        sig_filter = sig_filter & c
    if args.require_above_ma:
        # 变体：信号周须收在 MA(N) 上方（买强势回踩，而非下跌中继）
        sig_filter = sig_filter & (pl.col("wclose") > pl.col("maw"))
    if args.big_move != "none":
        # 前期一年波动：用信号周之前的52周窗口，避免用到当周信息
        # big_move_min=下限(测"出现过大幅波动")；big_move_max=上限(测反向"一直很平静")
        bm_col = {"swing": "maxwk52", "amp": "amp52", "vol": "vol_ann52"}[args.big_move]
        sig_filter = sig_filter & (pl.col(bm_col) >= args.big_move_min)
        if args.big_move_max is not None:
            sig_filter = sig_filter & (pl.col(bm_col) <= args.big_move_max)
    sig = wk.filter(sig_filter).select([
        "symbol", "wk", "widx", "wvol", "vol_ratio", "bull_share", "wret", "wclose", "maw",
        "maxwk52", "amp52", "vol_ann52",
    ])
    print(f"[info] 信号周 {sig.height:,} 条 / {sig['wk'].n_unique()} 个周 / "
          f"每周中位 {sig.group_by('wk').len()['len'].median():.0f} 只 "
          f"(ma={args.ma_period}, above={args.require_above_ma}, stop={args.stop_mode}, "
          f"vol_mode={args.vol_mode}/{args.vol_ratio_min}, big_move={args.big_move}>={args.big_move_min})",
          flush=True)

    results = {}
    for hold in args.hold_weeks:
        # 信号 × 持有期内每个交易日（非等值 join 用 offset 展开）
        # daily_wk 用 jwidx 标记「交易日属于信号周往后第几周」；按 symbol+jwidx 匹配
        dw_match = daily_wk.select([
            "symbol", "date", "open", "close", "maw", "widx"
        ]).rename({"widx": "dw_widx"})
        frames = []
        for k in range(1, hold + 1):
            j = sig.join(
                dw_match.with_columns((pl.col("dw_widx") - k).alias("jwidx"))
                        .drop("dw_widx"),
                left_on=["symbol", "widx"], right_on=["symbol", "jwidx"], how="inner",
            )
            frames.append(j.select([
                pl.col("symbol"), pl.col("wk"), pl.col("widx"),
                pl.col("date").alias("tdate"), pl.col("open"), pl.col("close"),
                pl.col("maw"), pl.col("vol_ratio"), pl.col("bull_share"), pl.col("wret"),
            ]))
        td = pl.concat(frames).sort(["symbol", "wk", "tdate"])
        grp = ["symbol", "wk"]
        if args.stop_mode == "none":
            stop_expr = pl.lit(False)
        else:  # ma: 收盘跌破当周 MA(N)
            stop_expr = (pl.col("close") < pl.col("maw")).fill_null(False)
        td = td.with_columns([
            stop_expr.alias("stop_flag"),
            pl.col("open").shift(-1).over(grp).alias("next_open"),
            pl.len().over(grp).alias("gn"),
            pl.int_range(0, pl.len()).over(grp).alias("rn"),
        ])
        td = td.with_columns(
            (pl.col("stop_flag") & (pl.col("stop_flag").cum_sum().over(grp) == 1)).alias("first_stop")
        )
        gstats = td.group_by(grp).agg([
            pl.col("widx").first(),
            pl.col("vol_ratio").first(),
            pl.col("bull_share").first(),
            pl.col("wret").first(),
            pl.col("first_stop").any().alias("has_stop"),
            pl.col("close").last().alias("last_close"),
            pl.col("tdate").last().alias("last_date"),
            pl.col("open").first().alias("buy_px"),
            pl.col("tdate").first().alias("buy_date"),
        ])
        stops = td.filter(pl.col("first_stop")).group_by(grp).agg([
            pl.when(pl.col("rn") < pl.col("gn") - 1).then(pl.col("next_open"))
              .otherwise(pl.col("close")).first().alias("stop_px"),
            pl.col("tdate").first().alias("stop_date"),
        ])
        trades = gstats.join(stops, on=grp, how="left").with_columns([
            pl.when(pl.col("has_stop")).then(pl.col("stop_px"))
              .otherwise(pl.col("last_close")).alias("exit_px"),
            pl.when(pl.col("has_stop")).then(pl.col("stop_date"))
              .otherwise(pl.col("last_date")).alias("exit_date"),
            pl.when(pl.col("has_stop")).then(pl.lit("stop")).otherwise(pl.lit("hold"))
              .alias("exit_reason"),
        ]).with_columns(
            ((pl.col("exit_px") / pl.col("buy_px") - 1) * 100).alias("ret")
        ).filter(pl.col("ret").is_finite())
        results[hold] = trades
        print(f"[info] hold={hold}周: {trades.height:,} 笔, 止损占比 "
              f"{(trades['exit_reason']=='stop').mean()*100:.1f}%", flush=True)

    # 基准：全市场等权，用每周 wret 均值按持有周累计
    mkt = wk.group_by("widx").agg(pl.col("wret").mean().alias("mret")).sort("widx")
    mret_map = dict(mkt.select("widx", "mret").iter_rows())

    out_path = ROOT / args.out
    out_path.parent.mkdir(parents=True, exist_ok=True)
    for hold in list(results):
        trades = results[hold].with_columns(
            pl.col("widx").map_elements(
                lambda w: sum(mret_map.get(w + k, 0.0) for k in range(1, hold + 1)) * 100,
                return_dtype=pl.Float64,
            ).alias("mkt_ret")
        )
        results[hold] = trades
        trades.write_parquet(str(out_path).replace(".parquet", f"_h{hold}.parquet"))

    print(f"\n{'='*100}")
    print("结果：每笔均值% / 中位% / 胜率% —— 全信号等权 & top-N 组合")
    print("=" * 100)
    for hold, trades in results.items():
        print(f"\n--- 持有 {hold} 周 ---")
        t = trades.with_columns((pl.col("ret") - pl.col("mkt_ret")).alias("excess"))
        def stat(sub, label):
            if sub.is_empty():
                print(f"  {label:<22} 空"); return
            parts = []
            for c in ["ret", "excess"]:
                s = sub[c]
                parts.append(f"{s.mean():+.3f}/{s.median():+.3f}/{(s>0).mean()*100:.0f}%")
            print(f"  {label:<22} n={sub.height:>6,}  ret {parts[0]}  超额 {parts[1]}")
        stat(t, "全信号等权")
        stat(t.filter(pl.col("exit_reason") == "hold"), "  其中持有到期")
        stat(t.filter(pl.col("exit_reason") == "stop"), "  其中止损")

        # top-N：每周按不同排序挑
        for sortby in ["vol_ratio", "bull_share", "wret"]:
            asc = sortby == "vol_ratio"  # 地量越小越好；bull_share/周跌幅越接近0越好另处理
            if sortby == "wret":
                ranked = t.with_columns(pl.col("wret").abs().alias("_k")).sort(["wk", "_k"])
            elif sortby == "bull_share":
                ranked = t.with_columns((pl.col("bull_share") * -1).alias("_k")).sort(["wk", "_k"])
            else:
                ranked = t.sort(["wk", sortby])
            for topn in [5, 10]:
                tops = ranked.group_by("wk").head(topn)
                stat(tops, f"top{topn} by {sortby}")

    print(f"\n[ok] 产物 {out_path} (h1/h2) / 耗时 {time.time()-t0:.1f}s")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2011-01-01")
    ap.add_argument("--end", default="2026-09-30")
    ap.add_argument("--vol-window", type=int, default=13, help="地量回看周数(默认13≈3个月)")
    ap.add_argument("--bull-min", type=float, default=0.5)
    ap.add_argument("--week-drop", type=float, default=-0.05, help="单周最大跌幅")
    ap.add_argument("--week-rise", type=float, default=0.20)
    ap.add_argument("--hold-weeks", type=int, nargs="+", default=[1, 2])
    ap.add_argument("--ma-period", type=int, default=20, help="止损均线周期(周数,默认20)")
    ap.add_argument("--big-move", choices=["none", "swing", "amp", "vol"], default="none",
                    help="前期一年大幅波动: swing=单周最大绝对涨跌; amp=52周收盘振幅; vol=52周年化波动率")
    ap.add_argument("--big-move-min", type=float, default=0.5,
                    help="波动下限(swing/amp用小数如0.15=15%%, vol如0.4=40%%)")
    ap.add_argument("--big-move-max", type=float, default=None,
                    help="波动上限, 用于测反向「前期平静」条件(如swing=0.10)")
    ap.add_argument("--vol-mode", choices=["low", "high", "ratio", "none"], default="low",
                    help="量能条件: low=地量(默认) / high=放量创N周新高 / ratio=周量/均量≥阈值 / none")
    ap.add_argument("--vol-ratio-min", type=float, default=1.5,
                    help="ratio模式的放量倍数阈值(默认1.5)")
    ap.add_argument("--skip-filters", default="",
                    help="逗号分隔要剥离的条件: is_low,bull,week_drop,week_rise")
    ap.add_argument("--require-above-ma", action="store_true",
                    help="信号周须收在MA(N)上方（强势回踩，而非下跌中继）")
    # 兼容旧脚本名 --require-above-ma20
    ap.add_argument("--require-above-ma20", dest="require_above_ma", action="store_true",
                    help=argparse.SUPPRESS)
    ap.add_argument("--stop-mode", choices=["ma", "ma20", "none"], default="ma20",
                    help="止损方式：ma=收盘跌破--ma-period周线次日开盘卖(ma20为旧别名)；none=持有到期不止损")
    ap.add_argument("--out", default="data/logs/weekly_lowvol.parquet")
    return run(ap.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
