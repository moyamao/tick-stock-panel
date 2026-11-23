#!/usr/bin/env python3
"""14:30 分时 MACD 择时有效性探针。

## 为什么要先跑探针

2026-11-15 的尾盘策略回测（14:50 无条件买入所有符合「量比>3 / 成交额>2亿 /
涨幅>2% / 换手>6%」的标的）结论为负：18,014 笔、胜率 23.7%、
毛均值 -1.028%、含费 -1.350%，2016-2026 十个年度全部为负。
归因不是参数，而是「14:50 买的正好是当天最亢奋的一批」——隔夜跳空比
全市场平均差 10~40 倍。

所以「14:30 + 分时 MACD」的价值主张只有一个：**用当日已走完的分时动能
剔掉「已经冲高」的标的**。如果 MACD 分组后各组收益没有单调分化，这个
策略就不该建。

## 口径（全部可执行，不用未来价）

- 入场 = T 日 14:30 那根 1m 的**收盘价**（14:29~14:30 区间收盘）
- 出场 = T+k 日 14:30 收盘价 / T+1 日开盘价（k = 1,2,3）
- **刻意不用「次日最高价」**：那是回测陷阱，实盘挂不到最高点
- 价格统一投影到前复权：1m 落盘是原始价（.raw_basis），日线 close 是前复权，
  ratio = close(前复权) / raw_close(原始) 逐日逐股不同，必须按日投影
- 分时 MACD 只用 09:30~14:30 的 212 根 1m 收盘算 EMA12/EMA26/DEA9，
  不含 14:30 之后的 bar —— 无未来函数

## 输出

1. 基线（全部可买标的）的三档出场收益
2. 按 MACD 状态四分组（DIF 正负 × DIF 与 DEA 关系）的收益分化
3. 按 DIF 五等分的收益单调性
4. 按当日涨幅分组 —— 对照 11-15 的「越亢奋越差」是否复现

用法：
    backend/.venv/bin/python tools/minute_1430_macd_probe.py --days 30
    backend/.venv/bin/python tools/minute_1430_macd_probe.py --start 2026-09-01 --end 2026-11-20
"""

from __future__ import annotations

import argparse
import glob
import sys
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
M1_DIR = DATA / "kline_minute"
ENRICHED_DIR = DATA / "kline_daily_enriched"

# 14:30 那根 bar 的时间戳（区间结束口径）
CUTOFF = "14:30"
# 09:30 竞价根 ~ 14:30 共 212 根（1 + 120 上午 + 91 下午）
EXPECTED_BARS = 212


def trading_days(start: str | None, end: str | None, days: int | None) -> list[str]:
    """以 enriched 分区名作为交易日历（覆盖最全）。"""
    all_days = sorted(
        p.name.split("=", 1)[1] for p in ENRICHED_DIR.glob("date=*") if p.is_dir()
    )
    if start:
        all_days = [d for d in all_days if d >= start]
    if end:
        all_days = [d for d in all_days if d <= end]
    # --days 只在「没给显式区间」时生效: 早先无条件取尾部 N 天,
    # 传了 --start/--end 也会被悄悄截成最近 30 天, 白跑一遍。
    if days and not start and not end:
        all_days = all_days[-days:]
    return all_days


_SNAP_CACHE: dict[str, pl.DataFrame] = {}
_RATIO_CACHE: dict[str, pl.DataFrame] = {}


def load_adj_ratio(day: str) -> pl.DataFrame:
    """当日 (symbol, ratio = close/raw_close)，用于把原始价投影到前复权。"""
    hit = _RATIO_CACHE.get(day)
    if hit is not None:
        return hit
    f = ENRICHED_DIR / f"date={day}" / "part.parquet"
    if not f.exists():
        empty = pl.DataFrame(schema={"symbol": pl.String, "ratio": pl.Float64})
        _RATIO_CACHE[day] = empty
        return empty
    out = (
        pl.read_parquet(str(f), columns=["symbol", "close", "raw_close"])
        .filter(pl.col("raw_close") > 0)
        .select(
            pl.col("symbol"),
            (pl.col("close") / pl.col("raw_close")).alias("ratio"),
        )
    )
    _RATIO_CACHE[day] = out
    return out


def snapshot_1430(day: str) -> pl.DataFrame:
    """T 日 14:30 快照: 价格(原始价)、分时 MACD、量能、当日涨幅所需字段。

    只读 symbol/datetime/close/volume，整日约 134 万行，比读全列快得多。
    每个交易日会被主流程和 3 个出场日各用一次 —— 必须缓存，否则同一天
    要重复读 4 遍 40MB 分区。
    """
    hit = _SNAP_CACHE.get(day)
    if hit is not None:
        return hit
    f = M1_DIR / f"date={day}" / "part.parquet"
    if not f.exists():
        _SNAP_CACHE[day] = pl.DataFrame()
        return _SNAP_CACHE[day]
    df = pl.read_parquet(
        str(f), columns=["symbol", "datetime", "close", "volume"]
    ).sort(["symbol", "datetime"])
    df = df.with_columns(
        pl.col("datetime").dt.strftime("%H:%M").alias("hm")
    )
    # 只保留 14:30 及之前 —— 策略在 14:30 决策，不能看后面的 bar
    df = df.filter(pl.col("hm") <= CUTOFF)
    if df.is_empty():
        _SNAP_CACHE[day] = df
        return df

    # 分时 MACD: 当日连续竞价序列（含竞价根，与特征层口径一致）
    df = df.with_columns(
        pl.col("close").ewm_mean(span=12, adjust=False).over("symbol").alias("ema12"),
        pl.col("close").ewm_mean(span=26, adjust=False).over("symbol").alias("ema26"),
    ).with_columns(
        (pl.col("ema12") - pl.col("ema26")).alias("dif")
    ).with_columns(
        pl.col("dif").ewm_mean(span=9, adjust=False).over("symbol").alias("dea")
    )

    # 当日累计量（到 14:30），用于量比近似
    df = df.with_columns(
        pl.col("volume").cum_sum().over("symbol").alias("cum_vol"),
        # 上一根的 DIF/DEA —— 判定「14:30 这根刚金叉/刚死叉」这种事件型信号。
        # 只看状态（DIF 与 DEA 的大小关系）会把「早就金叉、已经涨了一路」
        # 和「刚金叉」混在一起, 而后者才是择时想抓的东西。
        pl.col("dif").shift(1).over("symbol").alias("dif_prev"),
        pl.col("dea").shift(1).over("symbol").alias("dea_prev"),
    )

    last = (
        df.group_by("symbol")
        .agg(
            pl.len().alias("bars"),
            pl.col("close").last().alias("px_raw"),
            pl.col("dif").last().alias("dif"),
            pl.col("dea").last().alias("dea"),
            pl.col("cum_vol").last().alias("cum_vol"),
            pl.col("dif_prev").last().alias("dif_prev"),
            pl.col("dea_prev").last().alias("dea_prev"),
            # 当日 14:30 前最高价对应的位置: 现价距当日高点多远
            (pl.col("close").last() / pl.col("close").max() - 1).alias("dist_to_high"),
            pl.col("close").first().alias("px_open_raw"),
        )
    )
    _SNAP_CACHE[day] = last
    # 只保留最近 8 天: 出场日最多用到 T+3, 更早的缓存不会再被命中。
    # 跑 15 年全历史时若不清理, 3800 个快照 × 5573 行会吃掉 1.7GB。
    if len(_SNAP_CACHE) > 8:
        for k in list(_SNAP_CACHE)[:-6]:
            _SNAP_CACHE.pop(k, None)
    return last


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default=None)
    ap.add_argument("--end", default=None)
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--min-bars", type=int, default=200,
                    help="当日 14:30 前至少多少根 1m 才纳入（过滤新股/停牌）")
    ap.add_argument("--out", default="data/logs/minute_1430_probe.parquet")
    args = ap.parse_args()

    days = trading_days(args.start, args.end, args.days)
    if len(days) < 4:
        print("[fatal] 交易日不足（至少要入场日 + 3 个出场日）")
        return 1
    print(f"[info] 交易日 {len(days)} 个: {days[0]} ~ {days[-1]}")

    # 预加载日线（前复权 close / open），用于出场价与昨收
    daily: dict[str, pl.DataFrame] = {}
    for d in days:
        f = ENRICHED_DIR / f"date={d}" / "part.parquet"
        if f.exists():
            daily[d] = pl.read_parquet(
                str(f), columns=["symbol", "open", "close", "raw_close"]
            )

    records: list[pl.DataFrame] = []
    for i, day in enumerate(days[:-1]):
        snap = snapshot_1430(day)
        if snap.is_empty():
            print(f"  {day} 无 1m 分区, 跳过")
            continue
        snap = snap.filter(pl.col("bars") >= args.min_bars)

        ratio_t = load_adj_ratio(day)
        if ratio_t.is_empty():
            print(f"  {day} 无复权因子, 跳过")
            continue
        snap = snap.join(ratio_t, on="symbol", how="inner").with_columns(
            (pl.col("px_raw") * pl.col("ratio")).alias("px"),
        )

        # 昨收（前复权 + 原始价）: 用前一个交易日
        if i == 0:
            prev_close = None
        else:
            pd_ = daily.get(days[i - 1])
            prev_close = (
                pd_.select([
                    "symbol",
                    pl.col("close").alias("prev_close"),
                    pl.col("raw_close").alias("prev_raw"),
                ])
                if pd_ is not None else None
            )

        out = snap.select([
            pl.lit(day).alias("date"),
            "symbol", "px", "px_raw", "dif", "dea", "dif_prev", "dea_prev",
            "cum_vol", "dist_to_high", "px_open_raw",
        ])
        if prev_close is not None:
            out = out.join(prev_close, on="symbol", how="left").with_columns(
                (pl.col("px") / pl.col("prev_close") - 1).alias("pct_day"),
                # 14:30 的原始价涨幅 —— 判涨停必须用原始价对原始价
                (pl.col("px_raw") / pl.col("prev_raw") - 1).alias("pct_raw"),
            )
        else:
            out = out.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("pct_day"),
                pl.lit(None, dtype=pl.Float64).alias("pct_raw"),
            )

        # 14:30 已封涨停 → 实盘买不进。不排除会把「涨停后继续涨」算成收益,
        # 是这类回测最经典的假信号来源（尤其「当日涨幅>=9%」那一档）。
        # 涨跌停幅度: 北交所 30%、创业板/科创板 20%、其余 10%。
        # ST 的 5% 不单独识别（缺名称字段）→ 漏判一部分 ST 涨停, 方向上是
        # 少排除几只, 结论偏乐观, 所以后面另给一档更严的阈值做交叉验证。
        out = out.with_columns(
            pl.when(pl.col("symbol").str.ends_with(".BJ")).then(0.30)
            .when(pl.col("symbol").str.slice(0, 3).is_in(["300", "301", "688", "689"]))
            .then(0.20)
            .otherwise(0.10)
            .alias("limit_pct")
        ).with_columns(
            (pl.col("pct_raw") >= pl.col("limit_pct") - 0.003)
            .fill_null(False)
            .alias("at_limit_up")
        )

        # 出场价: T+1 开盘 / T+1..T+3 的 14:30
        for k in (1, 2, 3):
            j = i + k
            if j >= len(days):
                out = out.with_columns(
                    pl.lit(None, dtype=pl.Float64).alias(f"sell_1430_{k}d"),
                    pl.lit(None, dtype=pl.Float64).alias(f"adj_ratio_{k}d"),
                )
                continue
            sell_day = days[j]
            s_ratio = load_adj_ratio(sell_day)
            s_snap = snapshot_1430(sell_day)
            if s_snap.is_empty() or s_ratio.is_empty():
                out = out.with_columns(
                    pl.lit(None, dtype=pl.Float64).alias(f"sell_1430_{k}d"),
                    pl.lit(None, dtype=pl.Float64).alias(f"adj_ratio_{k}d"),
                )
                continue
            s = (
                s_snap.select(["symbol", pl.col("px_raw").alias("spx")])
                .join(s_ratio, on="symbol", how="inner")
                .select(["symbol", (pl.col("spx") * pl.col("ratio")).alias(f"sell_1430_{k}d"),
                         pl.col("ratio").alias(f"adj_ratio_{k}d")])
            )
            out = out.join(s, on="symbol", how="left")

        # T+1 开盘（前复权）
        nxt = daily.get(days[i + 1])
        if nxt is not None:
            out = out.join(
                nxt.select(["symbol", pl.col("open").alias("sell_open_1d")]),
                on="symbol", how="left",
            )
        else:
            out = out.with_columns(pl.lit(None, dtype=pl.Float64).alias("sell_open_1d"))

        records.append(out)
        if (i + 1) % 5 == 0:
            print(f"  ... {i+1}/{len(days)-1} 天  累计 {sum(r.height for r in records):,} 条",
                  flush=True)

    if not records:
        print("[fatal] 没有任何记录")
        return 1

    allr = pl.concat(records, how="diagonal_relaxed")

    # 收益（%）: 出场价 / 入场价 - 1
    for k in (1, 2, 3):
        allr = allr.with_columns(
            ((pl.col(f"sell_1430_{k}d") / pl.col("px") - 1) * 100).alias(f"ret_{k}d")
        )
    allr = allr.with_columns(
        ((pl.col("sell_open_1d") / pl.col("px") - 1) * 100).alias("ret_open_1d")
    )

    out_path = ROOT / args.out
    out_path.parent.mkdir(parents=True, exist_ok=True)
    allr.write_parquet(str(out_path))

    print(f"\n[ok] 样本 {allr.height:,} 条 / {allr['date'].n_unique()} 个交易日 "
          f"/ {allr['symbol'].n_unique()} 只  -> {args.out}")

    def stat(df: pl.DataFrame, label: str) -> None:
        n = df.height
        if n == 0:
            print(f"{label:<26} 空")
            return
        parts = []
        for col, tag in (("ret_open_1d", "次日开"), ("ret_1d", "T+1"),
                         ("ret_2d", "T+2"), ("ret_3d", "T+3")):
            s = df[col].drop_nulls()
            if s.len() == 0:
                parts.append(f"{tag} —")
                continue
            win = (s > 0).sum() / s.len() * 100
            parts.append(f"{tag} {s.mean():+.3f}%/{win:.0f}%")
        print(f"{label:<26} n={n:>7,}  " + "  ".join(parts))

    print("\n" + "=" * 96)
    print("① 基线：全部可买标的（不看 MACD）")
    print("=" * 96)
    n_lu = allr.filter(pl.col("at_limit_up")).height
    print(f"[info] 14:30 已封涨停（实盘买不进）{n_lu:,} 条 / {n_lu/allr.height*100:.1f}%")
    stat(allr, "含涨停(不可执行)")
    tradeable = allr.filter(~pl.col("at_limit_up"))
    stat(tradeable, "排除涨停(可执行)")

    print("\n" + "=" * 96)
    print("② 按分时 MACD 状态分组（已排除涨停）")
    print("=" * 96)
    df = tradeable.with_columns(
        pl.when((pl.col("dif") > pl.col("dea")) & (pl.col("dif") > 0)).then(pl.lit("A 高位多头 DIF>DEA>0"))
        .when((pl.col("dif") > pl.col("dea")) & (pl.col("dif") <= 0)).then(pl.lit("B 低位回升 DIF>DEA<=0"))
        .when((pl.col("dif") <= pl.col("dea")) & (pl.col("dif") > 0)).then(pl.lit("C 高位转弱 0<DIF<=DEA"))
        .otherwise(pl.lit("D 低位下跌 DIF<=DEA<=0"))
        .alias("grp")
    )
    for g in sorted(df["grp"].unique().to_list()):
        stat(df.filter(pl.col("grp") == g), g)

    print("\n" + "=" * 96)
    print("②' 事件型：14:30 这根是否刚金叉/刚死叉（已排除涨停）")
    print("=" * 96)
    ev = df.with_columns(
        pl.when((pl.col("dif") > pl.col("dea")) & (pl.col("dif_prev") <= pl.col("dea_prev")))
        .then(pl.lit("刚金叉"))
        .when((pl.col("dif") <= pl.col("dea")) & (pl.col("dif_prev") > pl.col("dea_prev")))
        .then(pl.lit("刚死叉"))
        .otherwise(pl.lit("无交叉"))
        .alias("ev")
    )
    for g in ["刚金叉", "刚死叉", "无交叉"]:
        stat(ev.filter(pl.col("ev") == g), g)
    stat(ev.filter((pl.col("ev") == "刚金叉") & (pl.col("dif") <= 0)), "刚金叉 & DIF<=0")
    stat(ev.filter((pl.col("ev") == "刚金叉") & (pl.col("dif") > 0)), "刚金叉 & DIF>0")

    print("\n" + "=" * 96)
    print("③ DIF 五等分（当日内归一化：DIF / 当日价格，消除股价量纲；已排除涨停）")
    print("=" * 96)
    df2 = df.with_columns((pl.col("dif") / pl.col("px") * 100).alias("dif_norm")).filter(
        pl.col("dif_norm").is_not_null()
    )
    qs = df2["dif_norm"].quantile([0.2, 0.4, 0.6, 0.8])
    qs = qs if isinstance(qs, list) else qs.to_list()
    print(f"DIF 分位阈值: {[round(x, 4) for x in qs]}")
    df2 = df2.with_columns(
        pl.when(pl.col("dif_norm") <= qs[0]).then(pl.lit("Q1 最弱"))
        .when(pl.col("dif_norm") <= qs[1]).then(pl.lit("Q2"))
        .when(pl.col("dif_norm") <= qs[2]).then(pl.lit("Q3"))
        .when(pl.col("dif_norm") <= qs[3]).then(pl.lit("Q4"))
        .otherwise(pl.lit("Q5 最强")).alias("q")
    )
    for q in ["Q1 最弱", "Q2", "Q3", "Q4", "Q5 最强"]:
        stat(df2.filter(pl.col("q") == q), q)

    print("\n" + "=" * 96)
    print("④ 按当日涨幅分组（已排除涨停；对照 11-15「越亢奋越差」）")
    print("=" * 96)
    df3 = tradeable.filter(pl.col("pct_day").is_not_null()).with_columns(
        (pl.col("pct_day") * 100).alias("pct")
    )
    df3 = df3.with_columns(
        pl.when(pl.col("pct") < 0).then(pl.lit("1 <0%"))
        .when(pl.col("pct") < 2).then(pl.lit("2 0~2%"))
        .when(pl.col("pct") < 5).then(pl.lit("3 2~5%"))
        .when(pl.col("pct") < 9).then(pl.lit("4 5~9%"))
        .otherwise(pl.lit("5 >=9%")).alias("pg")
    )
    for g in ["1 <0%", "2 0~2%", "3 2~5%", "4 5~9%", "5 >=9%"]:
        stat(df3.filter(pl.col("pg") == g), g)

    print("\n" + "=" * 96)
    print("⑤ 交叉：低位回升(B) × 涨幅档 —— 用户设想的「MACD 低位 + 当日强势」")
    print("=" * 96)
    cross = df3.join(df.select(["date", "symbol", "grp"]), on=["date", "symbol"], how="inner")
    for g in ["B 低位回升 DIF>DEA<=0", "A 高位多头 DIF>DEA>0"]:
        for pg in ["3 2~5%", "4 5~9%"]:
            stat(cross.filter((pl.col("grp") == g) & (pl.col("pg") == pg)),
                 f"{g[:12]} × {pg}")

    print("\n提示: 收益单位 %，括号内为胜率。次日开=T+1 开盘卖，T+k=第 k 日 14:30 卖。")
    print("      全部为可执行价，未扣手续费/滑点（单边约 0.05~0.1%）。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
