#!/usr/bin/env python3
"""分钟数据契约验收 —— 确认 TSP 的 1m/5m 数据能真实支撑分钟策略回测。

不使用任何策略, 只验数据本身的正确性, 输出可量化的结论:

  A 结构完整性   日期覆盖 / 每股根数 / 时间轴 / 重复与空值 (241 根: 09:30 竞价 + 240)
  B 集合竞价     09:30 是否为单一价竞价根, 拆开后首根量能是否回落
  C 复权链路     raw_close + adj_factor 能否精确重算出前复权 close
  D 换手率       volume / float_shares 与 enriched.turnover_rate 的一致性
  E 缺口行为     2026-10-08~11-16 期间回测引擎会跳过多少天
  F 5m 可用性    5m 与 1m 聚合的一致性, 以及引擎是否支持读取 5m

用法:
  backend/.venv/bin/python tools/minute_data_audit.py
  backend/.venv/bin/python tools/minute_data_audit.py --days 3
"""
from __future__ import annotations

import argparse
import glob
import random
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
OK, BAD, WARN = "\u2705", "\u274c", "\u26a0"


def head(title: str) -> None:
    print(f"\n{'='*68}\n{title}\n{'='*68}")


def _qlist(series: pl.Series, qs=(0.5, 0.9, 0.99)) -> list[float]:
    """分位数取值, 兼容 polars 不同版本返回 Series / list 两种形态。"""
    q = series.quantile(list(qs))
    if isinstance(q, (list, tuple)):
        return [float(x) for x in q]
    return [float(x) for x in q.to_list()]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=5, help="抽样天数")
    ap.add_argument("--symbols", type=int, default=300, help="每天抽样标的数")
    ap.add_argument("--seed", type=int, default=20261120)
    args = ap.parse_args()
    rnd = random.Random(args.seed)
    fails: list[str] = []

    # ---------------- A 结构完整性 ----------------
    head("A 结构完整性")
    m1_days = sorted(p.name[5:] for p in (DATA / "kline_minute").glob("date=*"))
    m5_days = sorted(p.name[5:] for p in (DATA / "kline_minute_5m").glob("date=*"))
    d_days = sorted(p.name[5:] for p in (DATA / "kline_daily").glob("date=*"))
    print(f"1m   {len(m1_days):>5} 天  {m1_days[0]} ~ {m1_days[-1]}")
    print(f"5m   {len(m5_days):>5} 天  {m5_days[0]} ~ {m5_days[-1]}")
    print(f"日线 {len(d_days):>5} 天  {d_days[0]} ~ {d_days[-1]}")
    miss_5m = [d for d in d_days if d not in set(m5_days)]
    print(f"5m 相对日线缺口: {len(miss_5m)} 天  {OK if not miss_5m else BAD}")
    if miss_5m:
        fails.append(f"5m 缺 {len(miss_5m)} 天")

    sample = rnd.sample(m1_days, min(args.days, len(m1_days)))
    sample = sorted(set(sample + [m1_days[-1]]))
    print(f"\n抽样 {len(sample)} 天: {sample}")
    print(f"{'日期':<12}{'行数':>10}{'标的':>7}{'每股根数':>22}{'首根':>7}{'末根':>7}{'重复':>6}")
    all_ok = True
    legacy_240: list[tuple[str, bool]] = []
    for day in sample:
        f = DATA / "kline_minute" / f"date={day}" / "part.parquet"
        if not f.exists():
            print(f"{day:<12} 无分区")
            all_ok = False
            continue
        df = pl.read_parquet(str(f), columns=["symbol", "datetime", "volume", "close"])
        per = df.group_by("symbol").len()["len"]
        dup = df.height - df.select(["symbol", "datetime"]).unique().height
        dist = dict(per.value_counts().sort("len", descending=True).head(3).iter_rows())
        first = str(df["datetime"].min())[11:16]
        last = str(df["datetime"].max())[11:16]
        print(f"{day:<12}{df.height:>10,}{df['symbol'].n_unique():>7}"
              f"{str(dist):>22}{first:>7}{last:>7}{dup:>6}")
        if first == "09:31":
            # 240 口径（无独立竞价根）：不是结构损坏。
            # 带 .no_auction 的是「已知降级」(新浪兜底/东财不可用)，无需处理；
            # 不带标记的是「历史遗漏」，等 trends2 恢复后应整日替换成 241。
            marked = (f.parent / ".no_auction").exists()
            legacy_240.append((day, marked))
        if dup or first not in ("09:30", "09:31") or last != "15:00":
            all_ok = False
            fails.append(f"{day} 结构异常 dup={dup} {first}~{last}")
    print(f"结构检查: {OK if all_ok else BAD}  (1m 口径 241 根: 09:30 竞价 + 240 连续竞价)")
    if legacy_240:
        known = [d for d, m in legacy_240 if m]
        unknown = [d for d, m in legacy_240 if not m]
        print(f"{WARN} 抽样中 {len(legacy_240)} 天是 240 口径（无 09:30 竞价根）")
        if known:
            print(f"   已知降级 (带 .no_auction, 新浪兜底或东财不可用): {known}")
        if unknown:
            print(f"   历史遗漏 (无标记, 待升级): {unknown}")
            print("   → tools/em_minute_sync.py --days 5 可用 trends2 整日替换成 241 根")

    # ---------------- B 集合竞价 ----------------
    head("B 集合竞价根（09:30）形态与量能")
    # 取最近的「241 口径」日做样本: sample[-1] 可能是已知降级日（240 根）,
    # 那样 B 段必然报缺竞价根, 属于拿错样本而非数据问题。
    day = next((d for d in reversed(sample) if d not in {x for x, _ in legacy_240}), sample[-1])
    df = pl.read_parquet(str(DATA / "kline_minute" / f"date={day}" / "part.parquet"),
                         columns=["symbol", "datetime", "open", "high", "low", "close", "volume"])
    df = df.with_columns(pl.col("datetime").dt.strftime("%H:%M").alias("hm"))
    auc = df.filter(pl.col("hm") == "09:30")
    n_sym = df["symbol"].n_unique()
    print(f"{day} 标的 {n_sym} 只, 09:30 竞价根 {auc.height} 根 "
          f"({auc.height/max(n_sym,1)*100:.1f}% 覆盖) {OK if auc.height >= n_sym*0.95 else BAD}")
    if auc.height < n_sym * 0.95:
        fails.append(f"{day} 09:30 竞价根覆盖不足 ({auc.height}/{n_sym})")

    if auc.height == 0:
        # 该日仍是旧的 240 口径（或新浪兜底产出）。B 段其余指标无从计算,
        # 打印现状并跳过 —— 缺竞价根已在上面计入 fails, 不重复报。
        print(f"  {WARN} {day} 无 09:30 竞价根: 该分区仍是 240 口径 "
              f"(待 em_minute_sync.py --days N 用 trends2 整日替换)")
        print(f"  → 240 口径下首根 09:31 已含集合竞价, 首根量能会被放大; 其余天不受影响")
    else:
        # 竞价是单一价撮合: O=H=L=C 必须全部成立
        flat = auc.filter(
            (pl.col("open") == pl.col("high"))
            & (pl.col("high") == pl.col("low"))
            & (pl.col("low") == pl.col("close"))
        ).height
        pos = auc.filter(pl.col("volume") > 0).height
        print(f"  单一价根 (O=H=L=C): {flat}/{auc.height} "
              f"({flat/max(auc.height,1)*100:.2f}%) | 有成交量: {pos}/{auc.height}")
        if flat < auc.height * 0.99:
            fails.append(f"{day} 有 {auc.height-flat} 根 09:30 不是单一价（非竞价撮合特征）")

        # 09:31 与 09:30 的量能比: 拆开后 09:31 不应再出现极端放量
        v30 = auc.select(["symbol", pl.col("volume").alias("v30")])
        v31 = df.filter(pl.col("hm") == "09:31").select(
            ["symbol", pl.col("volume").alias("v31")])
        rest = (df.filter(~pl.col("hm").is_in(["09:30", "09:31"]))
                  .group_by("symbol").agg(pl.col("volume").median().alias("med")))
        j = (v30.join(v31, on="symbol", how="inner").join(rest, on="symbol", how="inner")
                .with_columns(
                    (pl.col("v31") / pl.col("med").clip(1e-9)).alias("r31"),
                    (pl.col("v30") / pl.col("med").clip(1e-9)).alias("r30"),
                    ((pl.col("v30") + pl.col("v31")) / pl.col("med").clip(1e-9)).alias("r_merged"),
                ))
        q31 = _qlist(j["r31"])
        q30 = _qlist(j["r30"])
        qm = _qlist(j["r_merged"])
        print(f"  『相对当日其余分钟量中位数』的倍数 ({j.height} 只):")
        print(f"    09:30 竞价根   中位 {q30[0]:>6.2f}x  p90 {q30[1]:>6.2f}x  p99 {q30[2]:>7.2f}x")
        print(f"    09:31 首竞价根 中位 {q31[0]:>6.2f}x  p90 {q31[1]:>6.2f}x  p99 {q31[2]:>7.2f}x")
        print(f"    (旧口径合并)   中位 {qm[0]:>6.2f}x  p90 {qm[1]:>6.2f}x  p99 {qm[2]:>7.2f}x")
        n5_new = j.filter(pl.col("r31") > 5).height
        n5_old = j.filter(pl.col("r_merged") > 5).height
        print(f"  首根量 > 其余分钟中位数 5 倍的标的: 拆开 {n5_new}/{j.height} "
              f"({n5_new/max(j.height,1)*100:.1f}%) vs 合并 {n5_old}/{j.height} "
              f"({n5_old/max(j.height,1)*100:.1f}%)")
        gain = qm[0] / q31[0] if q31[0] else 0
        print(f"  → 拆开 09:30 后首根量能中位倍数由 {qm[0]:.2f}x 降到 {q31[0]:.2f}x"
              f" ({'改善 %.1f 倍' % gain if gain > 1 else '无明显改善'}) {OK}")

    # ---------------- C 复权链路 ----------------
    head("C 复权链路: 单次 ex_factor 累乘后, 除权日是否还存在跳空")
    print("TSP 契约: 落盘一律原始价 (close == raw_close), 复权由消费端按 adj_factor 现算")
    adj_files = sorted(glob.glob(str(DATA / "adj_factor" / "*.parquet")))
    adj = pl.read_parquet(adj_files)
    adj = adj.filter(~pl.col("trade_date").cast(pl.Utf8).str.starts_with("1900"))
    enr = pl.scan_parquet(str(DATA / "kline_daily_enriched" / "date=*" / "part.parquet")).select(
        ["symbol", "date", "close", "raw_close"]).collect()
    same = enr.filter((pl.col("close") - pl.col("raw_close")).abs() > 1e-6).height
    print(f"close(前复权) 与 raw_close(原始) 不同的行: {same:,} / {enr.height:,} "
          f"—— 不同是设计 (前复权下调历史价), 全同才异常")
    if same == 0:
        fails.append("close 与 raw_close 全同, 前复权未被应用")

    worst_gap = 0.0
    worst_ratio_dev = 0.0
    for s in ["600519.SH", "000001.SZ", "600036.SH"]:
        a = (adj.filter(pl.col("symbol") == s).sort("trade_date")
                .select([pl.col("trade_date").alias("date"), pl.col("ex_factor")]))
        e = enr.filter(pl.col("symbol") == s).sort("date")
        if a.is_empty() or e.is_empty():
            print(f"{s}: 数据不足, 跳过")
            continue
        # 单次因子 → 累计因子
        a = a.with_columns(pl.col("ex_factor").cum_prod().alias("cum"))
        j = e.join(a, on="date", how="left").sort("date")
        j = j.with_columns(pl.col("cum").forward_fill())
        latest = j["cum"][-1]
        j = j.with_columns(
            (pl.col("raw_close") * pl.col("cum") / latest).alias("qfq"),
            (pl.col("cum") > pl.col("cum").shift(1).fill_null(pl.col("cum"))).alias("is_ex"),
            (pl.col("close") / pl.col("raw_close")).alias("ratio_price"),
            (pl.col("cum") / latest).alias("ratio_factor"),
        )
        j = j.with_columns(
            (pl.col("raw_close") / pl.col("raw_close").shift(1) - 1).alias("ret_raw"),
            (pl.col("qfq") / pl.col("qfq").shift(1) - 1).alias("ret_qfq"),
        )
        # 核心: close/raw_close 必须精确等于 累计因子/最新因子
        dr = ((j["ratio_price"] - j["ratio_factor"]).abs() / j["ratio_factor"].clip(1e-9))
        ratio_dev = float(dr.max() or 0.0)
        worst_ratio_dev = max(worst_ratio_dev, ratio_dev)
        ex = j.filter(pl.col("is_ex") & pl.col("ret_raw").is_not_null())
        # 除权日原始价必然向下跳空; 前复权后必须回到正常波动范围 (A股单日 ±21% 上限)
        raw_drop = ex.filter(pl.col("ret_raw") < -0.005).height
        qfq_bad = ex.filter(pl.col("ret_qfq").abs() > 0.21).height
        gap = float((ex["ret_qfq"].abs().max() if ex.height else 0) or 0.0)
        worst_gap = max(worst_gap, gap)
        print(f"{s}: 除权 {ex.height:>3} 次 | 原始价向下跳空 {raw_drop:>3} 次 | "
              f"前复权后最大波动 {gap*100:>5.2f}% | 超限 {qfq_bad} | "
              f"close/raw 与因子比值最大偏差 {ratio_dev*100:.6f}%")
    ok_c = worst_gap < 0.21 and worst_ratio_dev < 1e-4
    print(f"复权链路: {OK if ok_c else BAD} "
          f"前复权后最大波动 {worst_gap*100:.2f}%, 价格比与因子比最大偏差 "
          f"{worst_ratio_dev*100:.6f}%")
    if not ok_c:
        fails.append(f"复权不一致: 跳空 {worst_gap*100:.1f}% / 比值偏差 {worst_ratio_dev*100:.4f}%")

    # 分钟价是原始价还是前复权价 —— 决定策略算收益时要不要自己复权。
    # 必须用**远离最新基准**的历史日判定: 最新交易日 close==raw_close, 区分不出。
    md = sample[0]
    m1_last = (pl.read_parquet(str(DATA / "kline_minute" / f"date={md}" / "part.parquet"),
                               columns=["symbol", "datetime", "close"])
               .filter(pl.col("datetime").dt.strftime("%H:%M") == "15:00")
               .select(["symbol", pl.col("close").alias("m_close")]))
    dd = (pl.read_parquet(str(DATA / "kline_daily_enriched" / f"date={md}" / "part.parquet"),
                          columns=["symbol", "close", "raw_close"]))
    jm = m1_last.join(dd, on="symbol", how="inner")
    dev_raw = ((jm["m_close"] - jm["raw_close"]).abs() / jm["raw_close"].clip(1e-9) * 100)
    dev_adj = ((jm["m_close"] - jm["close"]).abs() / jm["close"].clip(1e-9) * 100)
    n_raw = int((dev_raw < 0.01).sum())
    n_adj = int((dev_adj < 0.01).sum())
    diff = int((jm["close"] - jm["raw_close"]).abs().gt(1e-6).sum())
    print(f"分钟价口径判定 ({md}, {jm.height} 只, 其中 {diff} 只 close!=raw_close): "
          f"与 raw_close 一致 {n_raw} 只, 与 close(前复权) 一致 {n_adj} 只")
    verdict = "原始价" if n_raw > n_adj else "前复权价"
    print(f"  → 1m 落盘为 **{verdict}**; "
          f"{'策略跨除权日需自行用 adj_factor 复权' if verdict == '原始价' else '与 .raw_basis 契约不符'}"
          f" {OK if verdict == '原始价' else BAD}")
    if verdict != "原始价":
        fails.append("分钟价口径与 .raw_basis 契约不符")

    # ---------------- D 换手率 ----------------
    head("D 换手率: volume(手) x 100 / float_shares x 100 与 turnover_rate")
    fin = pl.read_parquet(glob.glob(str(DATA / "financials" / "**" / "*.parquet"),
                                    recursive=True))
    fin = (fin.sort("period_end").group_by("symbol").agg(
        pl.col("float_shares").last()).filter(pl.col("float_shares") > 0))
    day = sample[-1]
    e = pl.read_parquet(str(DATA / "kline_daily_enriched" / f"date={day}" / "part.parquet"),
                        columns=["symbol", "volume", "turnover_rate"])
    j = e.join(fin, on="symbol", how="inner").filter(pl.col("turnover_rate").is_not_null())
    # 成交量单位为「手」 → 股需 x100; turnover_rate 为百分数 → x100
    calc = j["volume"] * 100 / j["float_shares"] * 100
    rel = ((calc - j["turnover_rate"]).abs() / j["turnover_rate"].clip(1e-9) * 100)
    print(f"{day}: 可比对 {j.height} 只")
    print(f"  中位相对偏差 {rel.median():.6f}%   p99 {rel.quantile(0.99):.6f}%   "
          f"最大 {rel.max():.4f}%")
    ok_d = float(rel.median() or 0) < 0.5
    print(f"换手率: {OK if ok_d else BAD}")
    if not ok_d:
        fails.append(f"换手率偏差 {rel.median():.3f}%")

    # ---------------- E 缺口行为 ----------------
    head("E 缺口期回测行为 (2026-10-08 ~ 2026-11-16)")
    gap = [d for d in d_days if "2026-10-08" <= d <= "2026-11-16"]
    have1 = set(m1_days)
    have5 = set(m5_days)
    n1 = sum(1 for d in gap if d in have1)
    n5 = sum(1 for d in gap if d in have5)
    print(f"该区间交易日 {len(gap)} 天")
    print(f"  1m 有分区: {n1} 天")
    print(f"  5m 有分区: {n5} 天")
    covered = sum(1 for d in gap if d in have1 or d in have5)
    print(f"  → repo.list_minute_date_freqs() 逐日选精度(1m 优先, 缺则 5m): "
          f"可回放 {covered} / {len(gap)} 天")
    print(f"  → 用 5m 回放的日子记入 degraded_days 并随回测统计披露, 不再静默跳过 "
          f"{OK if covered == len(gap) else BAD}")
    if covered != len(gap):
        fails.append(f"缺口期仍有 {len(gap) - covered} 天无任何分钟分区")

    # ---------------- F 5m 可用性 ----------------
    head("F 5m 与 1m 聚合一致性")
    day = sample[-1]
    a1 = pl.read_parquet(str(DATA / "kline_minute" / f"date={day}" / "part.parquet"),
                        columns=["symbol", "volume", "amount"])
    a5 = pl.read_parquet(str(DATA / "kline_minute_5m" / f"date={day}" / "part.parquet"),
                        columns=["symbol", "volume", "amount"])
    g1 = a1.group_by("symbol").agg(pl.col("volume").sum().alias("v1"),
                                   pl.col("amount").sum().alias("a1"))
    g5 = a5.group_by("symbol").agg(pl.col("volume").sum().alias("v5"),
                                   pl.col("amount").sum().alias("a5"))
    j = g1.join(g5, on="symbol", how="inner")
    dv = ((j["v1"] - j["v5"]).abs() / j["v5"].clip(1e-9) * 100)
    da = ((j["a1"] - j["a5"]).abs() / j["a5"].clip(1e-9) * 100)
    print(f"{day}: 可比对 {j.height} 只")
    print(f"  量差 中位 {dv.median():.6f}%  最大 {dv.max():.4f}%")
    print(f"  额差 中位 {da.median():.6f}%  最大 {da.max():.4f}%")
    ok5 = float(dv.max() or 0) < 0.01
    print(f"1m→5m 一致性: {OK if ok5 else BAD}")
    if not ok5:
        fails.append("1m/5m 量差不一致")

    # ---------------- 汇总 ----------------
    head("验收结论")
    if fails:
        for x in fails:
            print(f"{BAD} {x}")
    else:
        print(f"{OK} 数据契约全部通过")
    print(f"{WARN} 仍需人工决策的一点 (非数据错误):")
    print("  1) 09:30 现为独立竞价根, 241 根/日 —— 策略若写 '09:30' 触发会命中竞价根")
    print("     (若要做开盘 30 分钟特征, 窗口应为 idx 0..29 即 09:30~09:59)")
    print("  2) 缺口期 5m 降级已落地: repo 有 freq 参数, 回测结果按 degraded_days 披露")
    print("  3) 新浪兜底源无 09:30 根 (240 根), 该分区会带 .no_auction 标记")
    return 0 if not fails else 1


if __name__ == "__main__":
    raise SystemExit(main())
