"""「速涨」真实数据回放：用本地 1 分钟线模拟逐分钟行情，验证信号密度与内容。

用法：
    python tools/fast_rise_replay.py --date 2026-12-03
    python tools/fast_rise_replay.py --date 2026-12-03 --min-rise 0.04 --window 5

说明：
    - 生产环境 6 秒一轮轮询，本工具按 1 分钟推进，窗口涨幅用分钟收盘价近似；
      真实盘中会比回放更灵敏（采样更密），回放看到的是保守下限。
    - 成交额按当日累计口径（与线上快照一致），不是单分钟成交额。
    - 去重状态写到临时文件，不污染线上 fast_rise_state.json。
"""
from __future__ import annotations

import argparse
import sys
import tempfile
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from app.services import fast_rise  # noqa: E402

TZ = timezone(timedelta(hours=8))
DATA = ROOT / "data"


def _prev_close(day: date) -> dict[str, float]:
    base = DATA / "kline_daily_enriched"
    files = sorted(base.glob("date=*/part.parquet"))
    prev = [p for p in files if p.parent.name.split("=")[1] < day.isoformat()]
    if not prev:
        return {}
    df = pl.read_parquet(prev[-1], columns=["symbol", "close"])
    print(f"[回放] 昨收取 {prev[-1].parent.name}")
    return {str(r["symbol"]): float(r["close"]) for r in df.iter_rows(named=True)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-12-03")
    ap.add_argument("--window", type=int, default=fast_rise.WINDOW_MINUTES)
    ap.add_argument("--min-rise", type=float, default=fast_rise.MIN_RISE)
    ap.add_argument("--min-day", type=float, default=fast_rise.MIN_DAY_PCT)
    ap.add_argument("--min-stocks", type=int, default=fast_rise.MIN_RISING_STOCKS)
    ap.add_argument("--refresh", type=int, default=fast_rise.REFRESH_SECONDS)
    ap.add_argument("--repush-interval", type=int, default=fast_rise.REPUSH_INTERVAL)
    ap.add_argument("--max-day", type=int, default=fast_rise.MAX_PUSH_PER_DAY)
    ap.add_argument("--max-30min", type=int, default=fast_rise.MAX_PUSH_PER_30MIN)
    ap.add_argument("--max-members", type=int, default=fast_rise.MAX_SECTOR_MEMBERS)
    ap.add_argument("--min-sector-median", type=float, default=fast_rise.MIN_SECTOR_MEDIAN,
                    help="板块内窗口涨幅中位数门槛（窗口缩短时要同步下调）")
    ap.add_argument("--min-sector-median-rebound", type=float,
                    default=fast_rise.MIN_SECTOR_MEDIAN_REBOUND)
    ap.add_argument("--rank-by", choices=["rapid", "breadth"], default="breadth",
                    help="同档内排序依据: breadth=板块广度优先(默认) / rapid=只数优先(旧版)")
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    day = date.fromisoformat(args.date)
    # 允许从命令行覆盖模块级参数，回测不同口径不用改代码
    fast_rise.WINDOW_MINUTES = args.window
    fast_rise.MIN_RISE = args.min_rise
    fast_rise.MIN_DAY_PCT = args.min_day
    fast_rise.MIN_RISING_STOCKS = args.min_stocks
    fast_rise.REFRESH_SECONDS = args.refresh
    fast_rise.REPUSH_INTERVAL = args.repush_interval
    fast_rise.MAX_PUSH_PER_DAY = args.max_day
    fast_rise.MAX_PUSH_PER_30MIN = args.max_30min
    fast_rise.MAX_SECTOR_MEMBERS = args.max_members
    fast_rise.MIN_SECTOR_MEDIAN = args.min_sector_median
    fast_rise.MIN_SECTOR_MEDIAN_REBOUND = args.min_sector_median_rebound
    fast_rise.RANK_BY_BREADTH = args.rank_by == "breadth"

    p = DATA / "kline_minute" / f"date={day.isoformat()}" / "part.parquet"
    if not p.exists():
        raise SystemExit(f"缺少分钟数据: {p}")
    bars = pl.read_parquet(p, columns=["symbol", "datetime", "close", "amount"]).sort(
        ["symbol", "datetime"]
    )
    bars = bars.with_columns(pl.col("amount").cum_sum().over("symbol").alias("cum_amount"))
    prev = _prev_close(day)
    if not prev:
        raise SystemExit("缺少昨收数据")

    state = Path(tempfile.mkdtemp()) / "fast_rise_state.json"
    mon = fast_rise.FastRiseMonitor(DATA, state_path=state)

    events: list[dict] = []
    minutes = sorted({d for d in bars["datetime"].unique().to_list()})
    prev_df: pl.DataFrame | None = None
    for ts in minutes:
        snap = bars.filter(pl.col("datetime") == ts)
        prices = {
            str(r["symbol"]): (float(r["close"]), float(r["cum_amount"]))
            for r in snap.iter_rows(named=True)
            if str(r["symbol"]) in prev
        }
        if not prices:
            continue
        rows = [
            {
                "symbol": sym,
                "close": px,
                "change_pct": px / prev[sym] - 1 if prev[sym] > 0 else 0.0,
                "amount": amt,
            }
            for sym, (px, amt) in prices.items()
        ]
        now = ts.replace(tzinfo=TZ) if ts.tzinfo is None else ts
        cur_df = pl.DataFrame(rows)
        # 补一个「上一分钟的价」到 t-60s 桶: 分钟级回放里首根 bar 没有基准,
        # 会把「爆发第一分钟」(如午后 13:01) 整段漏掉 —— 生产 6 秒轮询不会。
        # 显式喂 t-60s 后, 窗口 base 正好命中它, 等价于真实的 1 分钟涨幅。
        if prev_df is not None:
            mon._feed(mon._prepare(prev_df), now - timedelta(seconds=60))
        events += mon.evaluate(cur_df, now=now)
        prev_df = cur_df

    print(f"\n[回放] {day} 共 {len(minutes)} 分钟，信号 {len(events)} 条")
    if not events:
        return
    print(f"{'时间':<6}{'板块':<14}{'代码':<11}{'窗口涨幅':>9}{'当日':>8}{'只数':>4}")
    for e in events:
        hhmm = datetime.fromtimestamp(e["ts"] / 1000, TZ).strftime("%H:%M")
        print(f"{hhmm:<6}{e['sector_name'][:12]:<14}{e['symbol']:<11}"
              f"{e['window_ret']*100:>8.1f}%{e['change_pct']*100:>7.1f}%"
              f"{e['sector_rapid_count']:>4}")

    # 推送之后怎么走：30 分钟后 / 当日收盘，用来判断这类信号值不值得跟
    priced = bars.select(["symbol", "datetime", "close"])
    stat: dict[str, list[tuple[float, float]]] = {}
    for e in events:
        sym = e["symbol"]
        t_at = datetime.fromtimestamp(e["ts"] / 1000, TZ).replace(tzinfo=None)
        s = priced.filter(pl.col("symbol") == sym).sort("datetime")
        p0 = e["price"] or 0.0
        if s.is_empty() or p0 <= 0:
            continue
        after = s.filter(pl.col("datetime") >= t_at)
        if after.is_empty():
            continue
        # 分钟线只记有成交的分钟，北交所等品种可能整段没有成交，
        # 所以取「截至 T+30min 的最后一根」而不是在 after 里截取
        w30 = s.filter(pl.col("datetime") <= t_at + timedelta(minutes=30))["close"]
        if w30.is_empty():
            continue
        p30 = float(w30[-1])
        pc = float(s["close"][-1])
        e["r30"] = round(p30 / p0 - 1, 4)
        e["rclose"] = round(pc / p0 - 1, 4)
        stat.setdefault(e.get("day_kind") or "未知", []).append((e["r30"], e["rclose"]))

    if stat:
        print(f"\n[回放] 推送后表现（相对推送价）：")
        print(f"{'类型':<10}{'条数':>5}{'30分钟均值':>12}{'收盘均值':>10}{'收盘胜率':>9}")
        allv: list[tuple[float, float]] = []
        for kind, vals in sorted(stat.items()):
            allv += vals
            n = len(vals)
            r30 = sum(v[0] for v in vals) / n
            rc = sum(v[1] for v in vals) / n
            win = sum(1 for v in vals if v[1] > 0) / n
            print(f"{kind:<10}{n:>5}{r30*100:>11.2f}%{rc*100:>9.2f}%{win*100:>8.0f}%")
        n = len(allv)
        r30 = sum(v[0] for v in allv) / n
        rc = sum(v[1] for v in allv) / n
        win = sum(1 for v in allv if v[1] > 0) / n
        print(f"{'合计':<10}{n:>5}{r30*100:>11.2f}%{rc*100:>9.2f}%{win*100:>8.0f}%")

    if args.out:
        import json
        Path(args.out).write_text(json.dumps(events, ensure_ascii=False, indent=2),
                                  encoding="utf-8")
        print(f"[回放] 明细已写入 {args.out}")


if __name__ == "__main__":
    main()
