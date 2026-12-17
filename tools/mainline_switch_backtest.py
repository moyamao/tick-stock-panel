"""主线轮动策略回测（用户 2026-12-05 口径）。

策略（5 条规则）：
    1. 10 点之前不卖持仓 —— 所有卖出（止盈/止损/换股）最早 10:00 触发；
    2. 十点以后判断主线，从「板块」里找热点 —— 10:00 用概念板块成分股涨幅
       中位数 + 涨停家数 + 昨日涨停梯队主线榜加权，取最热的 N 个板块；
    3. 挑一个主线内的熟悉的股或者还没涨停的买进去就等着 —— 主线成分股中，
       10:00 涨幅在 [min_rise, max_rise) 且成交额达标、非 ST，按成交额/涨幅
       排序取 Top1，单票满仓；
    4. 次日观察，弱就换，强就留 —— 持仓次日 10:00 判：当日翻绿 / 相对成本
       亏损超阈值 / 板块掉出热点 → 卖出换新票，否则留；
    5. 赚 10 个点止盈，亏 5 个点止损 —— 持仓期内（10:00 后）分钟最高/最低价
       触及即成交，T+1 约束下买入当日不检查卖出。

口径说明：
    - 「熟悉的股」无法回放，用「主线内流动性最好 / 涨得最稳」作代理，可用
      --pick-by 切换 amount / rise / close_to_limit；
    - 成本：佣金双边万 2.5 + 卖出印花税万 5；
    - 概念成分是当前快照回看历史（本地自 2026-07 起留存），早年有归属漂移；
    - 分钟线 amount 是单分钟成交额，10:00 口径用当日累计到 10:00 的和。

用法：
    ./backend/.venv/bin/python tools/mainline_switch_backtest.py
    ./backend/.venv/bin/python tools/mainline_switch_backtest.py --start 2026-09-01 --end 2026-12-04 --pick-by rise
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
sys.path.insert(0, str(ROOT / "backend"))

# 宽口径属性标签，不是题材板块（与 fast_rise 同口径）
EXCLUDE_KEYWORDS = (
    "融资融券", "股通", "转融券", "预增", "预盈", "预减", "扭亏",
    "破净", "高送转", "次新股", "标的", "注册制", "ST板块", "回购",
)


@dataclass
class Position:
    symbol: str
    name: str
    sector: str
    entry_date: date
    entry_price: float
    qty: float


@dataclass
class Trade:
    symbol: str
    name: str
    sector: str
    buy_date: str
    buy_price: float
    sell_date: str
    sell_price: float
    pnl_pct: float
    pnl_cash: float
    hold_days: int
    exit_reason: str


def load_instruments() -> dict[str, str]:
    df = pl.read_parquet(DATA / "instruments/instruments.parquet", columns=["symbol", "name"])
    return {str(r["symbol"]): str(r["name"]) for r in df.iter_rows(named=True)}


def load_concept_map() -> pl.DataFrame:
    """展开 (symbol, concept) 映射，排除宽口径标签。"""
    df = pl.read_parquet(DATA / "ext_data/ext_gn_ths/part.parquet")
    rows: list[tuple[str, str]] = []
    for r in df.iter_rows(named=True):
        sym = str(r["symbol"])
        for c in str(r["所属概念"] or "").split(";"):
            c = c.strip()
            if c and not any(k in c for k in EXCLUDE_KEYWORDS):
                rows.append((sym, c))
    m = pl.DataFrame(rows, schema={"symbol": pl.Utf8, "concept": pl.Utf8}, orient="row").unique()
    cnt = m.group_by("concept").len()
    keep = cnt.filter((pl.col("len") >= 5) & (pl.col("len") <= 300))["concept"]
    return m.filter(pl.col("concept").is_in(keep))


def load_prev_closes_all(minute_dir: str) -> dict[date, dict[str, float]]:
    """用分钟线当日最后一根 bar 的 close 作昨收。

    日线 enriched 是复权价、分钟线是原始价，两者混用会让涨幅计算错误
    （如中际旭创 8/4 日线 open 938.5 vs 分钟线 983.0）。必须同口径。
    """
    base = DATA / minute_dir
    out: dict[date, dict[str, float]] = {}
    for p in sorted(base.glob("date=*/part.parquet")):
        d = date.fromisoformat(p.parent.name.split("=")[1])
        if d < date(2026, 8, 1):
            continue
        df = pl.read_parquet(p, columns=["symbol", "datetime", "close"])
        last = df.sort("datetime").group_by("symbol").agg(pl.col("close").last())
        out[d] = {str(r["symbol"]): float(r["close"]) for r in last.iter_rows(named=True) if r["close"]}
    return out


def load_mainline() -> dict[date, list[str]]:
    df = pl.read_parquet(
        DATA / "mainline_history/part.parquet",
        columns=["date", "kind", "member", "rank"],
    ).filter((pl.col("kind") == "concept") & (pl.col("rank") <= 10))
    out: dict[date, list[str]] = {}
    for r in df.sort(["date", "rank"]).iter_rows(named=True):
        out.setdefault(r["date"], []).append(str(r["member"]))
    return out


def load_index_baseline() -> dict[str, dict[date, float]]:
    out: dict[str, dict[date, float]] = {}
    for sym in ["000300.SH", "000852.SH", "000001.SH"]:
        rows: dict[date, float] = {}
        for p in sorted((DATA / "kline_index_enriched").glob("date=*/part.parquet")):
            d = date.fromisoformat(p.parent.name.split("=")[1])
            if d < date(2026, 8, 1):
                continue
            df = pl.read_parquet(p, columns=["symbol", "close"]).filter(pl.col("symbol") == sym)
            if not df.is_empty():
                rows[d] = float(df["close"][0])
        out[sym] = rows
    return out


def load_st_symbols() -> set[str]:
    df = pl.read_parquet(DATA / "instruments/instruments.parquet", columns=["symbol", "name"])
    return {
        str(r["symbol"]) for r in df.iter_rows(named=True)
        if "ST" in str(r["name"]).upper()
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2026-09-01")
    ap.add_argument("--end", default="2026-12-04")
    ap.add_argument("--top-sectors", type=int, default=3)
    ap.add_argument("--min-rise", type=float, default=0.02)
    ap.add_argument("--max-rise", type=float, default=0.095)
    ap.add_argument("--min-amount", type=float, default=5e7)
    ap.add_argument("--take-profit", type=float, default=0.10)
    ap.add_argument("--stop-loss", type=float, default=-0.05)
    ap.add_argument("--weak-pct", type=float, default=-0.03)
    ap.add_argument("--pick-by", choices=["amount", "rise", "close_to_limit"], default="amount")
    ap.add_argument("--commission", type=float, default=0.00025)
    ap.add_argument("--stamp", type=float, default=0.0005)
    ap.add_argument("--out", default="")
    ap.add_argument("--minute-dir", default="kline_minute_5m", help="分钟线目录：kline_minute_5m（全覆盖）或 kline_minute")
    args = ap.parse_args()

    t0 = time.time()
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    names = load_instruments()
    cmap = load_concept_map()
    closes = load_prev_closes_all(args.minute_dir)
    mainline = load_mainline()
    st_syms = load_st_symbols()
    bench = load_index_baseline()
    print(f"[加载] 概念映射 {len(cmap)} 行 / 昨收 {len(closes)} 天 / 主线 {len(mainline)} 天 / ST {len(st_syms)}")

    day_files = sorted(
        p for p in (DATA / args.minute_dir).glob("date=*/part.parquet")
        if start <= date.fromisoformat(p.parent.name.split("=")[1]) <= end
    )
    print(f"[回测] {len(day_files)} 个交易日 {start} ~ {end} (数据源 {args.minute_dir})")

    cash = 1.0
    pos: Position | None = None
    trades: list[Trade] = []
    equity: list[dict] = []
    daily_sectors: list[dict] = []
    prev_ml: list[str] = []

    for idx, p in enumerate(day_files):
        day = date.fromisoformat(p.parent.name.split("=")[1])
        px = closes.get(day - timedelta(days=1), {})
        # 跳过周末：用最近有数据的前一交易日（closes 已按交易日存）
        if not px:
            prev_days = [d for d in closes if d < day]
            px = closes[max(prev_days)] if prev_days else {}
        if not px:
            continue

        bars = pl.read_parquet(
            p, columns=["symbol", "datetime", "open", "high", "low", "close", "amount"]
        )
        # datetime 是 naive 本地时间
        t_open10 = datetime(day.year, day.month, day.day, 10, 0)
        snap = bars.filter(pl.col("datetime") == t_open10)
        if snap.is_empty():
            continue

        # ── 涨跌幅 + 10:00 累计成交额 ──────────────────────
        amt10 = (
            bars.filter(pl.col("datetime") <= t_open10)
            .group_by("symbol").agg(pl.col("amount").sum().alias("amt10"))
        )
        snap = snap.join(amt10, on="symbol", how="left")
        snap = snap.with_columns(
            pl.col("symbol").cast(pl.Utf8).alias("symbol"),
        ).filter(pl.col("symbol").is_in(list(px.keys())))
        snap = snap.with_columns(
            (pl.col("close") / pl.col("symbol").replace_strict(px, default=None) - 1).alias("pct")
        ).drop_nulls(["pct"])
        if snap.is_empty():
            continue

        # ── 判主线：概念热度 = 成分涨幅中位数 + 涨停家数 + 昨日主线加分 ──
        sf = snap.join(cmap, on="symbol", how="inner")
        sector = (
            sf.group_by("concept")
            .agg([
                pl.col("pct").median().alias("med"),
                pl.col("pct").mean().alias("avg"),
                pl.len().alias("n"),
                (pl.col("pct") >= 0.095).sum().alias("lu"),
                pl.col("amt10").sum().alias("sector_amt"),
            ])
            .filter((pl.col("n") >= 5) & (pl.col("med") > 0))
            .with_columns(
                (pl.col("med") + 0.003 * pl.col("lu")
                 + pl.when(pl.col("concept").is_in(prev_ml)).then(0.01).otherwise(0.0)
                 ).alias("score")
            )
            .sort("score", descending=True)
        )
        hot = sector.head(args.top_sectors)["concept"].to_list()
        if not hot:
            hot = sector.head(1)["concept"].to_list()
        daily_sectors.append({
            "date": day.isoformat(),
            "hot": hot,
            "top5": sector.head(5).select(["concept", "med", "lu", "score"]).to_dicts(),
        })

        # ── 持仓处理：T+1 之后才允许卖出 ────────────────────
        exit_reason = ""
        intraday_exit = False  # 盘中止盈止损 → 当天不再买入（避免用 10:00 快照价未来函数）
        if pos is not None and day > pos.entry_date:
            tp_price = pos.entry_price * (1 + args.take_profit)
            sl_price = pos.entry_price * (1 + args.stop_loss)
            # 10:00 后才检查止盈止损（规则 1：10 点前不卖）
            after = bars.filter(
                (pl.col("symbol") == pos.symbol) & (pl.col("datetime") >= t_open10)
            ).sort("datetime")
            hit = None
            if not after.is_empty():
                tp_bar = after.filter(pl.col("high") >= tp_price).head(1)
                sl_bar = after.filter(pl.col("low") <= sl_price).head(1)
                cands = []
                if not tp_bar.is_empty():
                    r = tp_bar.row(0, named=True)
                    cands.append((r["datetime"], "止盈", max(float(r["open"]), tp_price)))
                if not sl_bar.is_empty():
                    r = sl_bar.row(0, named=True)
                    cands.append((r["datetime"], "止损", min(float(r["open"]), sl_price)))
                if cands:
                    hit = min(cands, key=lambda x: x[0])
            if hit:
                _, exit_reason, sell_px = hit
                intraday_exit = True
            else:
                # 10:00 判强弱：翻绿 / 亏损超阈值 / 板块掉出热点
                cur = snap.filter(pl.col("symbol") == pos.symbol)
                if cur.is_empty():
                    sell_px, exit_reason = pos.entry_price, "停牌/无行情"
                else:
                    r = cur.row(0, named=True)
                    day_pct = float(r["pct"])
                    ret = float(r["close"]) / pos.entry_price - 1
                    if day_pct < 0:
                        exit_reason = "当日翻绿"
                    elif ret < args.weak_pct:
                        exit_reason = "亏损超阈值"
                    elif pos.sector not in hot:
                        exit_reason = "板块转弱"
                    sell_px = float(r["close"])
            if exit_reason:
                pnl = (sell_px / pos.entry_price - 1)
                cash += pos.qty * sell_px * (1 - args.commission - args.stamp)
                trades.append(Trade(
                    pos.symbol, pos.name, pos.sector,
                    pos.entry_date.isoformat(), round(pos.entry_price, 4),
                    day.isoformat(), round(sell_px, 4),
                    round(pnl * 100, 2),
                    round(pos.qty * sell_px * (1 - args.commission - args.stamp) - pos.qty * pos.entry_price * (1 + args.commission), 6),
                    (day - pos.entry_date).days, exit_reason,
                ))
                pos = None

        # ── 买入：主线内未涨停、流动性达标的 Top1 ───────────
        # 盘中止盈止损当天空仓，等次日 10:00 再买（否则用 10:00 快照价回补是未来函数）
        if pos is None and not intraday_exit:
            c = (
                sf.filter(pl.col("concept").is_in(hot))
                .filter(
                    (pl.col("pct") >= args.min_rise)
                    & (pl.col("pct") < args.max_rise)
                    & (pl.col("amt10") >= args.min_amount)
                    & (~pl.col("symbol").is_in(st_syms))
                )
                .unique(subset=["symbol"])
                .sort("amt10" if args.pick_by == "amount" else "pct", descending=True)
            )
            if not c.is_empty():
                r = c.row(0, named=True)
                buy_px = float(r["close"])
                if buy_px > 0:
                    qty = cash * (1 - args.commission) / buy_px
                    pos = Position(
                        str(r["symbol"]), names.get(str(r["symbol"]), ""), str(r["concept"]),
                        day, buy_px, qty,
                    )
                    cash = 0.0

        # ── 收盘净值 ──────────────────────────────────────
        last = bars.filter(pl.col("datetime") == datetime(day.year, day.month, day.day, 15, 0))
        if not last.is_empty() and pos is not None:
            r = last.filter(pl.col("symbol") == pos.symbol)
            mark = float(r["close"][0]) if not r.is_empty() else pos.entry_price
        else:
            mark = pos.entry_price if pos else 0.0
        equity.append({
            "date": day.isoformat(),
            "equity": round(cash + (pos.qty * mark if pos else 0), 6),
            "position": pos.symbol if pos else "",
            "sector": pos.sector if pos else "",
            "hot": hot[0] if hot else "",
        })
        prev_ml = mainline.get(day, prev_ml)
        if (idx + 1) % 20 == 0:
            print(f"  {idx+1}/{len(day_files)} {day} 净值 {equity[-1]['equity']:.4f}")

    # ── 汇总 ──────────────────────────────────────────────
    eq_vals = [e["equity"] for e in equity]
    # 初始资金恒为 1.0（首日买入后按收盘价 mark，故首日净值可能≠1）
    total_ret = eq_vals[-1] - 1.0 if eq_vals else 0
    peak, max_dd = 0.0, 0.0
    for v in eq_vals:
        peak = max(peak, v)
        max_dd = min(max_dd, v / peak - 1)
    wins = [t for t in trades if t.pnl_pct > 0]
    gross_win = sum(t.pnl_pct for t in wins) / len(wins) if wins else 0
    losses = [t for t in trades if t.pnl_pct <= 0]
    gross_loss = abs(sum(t.pnl_pct for t in losses) / len(losses)) if losses else 0

    bench_ret = {}
    for sym, series in bench.items():
        ds = sorted(d for d in series if start <= d <= end)
        if len(ds) >= 2:
            bench_ret[sym] = round(series[ds[-1]] / series[ds[0]] - 1, 4)

    result = {
        "params": {k: v for k, v in vars(args).items() if k != "out"},
        "summary": {
            "start": args.start, "end": args.end,
            "total_return": round(total_ret, 4),
            "max_drawdown": round(max_dd, 4),
            "n_trades": len(trades),
            "win_rate": round(len(wins) / len(trades), 4) if trades else 0,
            "avg_win_pct": round(gross_win, 2),
            "avg_loss_pct": round(gross_loss, 2),
            "profit_factor": round(gross_win / gross_loss, 2) if gross_loss else None,
            "trading_days": len(equity),
            "benchmark": bench_ret,
            "elapsed_sec": round(time.time() - t0, 1),
        },
        "trades": [t.__dict__ for t in trades],
        "equity": equity,
        "daily_sectors": daily_sectors,
    }
    out = Path(args.out) if args.out else ROOT / "out" / f"mainline_switch_{args.pick_by}_{args.start}_{args.end}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[完成] 总收益 {total_ret*100:.2f}% 最大回撤 {max_dd*100:.2f}% "
          f"交易 {len(trades)} 笔 胜率 {result['summary']['win_rate']*100:.1f}% "
          f"基准 {bench_ret} → {out} ({result['summary']['elapsed_sec']}s)")


if __name__ == "__main__":
    main()
