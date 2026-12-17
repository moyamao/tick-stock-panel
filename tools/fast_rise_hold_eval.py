"""速涨观察池的持有收益评估：推送触发后买入，T+1 / T+2 卖出。

口径（2026-12-14）：
    - 样本：data/user_data/alerts.jsonl 中 rule_id=fast_rise 的全部推送；
    - 同一交易日同一只票被推多次只算一次（取当天首条，即首次触发）；
    - 买入价三档：push（推送快照价，理想成交）、next_minute（推送后第一根
      分钟收盘，更接近实际）、t_close（T 日收盘，假设收盘买）；
    - 卖出价：T+1 开盘/收盘、T+2 开盘/收盘；
    - 超额：个股「T 日收盘 -> 卖出日收盘」减去全市场同日同口径中位数收益，
      衡量选股而非入场时点；另外单独报「追高成本」= 推送价相对 T 日收盘的偏离。

用法：
    python tools/fast_rise_hold_eval.py
    python tools/fast_rise_hold_eval.py --buy next_minute --out out/fr_hold.json
"""
from __future__ import annotations

import argparse
import json
import statistics
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
TZ = timezone(timedelta(hours=8))


def load_calendar() -> list[str]:
    days = [p.parent.name.split("=")[1] for p in (DATA / "kline_daily_enriched").glob("date=*/part.parquet")]
    return sorted(days)


def load_daily(days: list[str]) -> dict[tuple[str, str], dict]:
    out: dict[tuple[str, str], dict] = {}
    for d in days:
        p = DATA / "kline_daily_enriched" / f"date={d}" / "part.parquet"
        if not p.exists():
            continue
        df = pl.read_parquet(p, columns=["symbol", "open", "close", "raw_close", "amount"])
        for r in df.iter_rows(named=True):
            out[(str(r["symbol"]), d)] = {
                "open": float(r["open"] or 0),
                "close": float(r["close"] or 0),
                "amount": float(r["amount"] or 0),
            }
    return out


def market_returns(days: list[str], daily: dict, base_day: str, end_day: str) -> float | None:
    """全市场等权（中位）从 base_day 收盘到 end_day 收盘的收益。"""
    vals: list[float] = []
    for (sym, d), rec in daily.items():
        if d != end_day:
            continue
        b = daily.get((sym, base_day))
        if not b or b["close"] <= 0 or rec["close"] <= 0:
            continue
        if rec["amount"] <= 0:
            continue
        r = rec["close"] / b["close"] - 1
        if -0.35 < r < 0.35:            # 剔除除权/异常
            vals.append(r)
    if not vals:
        return None
    return statistics.median(vals)


def load_signals() -> list[dict]:
    events: list[dict] = []
    for line in (DATA / "user_data" / "alerts.jsonl").read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if e.get("rule_id") != "fast_rise":
            continue
        ts = datetime.fromtimestamp(e["ts"] / 1000, TZ)
        e["_day"] = ts.date().isoformat()
        e["_time"] = ts.strftime("%H:%M:%S")
        events.append(e)
    # 同一天同一只票只留首条
    seen: set[tuple[str, str]] = set()
    uniq: list[dict] = []
    for e in sorted(events, key=lambda x: x["ts"]):
        key = (e["_day"], e["symbol"])
        if key in seen:
            continue
        seen.add(key)
        uniq.append(e)
    return uniq


_MINUTE_CACHE: dict[str, dict[str, list[tuple[str, float]]]] = {}


def minute_prices(day: str) -> dict[str, list[tuple[str, float]]]:
    if day in _MINUTE_CACHE:
        return _MINUTE_CACHE[day]
    p = DATA / "kline_minute" / f"date={day}" / "part.parquet"
    out: dict[str, list[tuple[str, float]]] = defaultdict(list)
    if p.exists():
        df = pl.read_parquet(p, columns=["symbol", "datetime", "close"]).sort(["symbol", "datetime"])
        for r in df.iter_rows(named=True):
            out[str(r["symbol"])].append((r["datetime"].strftime("%H:%M:%S"), float(r["close"])))
    _MINUTE_CACHE[day] = out
    return out


def buy_price(event: dict, mode: str, daily: dict) -> tuple[float, str]:
    if mode == "t_close":
        rec = daily.get((event["symbol"], event["_day"]))
        return (rec["close"], "T日收盘") if rec and rec["close"] > 0 else (0.0, "")
    if mode == "next_minute":
        bars = minute_prices(event["_day"]).get(event["symbol"]) or []
        for t, px in bars:
            if t >= event["_time"] and px > 0:
                return float(px), "推送后首根分钟"
        return 0.0, ""
    return float(event.get("price") or 0), "推送价"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--buy", choices=["push", "next_minute", "t_close"], default="push")
    ap.add_argument("--out", default="out/fast_rise_hold.json")
    args = ap.parse_args()

    cal = load_calendar()
    pos = {d: i for i, d in enumerate(cal)}
    daily = load_daily(cal[-40:])
    sig = load_signals()
    print(f"[持仓评估] 信号 {len(sig)} 条（已按 日+票 去重）")

    mk_cache: dict[tuple[str, str], float | None] = {}
    rows: list[dict] = []
    skipped: list[str] = []
    for e in sig:
        d = e["_day"]
        i = pos.get(d)
        if i is None:
            skipped.append(f"{d} {e['symbol']} 非交易日")
            continue
        buy, buy_src = buy_price(e, args.buy, daily)
        if buy <= 0:
            skipped.append(f"{d} {e['symbol']} 无买入价")
            continue
        t_close = (daily.get((e["symbol"], d)) or {}).get("close") or 0.0
        row = {
            "day": d, "time": e["_time"], "symbol": e["symbol"], "name": e.get("name") or "",
            "sector": e.get("sector_name") or "", "tier": e.get("tier") or "普通",
            "tags": e.get("tags") or [], "day_kind": e.get("day_kind") or "",
            "buy": round(buy, 3), "buy_src": buy_src,
            "push_price": e.get("price") or 0,
            "chase": round(buy / t_close - 1, 4) if t_close > 0 else None,
            "day_pct": e.get("change_pct"),
        }
        for h in (1, 2):
            j = i + h
            if j >= len(cal):
                row[f"t{h}_ret"] = None
                continue
            d2 = cal[j]
            rec = daily.get((e["symbol"], d2))
            if not rec or rec["close"] <= 0:
                row[f"t{h}_ret"] = None
                continue
            key = (d, d2)
            if key not in mk_cache:
                mk_cache[key] = market_returns(cal, daily, d, d2)
            mk = mk_cache[key]
            row[f"t{h}_ret"] = round(rec["close"] / buy - 1, 4)
            row[f"t{h}_open"] = round(rec["open"] / buy - 1, 4) if rec["open"] > 0 else None
            row[f"t{h}_close_over_t"] = (
                round(rec["close"] / t_close - 1, 4) if t_close > 0 else None
            )
            row[f"market_t{h}"] = round(mk, 4) if mk is not None else None
            if row[f"t{h}_close_over_t"] is not None and mk is not None:
                row[f"t{h}_excess"] = round(row[f"t{h}_close_over_t"] - mk, 4)
        rows.append(row)

    out = pl.DataFrame(rows)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")

    def agg(sub: pl.DataFrame, label: str) -> None:
        for h in (1, 2):
            col = f"t{h}_ret"
            if col not in sub.columns:
                continue
            v = [x for x in sub[col].to_list() if x is not None and -0.4 < x < 0.4]
            if not v:
                print(f"{label:<12} T+{h}: 无成熟样本")
                continue
            win = sum(1 for x in v if x > 0) / len(v)
            print(f"{label:<12} T+{h}  n={len(v):>3}  均值 {statistics.mean(v)*100:>+6.2f}%"
                  f"  中位 {statistics.median(v)*100:>+6.2f}%  胜率 {win*100:>3.0f}%")
        for h in (1, 2):
            col = f"t{h}_excess"
            if col not in sub.columns:
                continue
            v = [x for x in sub[col].to_list() if x is not None]
            if v:
                print(f"{label:<12} T+{h} 超额 n={len(v):>3}  均值 {statistics.mean(v)*100:>+6.2f}%"
                      f"  中位 {statistics.median(v)*100:>+6.2f}%"
                      f"  跑赢 {(sum(1 for x in v if x>0)/len(v))*100:>3.0f}%")

    print(f"\n买入口径：{args.buy}")
    agg(out, "全部")
    print()
    for k in sorted({r["day_kind"] for r in rows if r["day_kind"]}):
        agg(out.filter(pl.col("day_kind") == k), k)
    print()
    for k in sorted({r["tier"] for r in rows}):
        agg(out.filter(pl.col("tier") == k), f"档 {k}")
    print()
    print(f"{'日期':<12}{'条数':>4}{'T+1均值':>9}{'T+1胜率':>8}{'T+2均值':>9}{'T+2胜率':>8}")
    for d in sorted({r["day"] for r in rows}):
        sub = out.filter(pl.col("day") == d)
        v1 = [x for x in sub["t1_ret"].to_list() if x is not None]
        v2 = [x for x in sub["t2_ret"].to_list() if x is not None]
        f1 = f"{statistics.mean(v1)*100:+.2f}%" if v1 else "—"
        f2 = f"{statistics.mean(v2)*100:+.2f}%" if v2 else "—"
        w1 = f"{(sum(1 for x in v1 if x>0)/len(v1))*100:.0f}%" if v1 else "—"
        w2 = f"{(sum(1 for x in v2 if x>0)/len(v2))*100:.0f}%" if v2 else "—"
        print(f"{d:<12}{len(sub):>4}{f1:>9}{w1:>8}{f2:>9}{w2:>8}")
    if skipped:
        print(f"\n跳过 {len(skipped)} 条：{skipped[:5]}")
    print(f"\n明细已写入 {args.out}")


if __name__ == "__main__":
    main()
