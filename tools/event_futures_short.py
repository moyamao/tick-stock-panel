"""利空事件 → 真实股指期货空单回测（替换此前"个股收益取反"的假设）。

为什么不用新浪 IF0/IC0/IH0 主力连续直接相除：
  主力连续在换月日会跳空，T 到 T+N 相除会把换月价差算成收益。
  这里逐日取中金所官方行情里当日成交量最大的合约（主力），用该合约
  "今收盘/前结算 - 1" 算当日收益，再按日累乘，完全避开换月跳空。

做空口径：
  - 名义本金口径：做空 100 万名义市值的 IF/IC/IH，收益 = -(期指累计收益)。
    这是 1 倍杠杆，最直观。
  - 保证金口径：股指期货保证金约 12%，100 万保证金可开约 8 倍名义，
    收益 = -8 × 期指累计收益。给出但明确标注高杠杆风险。
  - 成本：股指期货双边（开+平+冲击）按 0.05% 算，低于股票的 0.2%。

产物：data/logs/event_futures_short.parquet / .txt
       data/cache/cffex_daily.parquet（中金所逐日主力行情缓存）
"""
from __future__ import annotations

import argparse
import io
import json
import re
import sys
import time
import urllib.request
import csv
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / "tools"
sys.path.insert(0, str(TOOLS))
import event_shortlist_backtest as eb  # noqa: E402

EVENT_PATH = ROOT / "data/logs/event_list.json"
CACHE = ROOT / "data/cache/cffex_daily.parquet"
OUT = ROOT / "data/logs/event_futures_short.parquet"
TXT = ROOT / "data/logs/event_futures_short.txt"
CFFEX_URL = "http://www.cffex.com.cn/fzjy/mrhq/{ym}/{dd}/{ymd}_1.csv"
PRODUCTS = ("IF", "IC", "IH")
COST_FUT = 0.05      # 期指双边成本，百分点
WINDOWS = [1, 4, 20]
LEV = 8.0            # 保证金口径杠杆（约12%保证金）


def fetch_day(day: date) -> dict:
    """取某一交易日 IF/IC/IH 主力合约（成交量最大）的收盘与前结算。"""
    ymd = day.strftime("%Y%m%d")
    url = CFFEX_URL.format(ym=ymd[:6], dd=ymd[6:], ymd=ymd)
    req = urllib.request.Request(url, headers={
        "User-Agent": "Mozilla/5.0", "Referer": "http://www.cffex.com.cn/"})
    raw = urllib.request.urlopen(req, timeout=20).read().decode("gbk")
    rows = list(csv.reader(io.StringIO(raw)))
    if not rows or rows[0][0].strip() != "合约代码":
        raise RuntimeError(f"{ymd} 中金所返回格式异常")
    best = {p: None for p in PRODUCTS}
    for r in rows[1:]:
        if len(r) < 11:
            continue
        code = r[0].strip()
        if "-" in code:            # 股指期权
            continue
        m = re.match(r"^(IF|IC|IH)\d{4}$", code)
        if not m:
            continue
        p = m.group(1)
        try:
            vol = float(r[4]); close = float(r[8]); presettle = float(r[10])
        except ValueError:
            continue
        if presettle <= 0 or close <= 0:
            continue
        if best[p] is None or vol > best[p]["vol"]:
            best[p] = {"date": day, "product": p, "symbol": code, "vol": vol,
                       "close": close, "pre_settle": presettle}
    return {p: v for p, v in best.items() if v}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--refresh", action="store_true", help="强制重取中金所缓存")
    args = ap.parse_args()

    events = json.loads(EVENT_PATH.read_text())
    events = [e for e in events if e.get("conf") == "high" and e.get("dir") == -1]

    px = eb.load_px()
    dates = sorted(px["date"].unique().to_list())

    valid = []
    needed: set[date] = set()
    for ev in events:
        try:
            ev_d = date.fromisoformat(ev["date"])
        except Exception:
            continue
        pos = next((i for i, d in enumerate(dates) if d >= ev_d), None)
        if pos is None or pos + max(WINDOWS) + 1 >= len(dates):
            continue
        valid.append((ev, pos))
        for k in range(0, max(WINDOWS) + 1):
            needed.add(dates[pos + k])

    cache = pl.read_parquet(CACHE) if CACHE.exists() and not args.refresh else pl.DataFrame()
    have = set(cache["date"].to_list()) if cache.height else set()
    todo = sorted(needed - have)
    print(f"[info] 利空事件 {len(valid)} 个，需取交易日 {len(needed)} 个，缓存 {len(have)}，待取 {len(todo)}")
    new_rows = []
    for i, d in enumerate(todo):
        for attempt in range(3):
            try:
                got = fetch_day(d)
                new_rows.extend(got.values())
                break
            except Exception as exc:
                if attempt == 2:
                    print(f"[warn] {d} 取数失败: {exc}")
                else:
                    time.sleep(1.0 * (attempt + 1))
        if (i + 1) % 50 == 0:
            print(f"  ... {i+1}/{len(todo)}")
        time.sleep(0.15)
    if new_rows:
        CACHE.parent.mkdir(parents=True, exist_ok=True)
        all_rows = (cache.to_dicts() if cache.height else []) + new_rows
        pl.DataFrame(all_rows).unique(subset=["date", "product"]).sort(["date", "product"])\
          .write_parquet(str(CACHE))
        print(f"[info] 缓存已更新 {CACHE}，累计 {len(all_rows)} 行")

    fut = pl.read_parquet(CACHE)
    fut = fut.with_columns(
        ((pl.col("close") / pl.col("pre_settle") - 1) * 100).alias("ret")
    )
    ret_map = {}
    for (p,), g in fut.group_by("product"):
        ret_map[p] = dict(g.select("date", "ret").iter_rows())

    lines = []
    def log(s=""):
        print(s)
        lines.append(s)

    log(f"利空事件真实股指期货空单回测，事件 {len(valid)} 个，区间 "
        f"{dates[valid[0][1]]} ~ {dates[valid[-1][1]]}")
    log(f"口径：逐日主力合约(成交量最大) 今收盘/前结算 算日收益并累乘；"
        f"做空取负；期指成本 {COST_FUT}%/边；名义本金100万，1倍杠杆")
    log("")
    log(f"{'事件日期':<12}{'事件':<28}  " +
        "  ".join(f"{p} T+{w}" for p in PRODUCTS for w in (1, 4, 20)))

    detail = []
    for ev, pos in valid:
        t0 = dates[pos]
        row = {"t0": str(t0), "date": ev["date"], "event": ev.get("name"),
               "dir": -1, "conf": ev.get("conf")}
        cells = []
        for p in PRODUCTS:
            rm = ret_map.get(p, {})
            for w in WINDOWS:
                rets = [rm.get(dates[pos + k]) for k in range(1, w + 1)]
                if any(r is None for r in rets):
                    val = None
                else:
                    cum = float(np.prod([1 + r / 100 for r in rets]) - 1) * 100
                    val = -cum - COST_FUT       # 做空取负
                row[f"{p}_{w}"] = val
                cells.append(f"{val:+7.2f}" if val is not None else "     —")
        detail.append(row)
        log(f"{str(t0):<12}{str(ev.get('name'))[:26]:<28}  " + "  ".join(cells))

    df = pl.DataFrame(detail)
    log("")
    for w in WINDOWS:
        log(f"========== T+{w} 做空期指收益汇总（名义本金100万，1倍杠杆） ==========")
        for p in PRODUCTS:
            v = np.array([x for x in df[f"{p}_{w}"].to_list() if x is not None])
            if len(v) < 2:
                continue
            t = v.mean() / (v.std(ddof=1) / np.sqrt(len(v))) if v.std() > 0 else 0
            log(f"  {p:<3} n={len(v):>2} 均值 {v.mean():+.3f}% 中位 {np.median(v):+.3f}% "
                f"胜率 {(v>0).mean()*100:>4.0f}% t={t:+.2f}")

    # 与原"个股取反"对照
    try:
        old = pl.read_parquet(ROOT / "data/logs/event_futures_short.parquet")
    except Exception:
        old = None

    log("\n========== 与原假设对照（做空受损个股取反） ==========")
    try:
        src = pl.read_parquet(ROOT / "data/logs/event_shortlist.parquet")\
                .filter((pl.col("conf") == "high") & (pl.col("dir") == -1))
        for w in WINDOWS:
            sm = [x for x in src[f"lg5_all{w}"].to_list() if x is not None]
            op = [x for x in df[f"IF_{w}"].to_list() if x is not None]
            if sm and op:
                log(f"  T+{w}: 个股取反(偏大盘top5) {np.mean(sm):+.3f}% (n{len(sm)}) vs "
                    f"真实IF空单 {np.mean(op):+.3f}% (n{len(op)})")
    except Exception as e:
        log(f"  [warn] 对照数据不可用: {e}")

    OUT.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(str(OUT))
    TXT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[info] {OUT} / {TXT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
