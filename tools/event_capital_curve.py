"""事件策略资金曲线：100 万本金，偏大盘 top5，分别持有 T+1 / T+4。

口径：
- 与 event_shortlist_backtest 选股完全一致：T-1 快照概念亲和度 62% + 偏大盘打分 38%，top5
- T 日 09:40 按复权投影价买入，T+N 前复权收盘卖出
- 实际组合收益（不是超额），双边成本 0.2% 从收益中扣除
- 串行复利：信号出现且空仓时满仓买入；持仓未到期则跳过该信号（资金占用）
- 四套方向口径：
  all   = 按事件 dir 校正（dir=-1 取反，等价于做空这 5 只受损个股，A 股不易执行）
  long  = 只做 dir=+1 的利好事件（完全可执行）
  hedge = 利好照做多；利空不做空个股，改为做空全市场等权（近似股指期货空单）
  fut   = 利好照做多；利空改为真实 IF 股指期货空单（中金所官方行情，名义本金口径）

产物：data/logs/event_capital_curve.txt / .parquet
"""
from __future__ import annotations

import json
import math
import sys
from datetime import date
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / "tools"
sys.path.insert(0, str(TOOLS))
import event_study_fundflow as ff  # noqa: E402
import event_study_probe as m  # noqa: E402
import evaluate_premarket_eventlog as pe  # noqa: E402
import event_shortlist_backtest as eb  # noqa: E402

EVENT_PATH = ROOT / "data/logs/event_list.json"
FUT_PATH = ROOT / "data/logs/event_futures_short.parquet"
OUT = ROOT / "data/logs/event_capital_curve.parquet"
TXT = ROOT / "data/logs/event_capital_curve.txt"
CAPITAL = 1_000_000.0
COST = 0.2
WINDOWS = [1, 4]


def main() -> int:
    events = json.loads(EVENT_PATH.read_text())
    events = [e for e in events if e.get("conf") == "high"]
    concept_to_syms, industry_to_syms = m.concept_maps()
    all_syms = set().union(*concept_to_syms.values()) if concept_to_syms else set()
    idf = {c: math.log((len(all_syms) + 1) / (len(s) + 1))
           for c, s in concept_to_syms.items()}

    px = eb.load_px()
    elig = eb.add_factors(px)
    dates, close_map, ratio_map, amt5_map, mkt_c = eb.build_maps(px)

    valid = []
    needed = set()
    for ev in events:
        try:
            ev_d = date.fromisoformat(ev["date"])
        except Exception:
            continue
        pos = next((i for i, d in enumerate(dates) if d >= ev_d), None)
        if pos is None or pos < 2 or pos + max(WINDOWS) + 2 >= len(dates):
            continue
        prev_d = dates[pos - 1]
        needed.add(prev_d)
        valid.append((ev, pos, prev_d))
    snaps = {d[0]: g for d, g in elig.filter(pl.col("date").is_in(list(needed))).group_by("date")}

    def pick(ev: dict, prev_d: date) -> list[str]:
        snap = snaps.get(prev_d)
        if snap is None:
            return []
        aff: dict[str, float] = {}
        for i, c in enumerate(ev.get("concepts") or []):
            w = max(0.45, 1.0 - 0.15 * i) * min(idf.get(c, 2.0), 5.0)
            for s in concept_to_syms.get(c, set()):
                aff[s] = aff.get(s, 0.0) + w
            for s in industry_to_syms.get(c, set()):
                aff[s] = aff.get(s, 0.0) + 3.0
        syms = set(aff)
        df = snap.filter(pl.col("symbol").is_in(list(syms)))
        if df.height < 5:
            return []
        df = df.with_columns(pl.Series("affinity", [aff.get(s, 0.0) for s in df["symbol"]]))
        a_max = float(df["affinity"].max()) or 1.0
        f_max = float(df["factor_large"].max()) or 1.0
        df = df.with_columns(
            (100 * (0.62 * pl.col("affinity") / a_max
                    + 0.38 * pl.col("factor_large") / f_max)).alias("rank_score")
        ).sort("rank_score", descending=True)
        return df["symbol"].to_list()[:5]

    recs = []
    m1_cache = {}
    for ev, pos, prev_d in valid:
        t0 = dates[pos]
        day = str(t0)
        if day not in m1_cache:
            m1_cache[day] = ff.load_minute(day)
        m1 = m1_cache[day]
        if m1 is None:
            continue
        early = m1.filter((pl.col("hm") >= "09:31") & (pl.col("hm") <= "09:40"))
        if early.height == 0:
            continue
        sel = pick(ev, prev_d)
        if len(sel) < 3:
            continue
        sig, buy_px, _ = pe.build_signals(
            sel, early, t0, prev_d, ratio_map, close_map, amt5_map
        )
        buyable = [s for s in sel if s in sig and sig[s]["buyable"]]
        if len(buyable) < 3:
            continue
        rec = {"t0": str(t0), "date": ev.get("date"), "event": ev.get("name"),
               "dir": ev.get("dir", 1), "conf": ev.get("conf"),
               "n": len(buyable), "symbols": ",".join(buyable)}
        for w in WINDOWS:
            dw = dates[pos + w]
            rs = [close_map[s][dw] / buy_px[s] - 1 for s in buyable
                  if s in buy_px and dw in close_map[s]]
            if not rs:
                continue
            raw = float(np.mean(rs)) * 100
            mkt = (mkt_c[dw] / mkt_c[t0] - 1) * 100
            rec[f"raw{w}"] = raw
            rec[f"abs_all{w}"] = raw * ev.get("dir", 1) - COST
            rec[f"abs_long{w}"] = raw - COST
            rec[f"abs_hedge{w}"] = (raw if ev.get("dir", 1) == 1 else -mkt) - COST
            rec[f"exc_all{w}"] = (raw - mkt) * ev.get("dir", 1) - COST
            rec[f"exc_long{w}"] = raw - mkt - COST
        recs.append(rec)
        if len(m1_cache) > 40:
            m1_cache.clear()

    df = pl.DataFrame(recs).sort("t0")
    if df.height == 0:
        print("[error] 无可用事件")
        return 2

    # 真实 IF 期指空单收益（按事件原始日期对齐）：利好照做多，利空用真实期指空单
    fut_map = {}
    if FUT_PATH.exists():
        for r in pl.read_parquet(FUT_PATH).iter_rows(named=True):
            fut_map[str(r["date"])] = r
    for w in WINDOWS:
        vals = []
        for d, direction, raw in zip(df["date"].to_list(), df["dir"].to_list(),
                                     df[f"raw{w}"].to_list()):
            if direction == 1:
                vals.append(raw - COST)
            else:
                f = fut_map.get(str(d))
                vals.append(f.get(f"IF_{w}") if f else None)
        df = df.with_columns(pl.Series(f"abs_fut{w}", vals, dtype=pl.Float64))

    lines = []
    def log(s=""):
        print(s)
        lines.append(s)

    log(f"[info] 可评估事件 {df.height}，区间 {df['t0'][0]} ~ {df['t0'][-1]}")
    log(f"本金 {CAPITAL:,.0f} 元，双边成本 {COST}%，满仓串行（持仓未到期跳过新信号）")
    log("")
    log("模式        持有   口径   交易数  跳过数   期末资金        总收益率     年化")
    rows = []
    for mode in ("all", "long", "hedge", "fut"):
        for w in WINDOWS:
            col = f"abs_{mode}{w}"
            sub = df.filter(pl.col(col).is_not_null())
            if mode == "long":
                sub = sub.filter(pl.col("dir") == 1)
            capital = CAPITAL
            busy_until = -1
            first_pos = None
            trades, skipped = 0, 0
            for r in sub.iter_rows(named=True):
                pos = next((i for i, d in enumerate(dates) if str(d) >= r["t0"]), None)
                if pos is None:
                    continue
                if pos <= busy_until:
                    skipped += 1
                    continue
                if first_pos is None:
                    first_pos = pos
                ret = r[col]
                capital *= (1 + ret / 100)
                busy_until = pos + w
                trades += 1
                rows.append({"mode": mode, "window": w, "t0": r["t0"],
                             "event": r["event"], "ret": ret, "capital": capital})
            years = ((dates[busy_until] - dates[first_pos]).days / 365.25
                     if trades and first_pos is not None else 1)
            ann = (capital / CAPITAL) ** (1 / years) - 1 if trades and years > 0 else 0
            log(f"{mode:<10} T+{w:<3}  绝对   {trades:>4}   {skipped:>4}   "
                f"{capital:>14,.0f}  {(capital/CAPITAL-1)*100:>+9.2f}%  {ann*100:>+7.2f}%")
            # 超额口径复利对照（hedge 的混合口径没有干净的超额定义，跳过）
            if mode in ("all", "long"):
                ecol = f"exc_{mode}{w}"
                esub = df.filter(pl.col(ecol).is_not_null())
                if mode == "long":
                    esub = esub.filter(pl.col("dir") == 1)
                ec, eb_until, et, es = CAPITAL, -1, 0, 0
                efirst = None
                for r in esub.iter_rows(named=True):
                    pos = next((i for i, d in enumerate(dates) if str(d) >= r["t0"]), None)
                    if pos is None:
                        continue
                    if pos <= eb_until:
                        es += 1
                        continue
                    if efirst is None:
                        efirst = pos
                    ec *= (1 + r[ecol] / 100)
                    eb_until = pos + w
                    et += 1
                eyears = ((dates[eb_until] - dates[efirst]).days / 365.25
                          if et and efirst is not None else 1)
                eann = (ec / CAPITAL) ** (1 / eyears) - 1 if et and eyears > 0 else 0
                log(f"{'':<10} {'':<5}  超额   {et:>4}   {es:>4}   "
                    f"{ec:>14,.0f}  {(ec/CAPITAL-1)*100:>+9.2f}%  {eann*100:>+7.2f}%")

    log("\n========== 每笔明细（绝对收益，扣成本） ==========")
    log("日期        事件                                   dir   T+1收益    T+4收益")
    for r in df.iter_rows(named=True):
        log(f"{r['t0']}  {str(r['event'])[:36]:<36}  {r['dir']:>+2}  "
            f"{r.get('abs_all1', float('nan')):>+8.2f}%  {r.get('abs_all4', float('nan')):>+8.2f}%")

    OUT.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(str(OUT))
    TXT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[info] 明细 {OUT} / {TXT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
