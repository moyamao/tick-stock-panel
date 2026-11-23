"""事件研究探针：重大事件 -> 受影响概念/行业 的超额收益。

数据：项目内 kline_daily_enriched（前复权）+ 同花顺概念/行业成分表。
事件清单：data/logs/event_list.json（人工整理，标注 conf 信心等级）。

设计要点（避免前视/幸存者偏差）：
- 概念成分用的是【当前截面】，回测历史事件存在成分后视偏差，需披露。
- 事件日 T 若非交易日，取 T 之后第一个交易日。
- 主结果用 T+1..T+N 的收益（不赚事件当日，避免消息当天已 price-in）。
- 同时输出事件当日 T 的效应，用于判断消息是否已被提前消化。
- 超额 = 概念组合等权收益 - 全市场等权收益；按 dir 校正方向后，
  正值代表"事件对该题材的影响方向判断正确且可交易"。

用法：
  python tools/event_study_probe.py --out data/logs/event_study.parquet
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
ENRICHED = ROOT / "data" / "kline_daily_enriched"
GN_PATH = ROOT / "data" / "ext_data" / "ext_gn_ths" / "part.parquet"
HY_PATH = ROOT / "data" / "ext_data" / "ext_hy_ths" / "part.parquet"
EVENT_PATH = ROOT / "data" / "logs" / "event_list.json"
WINDOWS = [1, 3, 5, 10, 20]


def concept_maps():
    gn = pl.read_parquet(str(GN_PATH))
    concepts: dict[str, set[str]] = {}
    for row in gn.iter_rows(named=True):
        sym = row["symbol"]
        raw = str(row["所属概念"] or "").replace("；", ";")
        for p in raw.split(";"):
            p = p.strip()
            if p:
                concepts.setdefault(p, set()).add(sym)
    hy = pl.read_parquet(str(HY_PATH))
    industries: dict[str, set[str]] = {}
    for row in hy.iter_rows(named=True):
        sym = row["symbol"]
        raw = str(row["所属同花顺行业"] or "")
        industries.setdefault(raw, set()).add(sym)
        lv1 = raw.split("-")[0]
        industries.setdefault(lv1, set()).add(sym)
    return concepts, industries


def load_returns(start: str) -> pl.DataFrame:
    """加载 start 之后的所有日线，算个股日收益（前复权 close）。"""
    files = sorted(ENRICHED.glob("date=*/part.parquet"))
    files = [f for f in files if f.parent.name[5:] >= start]
    frames = []
    for f in files:
        d = pl.read_parquet(str(f), columns=["symbol", "date", "close"])
        frames.append(d)
    px = pl.concat(frames).sort(["symbol", "date"])
    px = px.with_columns(
        (pl.col("close") / pl.col("close").shift(1).over("symbol") - 1).alias("ret")
    ).filter(pl.col("ret").is_finite() & (pl.col("ret").abs() < 0.5))
    return px


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2014-12-01")
    ap.add_argument("--out", default="data/logs/event_study.parquet")
    args = ap.parse_args()

    events = json.loads(EVENT_PATH.read_text())
    concepts, industries = concept_maps()
    px = load_returns(args.start)
    dates = np.array(sorted(px["date"].unique().to_list()))
    date_pos = {str(d): i for i, d in enumerate(dates)}

    # 全市场每日等权收益（基准）
    mkt = px.group_by("date").agg(pl.col("ret").mean().alias("mkt_ret"))
    mkt_map = dict(mkt.select("date", "mkt_ret").iter_rows())

    # 每只股票的收益序列，用 dict 加速
    ret_by_sym: dict[str, dict] = {}
    for sym, grp in px.group_by("symbol"):
        ret_by_sym[sym[0]] = dict(grp.select("date", "ret").iter_rows())

    rows = []
    for ev in events:
        # 事件日 T = 事件日后第一个交易日
        pos = None
        for i, d in enumerate(dates):
            if str(d) >= ev["date"]:
                pos = i
                break
        if pos is None or pos + max(WINDOWS) >= len(dates):
            continue
        t_date = dates[pos]  # date 对象，与 ret_by_sym 的 key 类型一致

        # 组合成分：所有映射概念/行业的并集
        syms: set[str] = set()
        hit_names = []
        for name in ev["concepts"]:
            pool = concepts.get(name) or industries.get(name)
            if pool:
                syms |= pool
                hit_names.append(name)
        if len(syms) < 5:
            print(f"[warn] {ev['name']}: 成分仅 {len(syms)} 只，跳过")
            continue

        # 成分股在 T 日的存在性（剔除当时未上市的）
        valid = [s for s in syms if t_date in ret_by_sym.get(s, {})]
        if len(valid) < 5:
            continue

        # 事件当日组合收益（date 对象作 key）
        day_rs = [ret_by_sym[s][t_date] for s in valid if t_date in ret_by_sym[s]]
        ret_day = float(np.mean(day_rs)) - float(mkt_map.get(dates[pos], 0) or 0)

        rec = {
            "event": ev["name"], "date": ev["date"], "tdir": str(t_date),
            "dir": ev["dir"], "conf": ev.get("conf", "medium"),
            "n_syms": len(valid), "concepts": ",".join(hit_names),
            "ret_day": ret_day * ev["dir"] * 100,
        }
        for w in WINDOWS:
            # T+1..T+w 累计收益（复利）
            cr = 1.0
            cm = 1.0
            ok = True
            for k in range(1, w + 1):
                d = dates[pos + k]
                rs = [ret_by_sym[s][d] for s in valid if d in ret_by_sym[s]]
                if not rs:
                    ok = False
                    break
                cr *= 1 + float(np.mean(rs))
                cm *= 1 + float(mkt_map.get(d, 0) or 0)
            rec[f"exc{w}"] = ((cr - cm) * ev["dir"] * 100) if ok else None
            rec[f"abs{w}"] = ((cr - 1) * 100) if ok else None
        rows.append(rec)

    df = pl.DataFrame(rows)
    out = ROOT / args.out
    out.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(str(out))
    print(f"[info] 事件 {len(events)} 条 -> 有效 {df.height} 条, 保存 {out}")

    # 汇总
    print("\n========== 事件后超额收益（按方向校正，正值=影响方向正确）==========")
    for conf in ["high", "medium", "all"]:
        sub = df if conf == "all" else df.filter(pl.col("conf") == conf)
        if sub.height == 0:
            continue
        print(f"\n--- conf={conf} n={sub.height} ---")
        for w in WINDOWS:
            s = sub[f"exc{w}"].drop_nulls()
            if len(s) == 0:
                continue
            print(f"  T+{w:>2}: 均值 {s.mean():+.3f}%  中位 {s.median():+.3f}%  "
                  f"胜率 {(s>0).mean()*100:.0f}%  n={len(s)}")
    print("\n========== 事件当日效应（price-in 检查）==========")
    for conf in ["high", "medium"]:
        sub = df.filter(pl.col("conf") == conf)
        s = (sub["ret_day"] * sub["dir"]).drop_nulls()
        print(f"  conf={conf}: 当日超额(方向校正) 均值 {s.mean():+.3f}%  "
              f"中位 {s.median():+.3f}%  胜率 {(s>0).mean()*100:.0f}%")

    print("\n========== 逐事件明细 (T+5 超额, 方向校正) ==========")
    for r in sorted(df.iter_rows(named=True), key=lambda x: (x["date"], x["event"])):
        v = r["exc5"]
        print(f"  {r['date']} {r['event'][:22]:<22} {r['dir']:+d} "
              f"n={r['n_syms']:<4} T+5 {v:+.2f}%" if v is not None else "")


if __name__ == "__main__":
    main()
