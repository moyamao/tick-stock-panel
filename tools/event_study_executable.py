"""事件研究可交易性检验：买入时点敏感性 + 隔夜跳空拆解。

现有 event_study_probe.py 假设在事件日 T 收盘买入，但多数事件（印花税、
政治局会议、财报）在盘中或盘后公布，T 日收盘往往已经涨停/price-in，
实际买不到。本脚本对比三种可执行口径：

- close_T : T 日收盘买（最乐观，原口径，可能买不到）
- open_T1 : T+1 开盘买（第一个真正可执行的点）—— 主结论口径
- close_T1: T+1 收盘买（更保守）

并把 T 收盘 -> T+1 开盘 的隔夜跳空单独拆出，判断事件效应是否已被跳空消化。

价格均用前复权（enriched 的 open/close 已是前复权），超额 = 概念等权组合
收益 - 全市场等权收益，按 dir 校正方向。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
import event_study_probe as m

ROOT = Path(__file__).resolve().parents[1]
WINDOWS = [1, 3, 5, 10, 20]


def main():
    events = json.loads((ROOT / "data/logs/event_list.json").read_text())
    concepts, industries = m.concept_maps()

    # 加载前复权 open/close
    files = sorted(m.ENRICHED.glob("date=*/part.parquet"))
    files = [f for f in files if f.parent.name[5:] >= "2014-12-01"]
    px = pl.concat([pl.read_parquet(str(f), columns=["symbol", "date", "open", "close"])
                    for f in files]).sort(["symbol", "date"])
    dates = np.array(sorted(px["date"].unique().to_list()))

    # 每只股票 {date: (open, close)}
    pxmap: dict = {}
    for sym, grp in px.group_by("symbol"):
        pxmap[sym[0]] = {d: (o, c) for d, o, c in
                         grp.select("date", "open", "close").iter_rows()}
    # 全市场每日等权 open/close（基准，用同样的时点口径）
    mkt = px.group_by("date").agg(
        pl.col("open").mean().alias("mo"), pl.col("close").mean().alias("mc")
    )
    mkt_o = dict(mkt.select("date", "mo").iter_rows())
    mkt_c = dict(mkt.select("date", "mc").iter_rows())

    rows = []
    for ev in events:
        pos = next((i for i, d in enumerate(dates) if str(d) >= ev["date"]), None)
        if pos is None or pos + max(WINDOWS) + 2 >= len(dates):
            continue
        syms: set = set()
        for name in ev["concepts"]:
            syms |= (concepts.get(name) or industries.get(name) or set())
        # T 日存在的成分
        t0 = dates[pos]
        valid = [s for s in syms if t0 in pxmap.get(s, {})]
        if len(valid) < 5:
            continue

        def combo(d, field):
            vals = [pxmap[s][d][field] for s in valid if d in pxmap[s]]
            return float(np.mean(vals)) if vals else None

        rec = {"event": ev["name"], "conf": ev.get("conf", "medium"),
               "dir": ev["dir"], "n": len(valid)}

        # 隔夜跳空：T 收盘 -> T+1 开盘（方向校正）
        t1 = dates[pos + 1]
        c0, o1 = combo(t0, 1), combo(t1, 0)
        mc0, mo1 = mkt_c.get(t0), mkt_o.get(t1)
        if c0 and o1 and mc0 and mo1:
            rec["gap"] = ((o1 / c0 - 1) - (mo1 / mc0 - 1)) * ev["dir"] * 100
        else:
            rec["gap"] = None

        for w in WINDOWS:
            dw = dates[pos + w]
            for tag, (buy_d, buy_f) in {
                "ct": (t0, 1),      # T 收盘买
                "ot1": (t1, 0),     # T+1 开盘买
                "ct1": (t1, 1),     # T+1 收盘买
            }.items():
                pb, pe = combo(buy_d, buy_f), combo(dw, 1)
                mb, me = (mkt_c if buy_f == 1 else mkt_o).get(buy_d), mkt_c.get(dw)
                if pb and pe and mb and me:
                    rec[f"{tag}{w}"] = ((pe / pb - 1) - (me / mb - 1)) * ev["dir"] * 100
                else:
                    rec[f"{tag}{w}"] = None
        rows.append(rec)

    df = pl.DataFrame(rows)
    out = ROOT / "data/logs/event_study_executable.parquet"
    df.write_parquet(str(out))
    print(f"[info] 有效事件 {df.height}, 保存 {out}")

    def stat(label, sub, col):
        v = sub[col].drop_nulls().to_numpy()
        if len(v) < 2:
            return f"{label:<22} n={len(v)} 样本不足"
        t = v.mean() / (v.std(ddof=1) / np.sqrt(len(v))) if v.std() > 0 else 0
        return (f"{label:<22} n={len(v):>3} 均值 {v.mean():+.3f}% 中位 {np.median(v):+.3f}% "
                f"胜率 {(v>0).mean()*100:>4.0f}% t={t:+.2f}")

    hi = df.filter(pl.col("conf") == "high")
    for name, sub in [("高信心", hi), ("全部", df)]:
        print(f"\n========== {name}：三种买入时点 T+5 超额 ==========")
        for tag, desc in [("ct", "T收盘买(原口径)"), ("ot1", "T+1开盘买(可执行)"),
                          ("ct1", "T+1收盘买(保守)")]:
            for w in [5, 20]:
                print("  " + stat(f"{desc} T+{w}", sub, f"{tag}{w}"))
        print("  " + stat("隔夜跳空 T->T+1开", sub, "gap"))

    print("\n========== 可执行口径(ot1)分窗口 ==========")
    for w in WINDOWS:
        print("  " + stat(f"高信心 ot1 T+{w}", hi, f"ot1{w}"))

    print("\n========== 收益衰减：ot1 vs ct 差额(T+5) ==========")
    x = hi.with_columns((pl.col("ot15") - pl.col("ct5")).alias("loss"))
    print("  " + stat("开盘买相对收盘买损失", x, "loss"))


if __name__ == "__main__":
    main()
