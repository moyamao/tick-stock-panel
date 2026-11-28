"""判定准确性记分卡：评估「盘前判定」本身，而不是评估一个事后策略。

核心问题：
  1. 方向对不对：sentiment=正 的方向，事后是否真涨；sentiment=负 是否真跌？
  2. 新闻质量三要素有没有区分度：severity 高 / 已确认 / 影响面大的组，事后收益是否更大？
     门槛通过的组是否真的优于没通过的组？（验证"只有重要真实面大才下注"）
  3. 市场兑现度有没有区分度：已兑现方向事后收益是否低于未兑现方向？
     （验证"市场已体现的热点不跟"）
  4. 仓位分配有没有意义：给了高仓位的事后收益是否真的高于低仓位/不投入？

与 evaluate_premarket_eventlog.py 的区别：
  那个脚本回答"资金确认有没有用"；这个脚本回答"盘前判定准不准"。
  判定来自 morning-brief 落盘的 verdict 字段，只用 log_source=live + schema>=5。

口径：
  收益用 09:40 买入、T+N 收盘卖出、扣 0.2% 成本、减全市场等权（超额）。
  short 方向按 dir=-1 取负，表示回避判断正确时为正收益。
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / "tools"
sys.path.insert(0, str(TOOLS))
import evaluate_premarket_eventlog as pe  # noqa: E402

LOG_PATH = ROOT.parent / "morning-brief/out/event_log/directions.jsonl"
OUT_PATH = ROOT / "data/logs/verdict_accuracy.parquet"
WINDOWS = [1, 4, 20]


def _stat(vals) -> dict:
    x = np.array([v for v in vals if v is not None], dtype=float)
    if len(x) < 2:
        return {"n": len(x), "mean": None, "win": None, "t": None}
    se = x.std(ddof=1) / np.sqrt(len(x)) if x.std() > 0 else 0
    return {"n": len(x), "mean": float(x.mean()),
            "win": float((x > 0).mean()),
            "t": float(x.mean() / se) if se > 0 else 0.0}


def _fmt(label: str, s: dict, width: int = 9) -> str | None:
    """一行统计结果; 样本 0 条返回 None (整行不打)。

    1 条样本时 _stat 的 mean/win/t 都是 None, 直接格式化会抛 TypeError ——
    分档越细越容易踩到 (三个市场兑现度 × 三个窗口), 所以这里必须判空。
    """
    if not s["n"]:
        return None
    if s["mean"] is None:
        return f"{label:<{width}} n={s['n']:>3} 样本不足, 不计统计量"
    return (f"{label:<{width}} n={s['n']:>3} 均值 {s['mean']:+.3f}% "
            f"胜率 {s['win']*100:>4.0f}% t={s['t']:+.2f}")


def main() -> int:
    rows = [json.loads(line) for line in LOG_PATH.read_text(encoding="utf-8").splitlines() if line.strip()]
    rows = [r for r in rows if r.get("log_source") == "live" and (r.get("verdict") or {}).get("version")]
    if not rows:
        print("[info] 没有带事前判定的 live 样本。先让 morning-brief(schema v5) 正常跑几天。")
        return 0

    targets = [datetime.strptime(str(r["target_trade_date"]), "%Y-%m-%d").date() for r in rows]
    px = pe.load_daily((min(targets) - timedelta(days=10)).isoformat(),
                       (max(targets) + timedelta(days=40)).isoformat())
    dates, close_map, ratio_map, amt5_map, mkt_c = pe.build_maps(px)

    recs, m1_cache = [], {}
    for r in rows:
        pos = next((i for i, d in enumerate(dates) if str(d) >= str(r["target_trade_date"])), None)
        if pos is None or pos < 1:
            continue
        t0 = dates[pos]
        day = str(t0)
        if day not in m1_cache:
            m1_cache[day] = pe.ff.load_minute(day)
        m1 = m1_cache[day]
        if m1 is None:
            continue
        early = m1.filter((pl.col("hm") >= pe.ff.M1_START) & (pl.col("hm") <= pe.ff.M1_END))
        if early.height == 0:
            continue

        short = r.get("shortlist_symbols") or []
        sig, buy_px, _ = pe.build_signals(short, early, t0, dates[pos - 1],
                                          ratio_map, close_map, amt5_map)
        buyable = [s for s in short if s in sig and sig[s]["buyable"]]
        if len(buyable) < 3:
            continue

        v = r["verdict"]
        g = v.get("quality_gate") or {}
        pi = (r.get("priced_in") or (v.get("priced_in") or {}))
        rec = {
            "run_id": r.get("run_id"), "name": r.get("name"), "side": r.get("side"),
            "sentiment": v.get("sentiment"), "severity": v.get("severity"),
            "impact": v.get("impact"), "scope": v.get("scope"), "horizon": v.get("horizon"),
            "fact": v.get("fact"), "novelty": v.get("novelty"),
            "gate_pass": g.get("pass"),
            "priced_level": pi.get("level"),
            "action": v.get("action"), "position": v.get("position_scaled") or 0.0,
            "dir": r.get("dir", 1), "t0": str(t0),
        }
        for w in WINDOWS:
            rec[f"ret{w}"] = pe.portfolio_ret(buyable, buy_px, close_map, mkt_c,
                                              pos, dates, w, r.get("dir", 1))
        recs.append(rec)

    if not recs:
        print("[info] 样本存在但分钟/日线前瞻不足，无法评估。")
        return 0

    df = pl.DataFrame(recs)
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(str(OUT_PATH))
    print(f"[info] 带判定的可评估方向 {df.height} -> {OUT_PATH}")

    lines = []
    def log(s=""):
        print(s)
        lines.append(s)

    log("\n========== 判定准确性记分卡（超额收益，已扣成本） ==========")
    for w in WINDOWS:
        log(f"\n--- T+{w} ---")
        # 1. 方向对不对
        for sent in ("正", "负"):
            sub = [r[f"ret{w}"] for r in recs if r["sentiment"] == sent]
            line = _fmt(f"sentiment={sent}:", _stat(sub), 13)
            if line:
                log(f"  {line}")

        # 2. 新闻重要性 severity 区分度
        #    只统计带 severity 的记录: schema v4 的老样本没有这个字段, 混进来会让
        #    「低档」被历史样本填满, 看起来像"低重要性也能赚"。
        log("  severity 重要性分档：")
        for label, lo, hi in (("低 <60", 0, 60), ("中 60-75", 60, 75), ("高 >=75", 75, 101)):
            sub = [r[f"ret{w}"] for r in recs if r["severity"] is not None and lo <= r["severity"] < hi]
            line = _fmt(label, _stat(sub))
            if line:
                log(f"    {line}")

        # 3. 新闻质量门槛（验证"只有重要真实面大才下注"）
        log("  新闻质量门槛：")
        for label, key in (("通过 gate=✓", True), ("未过 gate=✗", False)):
            sub = [r[f"ret{w}"] for r in recs if r["gate_pass"] is key]
            line = _fmt(label, _stat(sub), 11)
            if line:
                log(f"    {line}")

        # 4. 市场兑现度（验证"已体现的热点不跟"）
        #    level 还有「未知」一档 (上游无法判定), 不能静默丢掉 —— 否则读者会以为
        #    样本全部分进了三档, 实际有记录整个消失。
        log("  市场兑现度：")
        for label in ("未兑现", "兑现中", "已兑现", "未知"):
            sub = [r[f"ret{w}"] for r in recs if r["priced_level"] == label]
            line = _fmt(label, _stat(sub), 8)
            if line:
                log(f"    {line}")

        # 5. 影响量级区分度（保留）
        log("  impact 分档：")
        for label, lo, hi in (("低 <40", 0, 40), ("中 40-60", 40, 60), ("高 >=60", 60, 101)):
            sub = [r[f"ret{w}"] for r in recs if r["impact"] is not None and lo <= r["impact"] < hi]
            line = _fmt(label, _stat(sub))
            if line:
                log(f"    {line}")

        # 6. 仓位分配单调性
        log("  仓位分档：")
        for label, lo, hi in (("不投入 0", 0, 0.001), ("试仓 <0.15", 0.001, 0.15),
                              ("交易 >=0.15", 0.15, 1.01)):
            sub = [r[f"ret{w}"] for r in recs if lo <= r["position"] < hi]
            line = _fmt(label, _stat(sub), 12)
            if line:
                log(f"    {line}")

    log("\n判据：")
    log("  - sentiment 正负方向相反且有显著差；severity/impact/仓位分档收益单调递增；")
    log("  - 新闻质量门槛通过的组显著优于未过组（否则三要素门槛设错）；")
    log("  - 兑现度 未兑现 > 已兑现（否则兑现度折扣设反）。三条都满足才说明事前判定有效。")
    log("样本门槛：至少 20 个方向、覆盖 3 个交易日，否则只验证管线不下结论。")

    (OUT_PATH.with_suffix(".txt")).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
