"""新D模拟盘 · 长周期验证（3/6/12/24个月 + 滚动6月窗口）。

同一账户规则、同一信号口径、同一成本，只改回测区间，回答：
    拉长到 6-12 个月后，胜率和最大回撤变成什么样？是否稳定？

三层视角：
    1) 固定窗口：3M / 6M / 12M / 24M（同一终点 2026-12-14）
    2) 滚动 6M 窗口：每 3 个月一个起点，覆盖近 2 年 → 看分布而非单点
    3) 12M 月度分解 + 最大回撤区间定位

用法：
    ./backend/.venv/bin/python tools/horizon_compare.py
"""
from __future__ import annotations

import importlib.util
import json
import statistics
import time
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
END = date(2026, 12, 14)


def load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(name + ".py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


pt = load("paper_trade_newD")
wp = load("weekly_probe_breakout_study")


def months_ago(d: date, n: int) -> date:
    y, m = divmod(d.year * 12 + (d.month - 1) - n, 12)
    return date(y, m + 1, min(d.day, 28))


def summarize(r: dict, label: str) -> dict:
    s, tr, eq = r["summary"], r["trades"], r["equity"]
    reasons = Counter(t["reason"] for t in tr)
    by_reason = {}
    for k in ["止盈", "止损", "到期"]:
        x = [t["pnl_pct"] for t in tr if t["reason"] == k]
        by_reason[k] = {"n": len(x), "mean": round(statistics.mean(x), 2) if x else 0}

    # 最大回撤区间
    peak_v, peak_d, mdd, trough_d, peak_at = -1e18, None, 0.0, None, None
    for e in eq:
        if e["equity"] > peak_v:
            peak_v, peak_d = e["equity"], e["date"]
        dd = e["equity"] / peak_v - 1
        if dd < mdd:
            mdd, trough_d, peak_at = dd, e["date"], peak_d

    # 月度：月末净值 → 月收益；同时按月统计平仓交易胜率
    monthly, last = [], None
    for e in eq:
        ym = e["date"][:7]
        if monthly and monthly[-1]["month"] == ym:
            monthly[-1]["end_ret"] = e["ret_pct"]
        else:
            monthly.append({"month": ym, "start_ret": last if last is not None else 0.0,
                            "end_ret": e["ret_pct"], "n": 0, "wins": 0, "pnl": 0.0})
        last = e["ret_pct"]
    idx = {m["month"]: m for m in monthly}
    for t in tr:
        m = idx.get(t["sell_date"][:7])
        if m:
            m["n"] += 1
            m["wins"] += 1 if t["pnl_pct"] > 0 else 0
            m["pnl"] += t["pnl_pct"]
    for m in monthly:
        m["ret"] = round(m["end_ret"] - m["start_ret"], 2)
        m["win_rate"] = round(m["wins"] / m["n"], 4) if m["n"] else None
        m["avg_pnl"] = round(m["pnl"] / m["n"], 2) if m["n"] else None

    return {
        "label": label, "start": s["start"], "end": s["end"],
        "total_return": s["total_return"], "final_equity": s["final_equity"],
        "n_trades": s["n_trades"], "n_wins": s["n_wins"], "win_rate": s["win_rate"],
        "avg_pnl_pct": s["avg_pnl_pct"], "max_drawdown": round(mdd, 4),
        "dd_peak_date": peak_at, "dd_trough_date": trough_d,
        "n_signal_days": s["n_signal_days"], "rejected_full": s["rejected_full"],
        "open_positions": s["open_positions"], "reasons": dict(reasons),
        "by_reason": by_reason,
        "avg_hold_days": round(statistics.mean([t["hold_days"] for t in tr]), 1) if tr else 0,
        "profit_factor": (round(sum(t["pnl_pct"] for t in tr if t["pnl_pct"] > 0)
                                / abs(sum(t["pnl_pct"] for t in tr if t["pnl_pct"] < 0)), 2)
                          if any(t["pnl_pct"] < 0 for t in tr) else None),
        "monthly": monthly,
        "equity": [{"date": e["date"], "ret_pct": e["ret_pct"], "equity": e["equity"],
                    "cash": e["cash"], "n_pos": e["n_pos"]} for e in eq],
        "trades": tr,
    }


def main() -> None:
    t0 = time.time()
    df, wk = wp.build(wp.W)
    cache = {"df": df, "wk": wk}

    fixed = {}
    for label, n in [("3M", 3), ("6M", 6), ("12M", 12), ("24M", 24)]:
        st = months_ago(END, n)
        r = pt.main(start=st, end=END, write=False, verbose=False, _cache=cache)
        fixed[label] = summarize(r, label)
        v = fixed[label]
        print(f"{label:>4} {v['start']}~{v['end']} 收益{v['total_return']*100:>+7.2f}% "
              f"胜率{v['win_rate']*100:>5.1f}% 笔数{v['n_trades']:>3} "
              f"回撤{v['max_drawdown']*100:>6.2f}% 盈亏比{v['profit_factor']}")

    # 滚动 6M：终点固定 2026-12-14，起点每 3 个月前移，共 7 个窗口（覆盖近 2 年）
    rolling = []
    for k in range(7):
        e = months_ago(END, 3 * k)
        s = months_ago(e, 6)
        r = pt.main(start=s, end=e, write=False, verbose=False, _cache=cache)
        v = summarize(r, f"6M@{e}")
        rolling.append(v)
        print(f"滚动6M {v['start']}~{v['end']} 收益{v['total_return']*100:>+7.2f}% "
              f"胜率{v['win_rate']*100:>5.1f}% 笔数{v['n_trades']:>3} 回撤{v['max_drawdown']*100:>6.2f}%")

    agg = {
        "n_windows": len(rolling),
        "win_rate_mean": round(statistics.mean([x["win_rate"] for x in rolling]), 4),
        "win_rate_min": round(min(x["win_rate"] for x in rolling), 4),
        "win_rate_max": round(max(x["win_rate"] for x in rolling), 4),
        "ret_mean": round(statistics.mean([x["total_return"] for x in rolling]), 4),
        "ret_min": round(min(x["total_return"] for x in rolling), 4),
        "ret_max": round(max(x["total_return"] for x in rolling), 4),
        "mdd_mean": round(statistics.mean([x["max_drawdown"] for x in rolling]), 4),
        "mdd_worst": round(min(x["max_drawdown"] for x in rolling), 4),
        "n_positive": sum(1 for x in rolling if x["total_return"] > 0),
        "trades_mean": round(statistics.mean([x["n_trades"] for x in rolling]), 1),
    }
    print("\n滚动6M汇总:", json.dumps(agg, ensure_ascii=False))

    out = ROOT / "out" / "horizon_compare.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"fixed": fixed, "rolling": rolling, "agg": agg,
                               "meta": {"end": str(END), "elapsed_sec": round(time.time() - t0, 1)}},
                              ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"→ {out}  ({round(time.time() - t0, 1)}s)")


if __name__ == "__main__":
    main()
