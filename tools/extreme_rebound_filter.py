"""排除「极端恐慌后暴力反弹」行情：事前可观测的市场状态过滤器。

问题：底部反转形态在 2024年2月单月胜率99.6%（458条），源于 2/5 单日1255家跌停后的
报复性反弹。若回测保留这段，会高估策略。但直接删掉 2024-02 是马后炮——实盘时你不知道
哪天是下一个 2024年2月。

本模块的做法：用「当日全市场跌停家数」这个**当日收盘后就能观测到**的指标定义极端恐慌，
恐慌后 N 个交易日内不做底部反转信号（这段时间的反弹是流动性危机后的报复性修复，
不是可复制的常态 alpha）。该规则在所有历史年份统一生效，不对特定年份硬编码。

过滤规则（可参数化）：
    timestamp t 触发恐慌：limit_down[t] >= panic_limit_down（默认100家）
    屏蔽窗口：t+1 ~ t+window（默认10个交易日）内产生的信号全部剔除
    说明：信号日 t 的 limit_down 是当日收盘已知数据，信号本身也在收盘确认，
          因此"当日恐慌当日不进、未来window日不进"不构成前视偏差。

用法：
    ./backend/.venv/bin/python tools/extreme_rebound_filter.py
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
import importlib.util
_spec = importlib.util.spec_from_file_location("bt", Path(__file__).with_name("bottom_trend_study.py"))
bt = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bt)
_spec2 = importlib.util.spec_from_file_location("brs", Path(__file__).with_name("bottom_reversal_study.py"))
brs = importlib.util.module_from_spec(_spec2)
_spec2.loader.exec_module(brs)


def build_block_dates(panic_limit: int, window: int) -> tuple[set[date], list[date]]:
    """返回 (被屏蔽的交易日集合, 触发恐慌的日期列表)。"""
    r = pl.read_parquet(DATA / "regime_history/part.parquet").select(["date", "limit_down"]).sort("date")
    panic_days = r.filter(pl.col("limit_down") >= panic_limit)["date"].to_list()
    blocked = set()
    for pd in panic_days:
        # 恐慌日次日起 window 个交易日屏蔽（用 regime 日历的交易日）
        future = r.filter(pl.col("date") > pd).head(window)["date"].to_list()
        blocked.update(future)
    return blocked, panic_days


def filtered_stats(sig: pl.DataFrame, blocked: set[date], label: str) -> dict:
    kept = sig.filter(~pl.col("date").is_in(list(blocked)))
    removed = sig.filter(pl.col("date").is_in(list(blocked)))
    f5 = brs.stats(kept, "f5").get("f5", {})
    f5r = brs.stats(removed, "f5").get("f5", {})
    return {
        "label": label,
        "kept_n": len(kept), "kept_win": f5.get("win_rate", 0), "kept_mean": f5.get("mean", 0),
        "kept_median": f5.get("median", 0),
        "removed_n": len(removed), "removed_win": f5r.get("win_rate", 0), "removed_mean": f5r.get("mean", 0),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "out" / "extreme_rebound_filter.json"))
    args = ap.parse_args()
    t0 = time.time()
    a = SimpleNamespace(
        crash_pct=0.05, rise_pct=0.03, volume_mult=1.5, vol_window=20,
        bottom_window=60, bottom_pct=0.25, confirm_days=3,
        peak_window=120, drop_pct=0.30, min_duration=15, low_pct=0.20,
    )
    print("[加载] 日线 + 趋势特征 ...", flush=True)
    df = bt.load_and_base("2015-01-01", "2026-12-14", a)
    df = bt.add_duration(df, a.peak_window, a.min_duration)
    new_expr = bt.bottom_mask(df, a, aged=True)
    old_expr = pl.col("bottom_pos") <= a.bottom_pct
    sa_new, sb_new = bt.find_signals(df, a, new_expr)
    sa_old, sb_old = bt.find_signals(df, a, old_expr)
    print(f"[事件] 新底部A={len(sa_new)} 旧底部A={len(sa_old)}", flush=True)

    result = {"period": ["2015-01-01", "2026-12-14"], "filter_rules": [], "panic_days_by_year": {}}

    # 多种过滤强度对比
    configs = [
        ("不过滤(全期)", 10**9, 0),
        ("跌停≥50家/屏蔽5日", 50, 5),
        ("跌停≥100家/屏蔽10日", 100, 10),
        ("跌停≥100家/屏蔽20日", 100, 20),
        ("跌停≥200家/屏蔽10日", 200, 10),
        ("跌停≥500家/屏蔽10日", 500, 10),
        ("硬删2024-02(马后炮对照)", -1, 0),
    ]
    for label, panic, win in configs:
        if panic == -1:
            blocked = {date(2024, 2, 1) + timedelta(days=d) for d in range(29)}
            panic_days = []
        elif panic == 10**9:
            blocked, panic_days = set(), []
        else:
            blocked, panic_days = build_block_dates(panic, win)
        frenew = filtered_stats(sa_new, blocked, label)
        freold = filtered_stats(sa_old, blocked, label)
        result["filter_rules"].append({
            "label": label, "panic_limit": panic if panic not in (10**9, -1) else None,
            "window": win if panic > 0 else None,
            "n_blocked_days": len(blocked), "n_panic_days": len(panic_days),
            "new_bottom_A": frenew, "old_bottom_A": freold,
            "panic_days": [str(x) for x in panic_days] if label == "跌停≥100家/屏蔽10日" else [],
        })
        print(f"[{label:<22}] 新底部: 留{frenew['kept_n']:>5} 胜率{frenew['kept_win']*100:>5.1f}% 均{frenew['kept_mean']*100:>+6.2f}% "
              f"| 剔{frenew['removed_n']:>4} 屏蔽{len(blocked)}天", flush=True)

        if label == "跌停≥100家/屏蔽10日":
            byyear = {}
            kept_new = sa_new.filter(~pl.col("date").is_in(list(blocked)))
            for y, g in kept_new.group_by(pl.col("date").dt.year()):
                f = brs.stats(g, "f5").get("f5", {})
                byyear[str(y)] = {"n": len(g), "win": f.get("win_rate", 0), "mean": f.get("mean", 0)}
            result["filtered_new_by_year"] = byyear

    # 2024年2月当天被屏蔽的交易日
    res100 = build_block_dates(100, 10)
    feb_blocked = [d for d in sorted(res100[0]) if d.year == 2024 and d.month == 2]
    result["feb2024_blocked_days"] = [str(x) for x in feb_blocked]
    result["elapsed_sec"] = round(time.time() - t0, 1)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"→ {out} ({result['elapsed_sec']}s)", flush=True)


if __name__ == "__main__":
    main()
