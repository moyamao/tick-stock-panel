#!/usr/bin/env python3
"""预热/重建「逐分钟累计成交额基准」。

为什么需要
----------
`minute_baseline.build()` 首次要扫 250 个交易日的全市场 1m 分区（本地约 5 秒），
之后走 `data/derived/minute_baseline.<date>.<days>.v*.parquet` 落盘缓存（约 1 毫秒）。
若服务刚重启就有人打开看板，首个请求会卡 5 秒，所以建议在启动脚本里预热。

缓存按 (end_date, days, 版本号) 命名，换日自动失效，旧文件不会无限堆积
（默认只保留最近 3 天的）。

用法
----
  python tools/rebuild_minute_baseline.py                 # 预热到今天
  python tools/rebuild_minute_baseline.py --date 2026-11-23
  python tools/rebuild_minute_baseline.py --days 120      # 换基准窗口
  python tools/rebuild_minute_baseline.py --stats-only    # 只看统计不写盘
  python tools/rebuild_minute_baseline.py --prune 3       # 顺手清理旧缓存
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "backend"))

from app.market_time import cn_today  # noqa: E402
from app.services import minute_baseline as mb  # noqa: E402


def _fmt(v: float) -> str:
    return f"{v / 1e12:.4f} 万亿" if v else "—"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="基准截止日（不含当日），默认今天")
    ap.add_argument("--days", type=int, default=250, help="基准窗口交易日数")
    ap.add_argument("--data-dir", default="data", help="数据目录（默认相对项目根）")
    ap.add_argument("--stats-only", action="store_true", help="只统计不写盘")
    ap.add_argument("--prune", type=int, default=0, metavar="N",
                    help="清理只保留最近 N 个日期的缓存文件")
    args = ap.parse_args()

    data_dir = (Path(__file__).resolve().parent.parent / args.data_dir).resolve()
    end_date = date.fromisoformat(args.date) if args.date else cn_today()

    win = mb.window_dates(data_dir, end_date, args.days)
    print(f"数据目录: {data_dir}")
    print(f"基准截止: {end_date}（不含当日）, 窗口 {len(win)} 个交易日"
          f"{f'：{win[0]} ~ {win[-1]}' if win else ''}")

    if not win:
        print("窗口内无分区，退出")
        return 1

    t0 = time.perf_counter()
    curve = mb.build(data_dir, end_date, args.days, use_disk_cache=not args.stats_only)
    elapsed = time.perf_counter() - t0
    if curve is None:
        print("构建失败：没有可用的 1m 数据")
        return 1

    print(f"\n构建耗时 {elapsed:.2f}s")
    print(f"  分钟样本 {curve['n_days']} 个交易日（{curve['start']} ~ {curve['end']}）")
    print(f"  分钟样本日均 {_fmt(curve.get('minute_avg') or 0)}")
    print(f"  日线全样本日均 {_fmt(curve.get('full_sample_avg') or 0)}")
    calib = curve.get("calibration") or 1.0
    print(f"  水平校准系数 {calib:.4f}" + ("（无缺失，无需校准）" if abs(calib - 1) < 1e-9
                                          else "（分钟分区缺失导致的水平偏差已校正）"))

    print("\n  时点      累计中位      P25        P75      占全天")
    full = mb._at(curve["cum_p50"], 240)
    for n in (1, 15, 30, 60, 120, 180, 240):
        med = mb._at(curve["cum_p50"], n)
        print(f"  {mb._seq_to_time(n)}   {_fmt(med):>10}  {_fmt(mb._at(curve['cum_p25'], n)):>10}"
              f"  {_fmt(mb._at(curve['cum_p75'], n)):>10}   {med / full * 100 if full else 0:5.1f}%")

    if args.prune:
        files = sorted((data_dir / "derived").glob("minute_baseline.*.parquet"))
        stale = files[:-args.prune] if len(files) > args.prune else []
        for f in stale:
            f.unlink(missing_ok=True)
            f.with_suffix(".json").unlink(missing_ok=True)
        print(f"\n清理旧缓存 {len(stale)} 个，保留最近 {min(len(files), args.prune)} 个")

    if args.stats_only:
        print("\n[stats-only] 未写盘")
    else:
        tag = f"{end_date.isoformat()}.{args.days}.v{mb._CACHE_VERSION}"
        print(f"\n已写盘: data/derived/minute_baseline.{tag}.parquet")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
