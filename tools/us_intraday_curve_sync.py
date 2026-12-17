#!/usr/bin/env python3
"""采集美股三大指数的「日内累计成交量曲线」→ data/us_intraday_curve/date=YYYY-MM-DD。

为什么需要单独采集：
    腾讯 `usMinute/query` 只回**当日** 391 根（09:30..16:00 每分钟一个累计量），
    带 `date=` 参数也被忽略（实测 2026-12-04 传 date=20261203 仍返回当日 49 根）。
    东财 push2his 本机整条不通、Yahoo 短期 403、Futu/IBKR 均未运行 —— 也就是
    「前几天的每分钟成交量」在免费源里拿不到。唯一可行的办法是每天收盘后存一条，
    攒够天数再取中位曲线（见 rebuild_us_intraday_curve.py）。

口径：
    累计量的单位与日K 的 vol(字段 5) 完全一致（同一数据源，实测偏差 < 0.2%），
    因此 share = cum / cum[-1] 可直接给 `volume_stats` 折算用。

完整性：
    只有 last_hhmm >= 1555 且行数 == 391 才标 complete=True。
    半日市（感恩节次日等）会停在 1300 附近 → complete=False，不进曲线基准。
    盘中跑出来的半截曲线同样 complete=False，可用来看，不参与中位数。
"""
from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "data" / "us_intraday_curve"
INDEXES = {"SPX": "usINX", "NDX": "usNDX", "DJIA": "usDJI"}
DAILY_URL = "https://web.ifzq.gtimg.cn/appstock/app/usfqkline/get"
MINUTE_URL = "https://web.ifzq.gtimg.cn/appstock/app/usMinute/query"
US_TZ = ZoneInfo("America/New_York")
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0 Safari/537.36"
    ),
    "Referer": "https://gu.qq.com/",
    "Accept": "*/*",
}
SESSION_MINUTES = 390
SCHEMA = {
    "date": pl.String,
    "index_code": pl.String,
    "source": pl.String,
    "seq": pl.Int32,
    "hhmm": pl.String,
    "price": pl.Float64,
    "cum_vol": pl.Float64,
    "inc_vol": pl.Float64,
    "share": pl.Float64,
    "complete": pl.Boolean,
    "n_rows": pl.Int32,
    "daily_vol": pl.Float64,
    "diff_pct": pl.Float64,
}


def _json(url: str, timeout: float = 20.0) -> dict:
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "ignore"))


def _seq_of(hhmm: str) -> int | None:
    """'HHMM' -> 交易分钟序号 (09:30=0, 16:00=390)。开盘前/收盘后返回 None。

    为什么不直接用行号当 seq: 2026-12-07 起美股要上 23 小时交易, 腾讯分时很可能
    混入隔夜时段的 bar, 一旦行号错位整条曲线就整体位移。按 hhmm 算 seq 能自然
    滤掉 09:30-16:00 之外的 bar。
    """
    if len(hhmm) != 4 or not hhmm.isdigit():
        return None
    mins = int(hhmm[:2]) * 60 + int(hhmm[2:])
    seq = mins - (9 * 60 + 30)
    if seq < 0 or seq > SESSION_MINUTES:
        return None
    return seq


def fetch_curve(tx_code: str) -> tuple[str, list[tuple[int, str, float, float]]]:
    """返回 (ET 日期 YYYY-MM-DD, [(seq, hhmm, price, cum_vol), ...])。"""
    payload = _json(f"{MINUTE_URL}?code={tx_code}")
    node = ((payload.get("data") or {}).get(tx_code) or {})
    block = node.get("data") or {}
    rows = block.get("data") or []
    raw_date = str(block.get("date") or "")
    if len(raw_date) == 8 and raw_date.isdigit():
        et_date = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:]}"
    else:
        et_date = datetime.now(US_TZ).strftime("%Y-%m-%d")
    out = []
    for row in rows:
        parts = str(row).split()
        if len(parts) < 3:
            continue
        seq = _seq_of(parts[0])
        if seq is None:
            continue
        try:
            price = float(parts[1])
            cum = float(parts[2])
        except (TypeError, ValueError):
            continue
        out.append((seq, parts[0], price, cum))
    out.sort(key=lambda x: x[0])
    return et_date, out


def fetch_daily_volume(tx_code: str, et_date: str) -> float | None:
    """当日日K 的成交股数，用于交叉核对分时累计有没有被截断。"""
    payload = _json(f"{DAILY_URL}?param={tx_code},day,,,5,hfq")
    node = (payload.get("data") or {}).get(tx_code) or {}
    for row in node.get("day") or []:
        if not isinstance(row, list) or len(row) < 6:
            continue
        if str(row[0])[:10] == et_date:
            try:
                return float(row[5])
            except (TypeError, ValueError):
                return None
    return None


def build_frame(index_code: str, et_date: str, rows: list, daily_vol: float | None) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=SCHEMA)
    total = rows[-1][3]
    last_hhmm = rows[-1][1]
    complete = len(rows) >= SESSION_MINUTES + 1 and last_hhmm >= "1555" and total > 0
    prev = 0.0
    recs = []
    for seq, hhmm, price, cum in rows:
        inc = cum - prev
        prev = cum
        recs.append({
            "date": et_date,
            "index_code": index_code,
            "source": "tx",
            "seq": seq,
            "hhmm": hhmm,
            "price": price,
            "cum_vol": cum,
            "inc_vol": inc if inc >= 0 else 0.0,
            "share": (cum / total) if total > 0 else 0.0,
            "complete": complete,
            "n_rows": len(rows),
            "daily_vol": daily_vol,
            "diff_pct": (round((total - daily_vol) / daily_vol * 100, 3)
                         if daily_vol and daily_vol > 0 else None),
        })
    return pl.DataFrame(recs, schema=SCHEMA)


def backfill_av(days: int, dry_run: bool) -> int:
    """用 Alpha Vantage 的 1min 数据回填历史曲线（可选加速通道）。

    为什么需要：腾讯只给当日分时，Yahoo 在本机是地区性 403，东财 push2his 不通，
    Futu/IBKR 未运行 —— 从零开始攒曲线要等满 3 个交易日。AV 免费档一次能给整月
    1min（`month=YYYY-MM`），能立刻把曲线建起来，之后再由腾讯的每日采集逐步替换。

    免费档限制：25 次/天。每个指数一次请求（SPY/QQQ/DIA 各一），一次回填只用 3 次。
    代理标的：AV 对指数 (`^GSPC`) 的 1min 支持不稳定，改用对应 ETF 的成交量形状 ——
    日内分布由全市场订单流决定，ETF 与指数在这一层几乎没有差别。
    """
    import os

    key = os.environ.get("ALPHAVANTAGE_API_KEY", "").strip()
    if not key:
        # 配置文件统一放在 TSP 根目录的 conf/ 下, 而本脚本位于 tick-stock-panel/tools/,
        # ROOT 是 tick-stock-panel —— 必须往上一级找, 否则永远读不到密钥。
        candidates = [
            ROOT.parent / "conf" / "tsp.env",   # TSP/conf/tsp.env (约定位置)
            ROOT / "conf" / "tsp.env",          # 兼容旧布局
            ROOT / ".env",                      # 兼容项目级 .env
        ]
        for env_file in candidates:
            if not env_file.exists():
                continue
            for line in env_file.read_text(encoding="utf-8", errors="ignore").splitlines():
                if line.strip().startswith("ALPHAVANTAGE_API_KEY="):
                    key = line.split("=", 1)[1].strip().strip('"').strip("'")
                    break
            if key:
                break
    if not key:
        print("未找到 ALPHAVANTAGE_API_KEY。免费申请: https://www.alphavantage.co/support/#api-key")
        print("拿到后写进环境变量或 conf/tsp.env，再跑: --backfill-av 20")
        return 1

    proxies = {"SPX": "SPY", "NDX": "QQQ", "DJIA": "DIA"}
    months = set()
    today = datetime.now(US_TZ).date()
    for back in range(0, days * 2 + 10):
        d = today - timedelta(days=back)
        if d.weekday() < 5:
            months.add(d.strftime("%Y-%m"))
    written = 0
    for code, etf in proxies.items():
        frames_by_date: dict[str, list[tuple[int, float]]] = {}
        for month in sorted(months):
            url = ("https://www.alphavantage.co/query?function=TIME_SERIES_INTRADAY"
                   f"&symbol={etf}&interval=1min&month={month}&outputsize=full&apikey={key}")
            try:
                payload = _json(url, timeout=40.0)
            except Exception as exc:  # noqa: BLE001
                print(f"  {code} {month} 请求失败: {exc}")
                continue
            series = payload.get("Time Series (1min)") or {}
            if not series:
                note = str(payload.get("Note") or payload.get("Information") or "")
                low = note.lower()
                # 免费档用 month=/outputsize=full 会直接回 premium 提示 —— 第一次撞到就收工,
                # 别把 3 个指数 × 3 个月白请求一遍(免费档 25 次/天)。
                if "premium" in low:
                    print("  ! 该 key 是免费档: 1min 历史 (month= / outputsize=full) 属 premium 端点。")
                    print("    免费档最多返回最近 100 根 1min, 撑不起跨日形状, 无法回填。")
                    print("    升级 https://www.alphavantage.co/premium/ 后重跑本命令即可。")
                    return 2
                if "sparingly" in low or "rate limit" in low or "frequency" in low:
                    print("  ! 触发限流 (免费档 1 次/秒, 25 次/天), 已中止。稍后重试。")
                    return 3
                print(f"  {code} {month} 无数据 {note[:120]}")
                continue
            for ts, bar in series.items():
                try:
                    hh, mm = int(ts[11:13]), int(ts[14:16])
                    vol = float(bar.get("5. volume") or 0)
                except (TypeError, ValueError, IndexError):
                    continue
                mins = hh * 60 + mm
                if not (9 * 60 + 30 <= mins < 16 * 60):
                    continue
                seq = mins - (9 * 60 + 30) + 1  # AV 的 bar 标开始时刻, 对齐腾讯的 0931=seq1
                frames_by_date.setdefault(ts[:10], []).append((seq, vol))
        for et_date, bars in sorted(frames_by_date.items()):
            if len(bars) < SESSION_MINUTES - 5:
                continue  # 半日市或缺样本, 跳过
            bars.sort()
            total = sum(v for _, v in bars)
            if total <= 0:
                continue
            cum, prev, recs = 0.0, 0.0, [{
                "date": et_date, "index_code": code, "source": "av", "seq": 0,
                "hhmm": "0930", "price": 0.0, "cum_vol": 0.0, "inc_vol": 0.0, "share": 0.0,
                "complete": True, "n_rows": SESSION_MINUTES + 1,
                "daily_vol": total, "diff_pct": 0.0,
            }]
            for seq, vol in bars:
                cum += vol
                recs.append({
                    "date": et_date, "index_code": code, "source": "av", "seq": seq,
                    "hhmm": f"{930 + seq // 60:04d}", "price": 0.0, "cum_vol": cum,
                    "inc_vol": vol - prev, "share": cum / total, "complete": True,
                    "n_rows": SESSION_MINUTES + 1, "daily_vol": total, "diff_pct": 0.0,
                })
                prev = vol
            frame = pl.DataFrame(recs, schema=SCHEMA)
            if dry_run:
                written += 1
                continue
            part_dir = OUT_DIR / f"date={et_date}"
            part_dir.mkdir(parents=True, exist_ok=True)
            target = part_dir / "part.parquet"
            if target.exists():
                old = pl.read_parquet(target)
                old = old.filter(~((pl.col("index_code") == code)
                                   & (pl.col("source") == "av")))
                frame = pl.concat([old, frame], how="vertical_relaxed")
            tmp = target.with_suffix(".parquet.tmp")
            frame.write_parquet(tmp, compression="zstd")
            tmp.replace(target)
            written += 1
        print(f"  {code:5} 回填 {len(frames_by_date)} 个交易日 ({etf})")
    print(f"完成: {written} 个「指数×交易日」分区{'（dry-run 未落盘）' if dry_run else ''}")
    return 0


def backfill_yahoo(days: int, dry_run: bool) -> int:
    """用 Yahoo 1m 历史回填曲线（可选加速通道，用 ETF 代理指数）。

    本机当前对 Yahoo 是**地区性 403**（返回中文拦页），所以这条路默认跑不通 ——
    保留它是因为它在 2026-12-04 白天确实成功过一次，说明是链路/风控波动而非永久
    封禁。每日脚本在样本不足时会试一次，成功即一次性拿到 20+ 天历史，失败无副作用。

    seq 对齐：Yahoo 的 1m bar 用**开始时刻**标注（09:30 那根 = 09:30:00-09:30:59），
    腾讯用**结束时刻**（0931 那根 = 同一分钟），故 seq = 距 09:30 分钟数 + 1。
    """
    proxies = {"SPX": "SPY", "NDX": "QQQ", "DJIA": "DIA"}
    today = datetime.now(US_TZ).date()
    start = today - timedelta(days=int(days * 1.6) + 5)
    windows, cur = [], start
    while cur <= today:  # Yahoo 单次 1m 请求窗口上限约 7 天
        end = min(cur + timedelta(days=6), today)
        windows.append((cur, end))
        cur = end + timedelta(days=1)
    written, blocked = 0, False
    for code, etf in proxies.items():
        by_date: dict[str, list[tuple[int, float]]] = {}
        for w_start, w_end in windows:
            p1 = int(datetime.combine(w_start, datetime.min.time(), US_TZ).timestamp())
            p2 = int(datetime.combine(w_end, datetime.min.time(), US_TZ).timestamp()) + 86400
            url = (f"https://query1.finance.yahoo.com/v8/finance/chart/{etf}"
                   f"?interval=1m&period1={p1}&period2={p2}&includePrePost=false")
            try:
                payload = _json(url, timeout=30.0)
            except Exception as exc:  # noqa: BLE001
                msg = str(exc)
                print(f"  {code} {w_start}~{w_end} 失败: {msg[:80]}")
                blocked = blocked or "403" in msg
                continue
            res = ((payload.get("chart") or {}).get("result") or [{}])[0]
            ts = res.get("timestamp") or []
            q = ((res.get("indicators") or {}).get("quote") or [{}])[0]
            vols = q.get("volume") or []
            off = ((res.get("meta") or {}).get("gmtoffset")) or -18000
            for t, v in zip(ts, vols):
                if v is None or v <= 0:
                    continue
                lt = datetime.fromtimestamp(t + off, tz=timezone.utc)
                mins = lt.hour * 60 + lt.minute
                if not (9 * 60 + 30 <= mins < 16 * 60):
                    continue
                seq = mins - (9 * 60 + 30) + 1
                by_date.setdefault(lt.strftime("%Y-%m-%d"), []).append((seq, float(v)))
        for et_date, bars in sorted(by_date.items()):
            if len(bars) < SESSION_MINUTES - 5:
                continue
            _write_backfill(code, et_date, bars, "yahoo", dry_run)
            written += 1
        if by_date:
            print(f"  {code:5} 回填 {len(by_date)} 个交易日 ({etf})")
    if blocked and not written:
        print("Yahoo 返回 403（本机为地区性拦截），本次未回填。")
        return 1
    print(f"完成: {written} 个「指数×交易日」分区{'（dry-run 未落盘）' if dry_run else ''}")
    return 0 if written else 1


def _write_backfill(index_code: str, et_date: str, bars: list[tuple[int, float]],
                    source: str, dry_run: bool) -> None:
    """把 (seq, 单分钟量) 列表写成一条完整曲线分区，与腾讯采集同 schema。"""
    bars = sorted(bars)
    total = sum(v for _, v in bars)
    if total <= 0:
        return
    recs = [{
        "date": et_date, "index_code": index_code, "source": source, "seq": 0,
        "hhmm": "0930", "price": 0.0, "cum_vol": 0.0, "inc_vol": 0.0, "share": 0.0,
        "complete": True, "n_rows": SESSION_MINUTES + 1, "daily_vol": total, "diff_pct": 0.0,
    }]
    cum = 0.0
    for seq, vol in bars:
        cum += vol
        recs.append({
            "date": et_date, "index_code": index_code, "source": source, "seq": seq,
            "hhmm": f"{(9 * 60 + 30 + seq) // 60:02d}{(9 * 60 + 30 + seq) % 60:02d}",
            "price": 0.0, "cum_vol": cum, "inc_vol": vol, "share": cum / total,
            "complete": True, "n_rows": SESSION_MINUTES + 1, "daily_vol": total, "diff_pct": 0.0,
        })
    frame = pl.DataFrame(recs, schema=SCHEMA)
    if dry_run:
        return
    part_dir = OUT_DIR / f"date={et_date}"
    part_dir.mkdir(parents=True, exist_ok=True)
    target = part_dir / "part.parquet"
    if target.exists():
        old = pl.read_parquet(target)
        old = old.filter(~((pl.col("index_code") == index_code) & (pl.col("source") == source)))
        frame = pl.concat([old, frame], how="vertical_relaxed")
    tmp = target.with_suffix(".parquet.tmp")
    frame.write_parquet(tmp, compression="zstd")
    tmp.replace(target)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", help="覆盖 ET 日期 (YYYY-MM-DD)，默认用接口返回的 date")
    ap.add_argument("--indexes", default=",".join(INDEXES), help="SPX,NDX,DJIA 子集")
    ap.add_argument("--allow-partial", action="store_true",
                    help="盘中/半日市也写盘 (complete=False, 不参与基准)")
    ap.add_argument("--backfill-av", type=int, metavar="N",
                    help="用 Alpha Vantage 回填最近 N 个交易日 (需 ALPHAVANTAGE_API_KEY)")
    ap.add_argument("--backfill-yahoo", type=int, metavar="N",
                    help="用 Yahoo 1m 回填最近 N 个交易日 (ETF 代理; 本机可能 403)")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    if args.backfill_av:
        return backfill_av(args.backfill_av, args.dry_run)
    if args.backfill_yahoo:
        return backfill_yahoo(args.backfill_yahoo, args.dry_run)

    codes = [c.strip().upper() for c in args.indexes.split(",") if c.strip()]
    frames, et_date, problems = [], None, []
    for code in codes:
        tx = INDEXES.get(code)
        if not tx:
            problems.append(f"{code}: 未知指数")
            continue
        try:
            d, rows = fetch_curve(tx)
        except Exception as exc:  # noqa: BLE001
            problems.append(f"{code}: 分时获取失败 {exc}")
            continue
        et_date = et_date or d
        try:
            dv = fetch_daily_volume(tx, d)
        except Exception:  # noqa: BLE001 - 核对是加分项, 失败不影响主数据
            dv = None
        frame = build_frame(code, d, rows, dv)
        if frame.is_empty():
            problems.append(f"{code}: 分时为 0 行")
            continue
        last = frame.row(-1, named=True)
        tag = "完整" if last["complete"] else "不完整"
        diff = "" if last["diff_pct"] is None else f" | 对日K {last['diff_pct']:+.3f}%"
        print(f"[{code:5}] {d} {len(rows):3d} 根 末 {last['hhmm']} "
              f"累计 {last['cum_vol'] / 1e6:8.2f}M {tag}{diff}")
        frames.append(frame)

    if not frames:
        print("无数据可写: " + "; ".join(problems))
        return 1

    merged = pl.concat(frames, how="vertical_relaxed")
    complete_rows = merged.filter(pl.col("complete")).height
    if complete_rows == 0 and not args.allow_partial:
        print("会话未结束 (非完整交易日)，不写盘。交易日收盘后再跑，或加 --allow-partial 留存观察。")
        return 2

    part_dir = OUT_DIR / f"date={args.date or et_date}"
    if args.dry_run:
        print(f"[dry-run] 将写 {part_dir/'part.parquet'} ({merged.height} 行)")
        return 0
    part_dir.mkdir(parents=True, exist_ok=True)
    target = part_dir / "part.parquet"
    tmp = target.with_suffix(".parquet.tmp")
    merged.write_parquet(tmp, compression="zstd")
    tmp.replace(target)
    print(f"写入 {target.relative_to(ROOT)}: {merged.height} 行 / "
          f"{merged['index_code'].n_unique()} 个指数")
    if problems:
        print("告警: " + "; ".join(problems))
    return 0


if __name__ == "__main__":
    sys.exit(main())
