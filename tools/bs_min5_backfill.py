#!/usr/bin/env python3
"""baostock 5 分钟K 历史回补（2020-01-02 起，约 6.9 年，免费）。

2026-11-17 实测：baostock 的 IP 黑名单已解除，frequency='5' 从 2020-01-02
开始有数据（2019 及更早返回空）。这是目前唯一免费、能覆盖数年的 5 分钟源。

**速度是硬瓶颈**：单只标的取 1 年 12144 根约 13.7s（服务端按行推流，
大区间没有额外加速）。全市场 5573 只 × 1 年 ≈ 21 小时。所以本脚本：
  * 单进程串行（baostock 客户端不是线程安全，多进程会触发限流/黑名单，
    2026-11-15 用 8 进程跑全市场单月即被封，教训在此）
  * 断点续传：每完成一只落一条进度，中断后 --resume 接着跑
  * 按年切片输出，避免一次性把 6.9 年 × 5573 只读进内存

口径:
  * adjustflag='3' 不复权 = 原始价，与 TSP 契约一致
  * volume 单位是「股」，落盘前 ÷100 转「手」（东财/本地库统一用手）
  * bar 时间戳是区间**结束**时刻（09:35 那根覆盖 09:31–09:35），与东财一致

落盘: data/kline_minute_5m/date=YYYY-MM-DD/part.parquet
      （与 1 分钟表 kline_minute 物理隔离；TSP 不读此目录）

用法:
  python tools/bs_min5_backfill.py --start 2025-11-17 --end 2026-11-16
  python tools/bs_min5_backfill.py --start 2025-11-17 --end 2026-11-16 --limit 50 --dry-run
  python tools/bs_min5_backfill.py ... --resume      # 中断后继续
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
OUT_DIR = DATA / "kline_minute_5m"
DAILY_DIR = DATA / "kline_daily"
PROGRESS = DATA / "kline_minute_5m" / ".bs_progress.json"

FIELDS = "date,time,open,high,low,close,volume,amount"


def to_bs_symbol(symbol: str) -> str:
    code, _, mkt = symbol.partition(".")
    return f"{mkt.lower()}.{code}"


def parse_time(raw: str) -> datetime:
    # 20261110093500000 -> 2026-11-10 09:35:00
    s = raw[:14]
    return datetime.strptime(s, "%Y%m%d%H%M%S")


def load_universe() -> list[str]:
    parts = sorted(DAILY_DIR.glob("date=*"))
    if not parts:
        raise SystemExit("找不到 data/kline_daily/date=* 分区")
    files = sorted(parts[-1].glob("*.parquet"))
    syms = sorted(pl.read_parquet([str(f) for f in files])["symbol"].unique().to_list())
    # baostock 没有北交所(代码前缀只认 sh/sz), 传入 .BJ 会返回
    # 10004011 "股票代码未标识sh或sz"。这类标的一律跳过, 否则连续 5 只失败
    # 会触发会话失效保护, 把整轮任务中途掐掉。北交所 5 分钟历史目前无免费源。
    bj = [s for s in syms if s.endswith(".BJ")]
    if bj:
        print(f"[info] 跳过北交所 {len(bj)} 只 (baostock 不支持 .BJ)")
    return [s for s in syms if not s.endswith(".BJ")]


def load_progress() -> set[str]:
    if PROGRESS.exists():
        try:
            return set(json.loads(PROGRESS.read_text()).get("done", []))
        except (json.JSONDecodeError, OSError):
            return set()
    return set()


def save_progress(done: set[str]) -> None:
    PROGRESS.parent.mkdir(parents=True, exist_ok=True)
    PROGRESS.write_text(json.dumps({"done": sorted(done)}, ensure_ascii=False))


def query_rows(bs, sym: str, args, *, retries: int = 3) -> tuple[str, list[list[str]], str]:
    """取单只 5 分钟数据, 返回 (status, rows, detail)。

    status:
      - "ok"      有数据
      - "nodata"  error_code=0 且 0 行 → 真无数据(新股/退市/区间全停牌), 可标记完成
      - "error"   会话失效/网络异常 → **不可**标记完成, 需重登重试

    2026-11-18 事故: baostock 会话在跑到第 2447 只时失效, 之后所有查询
    返回非 0 错误码, 旧逻辑把它当 empty 并标记完成, 导致 3126 只被静默跳过。
    """
    last = ""
    for attempt in range(retries):
        try:
            rs = bs.query_history_k_data_plus(
                to_bs_symbol(sym), FIELDS,
                start_date=args.start, end_date=args.end,
                frequency="5", adjustflag="3",
            )
            if rs.error_code == "0":
                rows: list[list[str]] = []
                while rs.next():
                    rows.append(rs.get_row_data())
                return ("ok" if rows else "nodata"), rows, ""
            last = f"{rs.error_code} {rs.error_msg}"
        except Exception as exc:  # noqa: BLE001 — 网络层异常同样重试
            last = f"{type(exc).__name__}: {exc}"
        # 会话可能已失效: 先登出再重登, 然后重试本只
        try:
            bs.logout()
        except Exception:  # noqa: BLE001
            pass
        time.sleep(2.0 * (attempt + 1))
        try:
            lg = bs.login()
            if lg.error_code != "0":
                last += f" | 重登失败 {lg.error_code} {lg.error_msg}"
        except Exception as exc:  # noqa: BLE001
            last += f" | 重登异常 {exc}"
    return "error", [], last


def existing_batch_seq() -> int:
    """已落盘批次文件的最大序号。

    续跑必须从这里 +1 开始: 批次文件名 part-bs-{seq}.parquet 若从 0 重新编号,
    第一次 flush 就会覆盖上一轮写下的同号文件, 静默丢掉那批标的的数据。
    """
    mx = 0
    for path in OUT_DIR.glob("date=*/part-bs-*.parquet"):
        tail = path.stem.rsplit("-", 1)[-1]
        if tail.isdigit():
            mx = max(mx, int(tail))
    return mx


def progress_from_data() -> set[str]:
    """以实际落盘数据为准重建进度: 有 part-bs-* 记录的标的视为已完成。

    用途: 进度文件被污染(例如把失败当完成)后, 用真实覆盖率重置断点。
    """
    files = sorted(OUT_DIR.glob("date=*/part-bs-*.parquet"))
    if not files:
        return set()
    df = pl.scan_parquet([str(f) for f in files]).select("symbol").unique().collect()
    return set(df["symbol"].to_list())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--sleep", type=float, default=0.25, help="每只之间的间隔(s)")
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--progress-from-data", action="store_true",
                    help="以已落盘数据重建进度(有数据的视为完成), 用于修复被污染的断点")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--flush-every", type=int, default=100, help="每 N 只落盘一次")
    args = ap.parse_args()

    import baostock as bs

    universe = load_universe()
    if args.limit:
        universe = universe[: args.limit]
    done = load_progress() if args.resume else set()
    if args.progress_from_data:
        from_data = progress_from_data()
        print(f"[info] 按已落盘数据重建进度: {len(from_data)} 只已有数据, "
              f"原进度 {len(done)} 只")
        done = from_data
        if not args.dry_run:
            save_progress(done)
    todo = [s for s in universe if s not in done]
    total = len(todo)
    print(f"[info] 区间 {args.start} ~ {args.end}, 标的 {len(universe)} 只 "
          f"(待补 {total}, 已完成 {len(done)})")
    if not todo:
        print("[done] 全部已补, 无需操作")
        return 0

    lg = bs.login()
    if lg.error_code != "0":
        print(f"[fail] baostock 登录失败: {lg.error_code} {lg.error_msg}")
        return 1
    print("[ok] baostock 登录成功")

    t0 = time.time()
    buf: dict[str, list[dict]] = {}
    buffered: list[str] = []
    ok = empty = err = 0
    consec_err = 0
    batch_seq = existing_batch_seq() if args.resume else 0
    if batch_seq:
        print(f"[info] 续写批次序号从 {batch_seq + 1} 开始(已有最大 {batch_seq})")

    def flush() -> None:
        """按日期分区写**独立批次文件**，不读旧分区。

        为什么不合并: 1 年 × 5573 只 = 上万个 bar/天, 若每批都 read+concat+write
        整份分区, 后期每批要重写数千万行, 单次 flush 就从秒级涨到分钟级。
        独立文件是 O(1) 追加, 读取时 DuckDB 用 date=*/part*.parquet glob 自动 union。
        """
        nonlocal batch_seq
        if not buf:
            return
        batch_seq += 1
        by_date: dict[str, list[dict]] = {}
        for rows in buf.values():
            for r in rows:
                by_date.setdefault(r["datetime"].strftime("%Y-%m-%d"), []).append(r)
        for d, rows in by_date.items():
            df = pl.DataFrame(rows).with_columns(
                pl.lit(d).str.to_date("%Y-%m-%d").alias("date")
            ).select(["symbol", "datetime", "open", "high", "low", "close",
                      "volume", "amount", "date"])
            df = df.unique(subset=["symbol", "datetime"], keep="last")
            out_dir = OUT_DIR / f"date={d}"
            out_dir.mkdir(parents=True, exist_ok=True)
            df.write_parquet(out_dir / f"part-bs-{batch_seq:04d}.parquet",
                             compression="zstd", compression_level=3)
        buf.clear()

    try:
        for i, sym in enumerate(todo, 1):
            status, rows_raw, detail = query_rows(bs, sym, args)

            if status == "error":
                # 会话/网络异常: 不计入完成, 连续失败则中止并留下干净断点
                err += 1
                consec_err += 1
                print(f"[err] {sym} 取数失败: {detail}", flush=True)
                if consec_err >= 5:
                    print("[abort] 连续 5 只取数失败, 疑似会话失效或被限流, "
                          "保存进度后退出(用 --resume 续跑)", flush=True)
                    break
                time.sleep(args.sleep)
                continue
            consec_err = 0

            if rows_raw:
                rows = []
                for r in rows_raw:
                    try:
                        rows.append({
                            "symbol": sym,
                            "datetime": parse_time(r[1]),
                            "open": float(r[2]),
                            "high": float(r[3]),
                            "low": float(r[4]),
                            "close": float(r[5]),
                            "volume": float(r[6]) / 100.0,  # 股 -> 手
                            "amount": float(r[7] or 0),
                        })
                    except (ValueError, IndexError):
                        continue
                if rows:
                    buf[sym] = rows
                    ok += 1
                else:
                    empty += 1
            else:
                empty += 1

            buffered.append(sym)
            if i % args.flush_every == 0 or i == total:
                if not args.dry_run:
                    flush()
                    done.update(buffered)
                    save_progress(done)
                buffered.clear()
                el = time.time() - t0
                eta = el / i * (total - i)
                print(f"  ... {i}/{total}  ok={ok} empty={empty}  "
                      f"{el/60:.1f}min  eta {eta/60:.0f}min", flush=True)
            time.sleep(args.sleep)
    except KeyboardInterrupt:
        print("\n[abort] 收到中断, 正在落盘已抓部分…")
        if not args.dry_run:
            flush()
            done.update(buffered)
            save_progress(done)
        bs.logout()
        return 130

    bs.logout()
    # 提前 break 的路径也要落盘(循环内只在 flush_every 整数倍时落)
    if not args.dry_run and buffered:
        flush()
        done.update(buffered)
        save_progress(done)
        buffered.clear()
    el = time.time() - t0
    print(f"\n[stat] 耗时 {el/60:.1f}min, ok={ok} empty={empty} err={err}")
    if args.dry_run:
        print("[dry-run] 未落盘")
    else:
        n_files = len(list(OUT_DIR.glob("date=*")))
        size = sum(f.stat().st_size for f in OUT_DIR.rglob("*.parquet"))
        print(f"[ok] {n_files} 个分区, 合计 {size/1024/1024:.1f} MB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
