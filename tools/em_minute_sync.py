#!/usr/bin/env python3
"""东财分钟K 增量同步 —— 改用 trends2 分时接口, 一次回补最近 5 个交易日。

为什么换接口（2026-11-20）
--------------------------
旧实现走 push2his `klt=1`, 实测只返回**当天** 240 根（09:31 起）, 三个硬伤:

  1. 集合竞价那根永远拿不到 → TSP 首根的量能被竞价污染（实测 09:31 的量
     是其余分钟的 17.45 倍）, VWAP / 放量比 / 换手率 / 开盘半小时特征全歪;
  2. 漏跑一天就永久缺失, 只能靠新浪 1023 根窗口（约 4.3 个交易日）兜底;
  3. 新浪源首根同样是 09:31, 兜底也补不回竞价根 —— 兜底等于把口径改回脏的。

`trends2`（分时图接口）实测特性:

  * ndays=1..5 → 返回最近 N 个交易日, **09:30 独立一根, 241 根/日**
  * ndays>=10  → data=None（上限就是 5）
  * 字段顺序：时间, 开, **收**, **高**, **低**, 量(手), 额(元), 均价（O-C-H-L）
  * 盘中调用返回 09:30 到当前时刻; 收盘后满 241 根
  * 分时天然是原始价, 与 TSP 的 `.raw_basis` 契约一致, 不需要 fqt

所以现在一次请求覆盖 5 天：既抓今天, 也顺手回补前 4 天, 且都是真实竞价根。
新浪退化为「东财整体不可用」时的兜底（240 根、无竞价根、写入 `.no_auction`）。

写出口径
--------
  * 原始价 + 独立 adj_factor（落盘后 touch `.raw_basis`）
  * volume 单位「手」; 时间戳为北京墙钟 naive
  * 241 根/日 = 09:30（竞价）+ 09:31~11:30 + 13:01~15:00

旧分区兼容
----------
若目标日已有分区但**没有 09:30 根**（旧 240 口径, 竞价已并入 09:31）, 直接
整日替换而不是 merge —— 否则新写入的独立竞价根会和旧的合并根重复计量。

用法
----
  python tools/em_minute_sync.py                    # 最近 5 个交易日
  python tools/em_minute_sync.py --days 1           # 只请求今天（更省请求）
  python tools/em_minute_sync.py --date 2026-11-17  # 只写这一天（仍在 5 天窗口内）
  python tools/em_minute_sync.py --limit 200        # 只抓前 200 只（验证用）
  python tools/em_minute_sync.py --skip-if-exists   # 最近 5 天都完整则秒退
"""
from __future__ import annotations

import argparse
import json
import random
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date as date_cls
from datetime import datetime, time as time_cls
from pathlib import Path

import http.client

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
MINUTE_DIR = DATA / "kline_minute"
MARKER = MINUTE_DIR / ".raw_basis"

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
TRENDS_API = ("https://push2his.eastmoney.com/api/qt/stock/trends2/get"
              "?secid={secid}&fields1=f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13"
              "&fields2=f51,f52,f53,f54,f55,f56,f57,f58&iscr=0&ndays={ndays}")

# 241 = 09:30 竞价 1 根 + 上午 120 根 + 下午 120 根
BARS_PER_DAY = 241
TRENDS_MAX_DAYS = 5
AUCTION_TIME = time_cls(9, 30)
COLS = ["symbol", "datetime", "open", "high", "low", "close", "volume", "amount", "date"]


class RateLimiter:
    """全局令牌节流: 保证总请求速率不超过 rate/秒。"""

    def __init__(self, rate: float) -> None:
        self._interval = 1.0 / rate
        self._next = time.monotonic()
        self._lock = threading.Lock()

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            delay = self._next - now if self._next > now else 0.0
            self._next = max(self._next, now) + self._interval
        if delay:
            time.sleep(delay)


def secid_of(symbol: str) -> str:
    code, _, mkt = symbol.partition(".")
    return f"{1 if mkt == 'SH' else 0}.{code}"


def fetch(symbol: str, want: set[str] | None, limiter: RateLimiter, *,
          ndays: int = TRENDS_MAX_DAYS, timeout: float = 20.0,
          retries: int = 3) -> tuple[str, dict[str, list[dict]], str]:
    """返回 (symbol, {日期: rows}, status)。status: ok / empty / stale / error:<msg>

    want 为 None 表示接受返回的全部交易日; 否则只保留集合内的日期。
    timeout/retries 可调: 探活阶段用短超时 + 单次重试, 否则东财整体连不通时
    8 只 × 3 次 × 20s 超时会把探测本身拖成好几分钟。
    """
    limiter.wait()
    url = TRENDS_API.format(secid=secid_of(symbol), ndays=ndays)
    req = urllib.request.Request(
        url, headers={"User-Agent": UA, "Referer": "https://quote.eastmoney.com/"})
    payload = None
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                payload = json.loads(resp.read().decode("utf-8", "ignore"))
            break
        # RemoteDisconnected / IncompleteRead 属于 http.client.HTTPException 或
        # ConnectionError, 不在 URLError 分支里 —— 漏掉会让单个请求的断连
        # 冒泡成整个进程崩溃（2026-11-19 15:45 就是这么挂的, 当天分区没落盘）。
        except (
            urllib.error.URLError,
            TimeoutError,
            json.JSONDecodeError,
            http.client.HTTPException,
            ConnectionError,
            OSError,
        ) as exc:
            if attempt == retries - 1:
                return symbol, {}, f"error:{type(exc).__name__}"
            time.sleep(1.5 * (attempt + 1))
    else:  # pragma: no cover
        return symbol, {}, "error:retry"

    data = payload.get("data") if isinstance(payload, dict) else None
    if not data:
        # ndays 超限时东财直接给 data=None, 与「当天无 bar」无法区分,
        # 统一归 empty, 由调用方按「非交易日」处理。
        return symbol, {}, "empty"
    trends = data.get("trends") or []
    if not trends:
        return symbol, {}, "empty"

    by_day: dict[str, list[dict]] = {}
    for line in trends:
        p = line.split(",")
        if len(p) < 7:
            continue
        ts = p[0]
        day = ts[:10]
        if want is not None and day not in want:
            continue
        try:
            dtv = datetime.strptime(ts, "%Y-%m-%d %H:%M")
        except ValueError:
            continue
        by_day.setdefault(day, []).append({
            "symbol": symbol,
            "datetime": dtv,
            "open": float(p[1]),
            "close": float(p[2]),   # 东财是 O-C-H-L, 不是 OHLC
            "high": float(p[3]),
            "low": float(p[4]),
            "volume": float(p[5]),  # 手
            "amount": float(p[6]),  # 元
        })
    if not by_day:
        return symbol, {}, "stale"
    return symbol, by_day, "ok"


def load_universe(day: str) -> list[str]:
    """从最近一个日线分区取标的池。"""
    parts = sorted(MINUTE_DIR.parent.glob("kline_daily/date=*"))
    if not parts:
        raise SystemExit("找不到 data/kline_daily/date=* 分区, 无法确定标的池")
    latest = parts[-1]
    files = sorted(latest.glob("*.parquet"))
    if not files:
        raise SystemExit(f"{latest} 下没有 parquet")
    df = pl.read_parquet([str(f) for f in files])
    return sorted(df["symbol"].unique().to_list())


def _has_auction_col(df: pl.DataFrame) -> bool:
    if df.is_empty() or "datetime" not in df.columns:
        return False
    return bool(df.select((pl.col("datetime").dt.time() == AUCTION_TIME).any()).item())


def day_state(day: str, universe_n: int) -> tuple[bool, str]:
    """某日分区是否可用。返回 (是否完整, 说明)。

    完整 = 覆盖 >= 95% 标的 + 末根到 15:00。竞价根单独报告, 不参与判定 ——
    新浪兜底产出的分区天然没有 09:30, 不该因此被判成「不完整」而反复重抓。
    """
    p = MINUTE_DIR / f"date={day}" / "part.parquet"
    if not p.exists():
        return False, "分区不存在"
    try:
        ex = pl.read_parquet(str(p), columns=["symbol", "datetime"])
    except Exception as exc:  # noqa: BLE001
        return False, f"分区读取失败({type(exc).__name__})"
    if ex.height == 0:
        return False, "分区为空"
    have = ex["symbol"].n_unique()
    last = ex["datetime"].max().strftime("%H:%M")
    auction = "含" if _has_auction_col(ex) else "无"
    if have < universe_n * 0.95:
        return False, f"覆盖 {have}/{universe_n} 只不足 95%"
    if last < "15:00":
        return False, f"末根只到 {last}, 收盘 15:00 未落盘"
    return True, f"已覆盖 {have}/{universe_n} 只、{ex.height:,} 行、末根 {last}、{auction}竞价根"


def probe(n: int = 3) -> str:
    """探测东财通道。返回三态, 不能只返回 bool:

      * "alive"   有 bar → 通道正常, 继续抓
      * "no_data" HTTP 通但返回 data=None → **非交易日 / 未开盘**, 不该切新浪
      * "dead"    全部连接失败 → 真挂了, 切新浪

    2026-11-19 起 push2his 曾全域连不通（http 000）, 定时任务连挂两天,
    所以每天先花几个请求确认。短超时 + 单次重试: 东财整体挂掉时探测要快。
    """
    lim = RateLimiter(8.0)
    today = date_cls.today().isoformat()
    syms = load_universe(today)[:n]
    if not syms:
        return "dead"
    err = 0
    for s in syms:
        _, by_day, status = fetch(s, None, lim, ndays=1, timeout=8.0, retries=1)
        if status == "ok" and by_day:
            return "alive"
        if status.startswith("error"):
            err += 1
    # 有 stale/empty 说明 HTTP 是通的, 只是没有 bar → 不是通道问题
    return "dead" if err == len(syms) else "no_data"


def recent_trading_days(n: int, include_today: bool = True) -> list[str]:
    """最近 n 个交易日。以 kline_daily 分区名作为交易日历。"""
    today = date_cls.today().isoformat()
    parts = sorted(
        p.name.split("=", 1)[1]
        for p in (DATA / "kline_daily").glob("date=*")
        if p.is_dir()
    )
    if not include_today:
        parts = [d for d in parts if d < today]
    return parts[-n:] if n > 0 else []


def rollup_5m(target: str) -> None:
    """1m 落盘后聚合出当天 5m。

    5m 没有独立的定时任务, 不在这一步生成就会天天缺。聚合是本地重采样,
    不走网络, 全市场约 0.2 秒。241 根参与聚合时 09:30/09:31~09:34 同落
    第一个 5m（09:35）桶, 量额守恒, 与 240 口径的结果一致。
    """
    script = ROOT / "tools" / "rollup_5m_from_1m.py"
    if not script.exists():
        print("[rollup] 找不到 rollup_5m_from_1m.py, 跳过 5m 聚合", flush=True)
        return
    # subprocess 直接写 fd, 而 print 在非 tty 下是块缓冲 —— 不先 flush 的话
    # 日志里 5m 的输出会跑到「标的池」前面, 定时任务排查时容易看错顺序
    sys.stdout.flush()
    rc = subprocess.call([sys.executable, str(script), "--date", target])
    if rc != 0:
        print(f"[rollup][warn] 5m 聚合失败 rc={rc} (可稍后跑 rollup_5m_from_1m.py 补)")


def write_day(day: str, rows: list[dict]) -> tuple[int, bool]:
    """写单日分区, 返回 (写入行数, 是否整日替换掉旧的 240 口径分区)。"""
    df = (
        pl.DataFrame(rows)
        .with_columns(pl.col("datetime").dt.date().alias("date"))
        .select(COLS)
        .unique(subset=["symbol", "datetime"], keep="last")
        .sort(["symbol", "datetime"])
    )
    out_dir = MINUTE_DIR / f"date={day}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "part.parquet"

    replaced = False
    if out_file.exists():
        try:
            old = pl.read_parquet(str(out_file))
            if _has_auction_col(old):
                # 与已有分区合并, 不能直接覆盖: 若当天已有 5217 只、这次只抓回
                # 4000 只, 覆盖写会把数据改少。keep="last" 让本次结果优先。
                new_n = df.height
                df = (
                    pl.concat([old.select(COLS), df], how="vertical_relaxed")
                    .unique(subset=["symbol", "datetime"], keep="last")
                    .sort(["symbol", "datetime"])
                )
                print(f"[merge] {day} 已有 {old.height:,} 行 + 本次 {new_n:,} 行"
                      f" -> {df.height:,} 行")
            else:
                # 旧分区是 240 口径（09:30 已并入 09:31）。必须整日替换:
                # 若 merge, 新写入的独立竞价根会和旧的合并根同时存在, 竞价量翻倍。
                #
                # 但替换前必须确认本次抓取是「整轮完整」的: 主循环有熔断机制,
                # 风控中途生效时可能只抓到几百只 —— 那时代替会把 5,572 只的
                # 完整分区写成残缺分区, 比不写更糟。停牌集合当天固定, 所以拿
                # symbol 数比（而不是行数）就能判断是否整轮跑完。
                old_syms = old["symbol"].n_unique()
                new_syms = df["symbol"].n_unique()
                if new_syms < old_syms * 0.9:
                    print(f"[skip] {day} 本次只抓到 {new_syms} 只 < 旧分区 "
                          f"{old_syms} 只的 90%, 判定抓取不完整, 保留旧分区不覆盖")
                    return 0, False
                replaced = True
                print(f"[replace] {day} 旧分区为 240 口径（无 09:30）, "
                      f"整日替换 ({old_syms} 只 -> {new_syms} 只)")
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] {day} 合并已有分区失败, 以本次抓取结果为准: {exc}")

    df.write_parquet(out_file, compression="zstd", compression_level=3)
    return df.height, replaced


# 只属于东财这一侧、新浪脚本 argparse 不认识的开关。
# 必须区分「布尔开关」和「带一个值的开关」: 对布尔开关也去跳过下一个
# token 的话, `--skip-if-exists --rate 12` 会把 `--rate` 吞掉, 留下孤立的 `12`。
_SINA_DROP_FLAGS = {"--skip-if-exists", "--force"}
_SINA_DROP_KEY_VALUE = {"--source", "--backfill-days", "--days"}


def _sina_args(argv: list[str]) -> list[str]:
    """把 em 的命令行裁剪成新浪脚本能接受的。

    坑: `--source sina` 是**两个** token。早先只用
    `[a for a in argv if not a.startswith("--source")]` 过滤, 键名删了但
    值 `sina` 留下来, 变成孤立位置参数 → `unrecognized arguments: sina`
    → 兜底退出码 2。所以必须连值一起跳过。
    """
    out: list[str] = []
    skip_next = False
    for tok in argv:
        if skip_next:
            skip_next = False
            continue
        key, sep, _ = tok.partition("=")
        if key in _SINA_DROP_FLAGS:
            continue
        if key in _SINA_DROP_KEY_VALUE:
            skip_next = not sep        # `--source=auto` 这种写法没有独立的值
            continue
        out.append(tok)
    return out


def run_sina_fallback(argv: list[str], reason: str = "东财通道不可用",
                      target: str | None = None) -> int:
    """原样转交 sina_minute_sync.py，参数先裁剪成它认识的集合。

    新浪只有 240 根（首根 09:31, 无竞价根）, 是降级源: 写出的分区会被打上
    `.no_auction` 标记, 事后可以统计有多少天不是理想口径。

    target 给了就在新浪写成功后再聚合一次 5m —— 走兜底时主流程会提前 return,
    不在这里补的话东财挂掉那天 5m 就会缺。
    """
    script = ROOT / "tools" / "sina_minute_sync.py"
    if not script.exists():
        print("[fatal] 东财不可用且找不到 sina_minute_sync.py")
        return 1
    print(f"[fallback] {reason}，切换到新浪源（240 根, 无 09:30 竞价根）")
    sina_argv = _sina_args(argv)
    # 新浪脚本一次只写 --date 那一天, 而这里默认拿的是「今天」。
    # 周末或节假日跑时「今天」没有 bar, 兜底会整轮 stale、什么也不写;
    # 此时把目标日退到最近一个已收盘交易日, 让兜底仍然能补数。
    if not any(a == "--date" or a.startswith("--date=") for a in sina_argv):
        if date_cls.today().weekday() >= 5:
            last = recent_trading_days(1, include_today=False)
            if last:
                sina_argv += ["--date", last[-1]]
                print(f"[fallback] 今天非交易日, 目标日退到最近交易日 {last[-1]}")
                target = target or last[-1]
    rc = subprocess.call([sys.executable, str(script), *sina_argv])
    if rc == 0 and target:
        rollup_5m(target)
    return rc


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default=None,
                    help="只写这一天（必须在最近 5 个交易日窗口内）; 默认写入返回的全部交易日")
    ap.add_argument("--days", type=int, default=TRENDS_MAX_DAYS,
                    help=f"请求最近 N 个交易日（1~{TRENDS_MAX_DAYS}, 默认 {TRENDS_MAX_DAYS}）")
    ap.add_argument("--limit", type=int, default=0, help="只取前 N 只, 0=全市场")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--rate", type=float, default=12.0, help="全局请求速率上限 (req/s)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--skip-if-exists", action="store_true",
                    help="最近 N 个交易日都已完整（>=95%% 覆盖 + 末根 15:00）时秒退")
    ap.add_argument("--force", action="store_true", help="配合 --skip-if-exists 强制重抓")
    ap.add_argument("--source", choices=["auto", "em", "sina"], default="auto",
                    help="auto=先探东财, 不通切新浪 (默认)")
    ap.add_argument("--backfill-days", type=int, default=None,
                    help="已废弃: trends2 一次覆盖最近 5 天, 回补由 --days 控制")
    args = ap.parse_args()

    if args.backfill_days is not None:
        print("[warn] --backfill-days 已废弃：trends2 一次请求即覆盖最近 5 天, "
              "回补范围改用 --days")

    if args.source == "sina":
        return run_sina_fallback(sys.argv[1:], "指定 --source sina", target=args.date)

    days_n = max(1, min(TRENDS_MAX_DAYS, args.days))
    today = date_cls.today().isoformat()
    want: set[str] | None = {args.date} if args.date else None
    if args.date and args.date not in recent_trading_days(days_n):
        print(f"[fatal] {args.date} 不在最近 {days_n} 个交易日窗口内 "
              f"({recent_trading_days(days_n)}); trends2 最多回溯 5 天")
        return 2

    if args.source == "auto":
        chan = probe()
        if chan == "dead":
            return run_sina_fallback(sys.argv[1:], target=args.date or today)
        if chan == "no_data":
            # 通道通、没有 bar: 非交易日（或还没开盘）。直接成功退出,
            # 不要切新浪、也不要白跑 5573 只再报 [fail]。
            print(f"[skip] 东财通道正常但最近 {days_n} 天都没有 bar "
                  f"(非交易日或未开盘), 退出")
            return 0

    universe = load_universe(today)
    random.shuffle(universe)  # 避免总是同一批先跑, 分批验证时不偏
    if args.limit:
        universe = universe[: args.limit]
    print(f"[info] 标的池 {len(universe)} 只, 窗口最近 {days_n} 个交易日, "
          f"workers={args.workers}, rate={args.rate}/s, 口径 {BARS_PER_DAY} 根/日")

    if args.skip_if_exists and not args.force:
        check = [d for d in recent_trading_days(days_n) if d <= today]
        states = [(d, *day_state(d, len(universe))) for d in check]
        missing = [(d, why) for d, ok, why in states if not ok]
        if check and not missing:
            print(f"[skip] 最近 {len(check)} 个交易日均已完整, 无需重抓 (--force 可强制)")
            if want is None:
                return 0
        for d, why in missing:
            print(f"[info] {d} {why} → 继续抓取")

    limiter = RateLimiter(args.rate)
    t0 = time.time()
    results: list[tuple[str, dict[str, list[dict]], str]] = []
    done = 0
    aborted = ""
    pool = ThreadPoolExecutor(max_workers=args.workers)
    try:
        futures = {
            pool.submit(fetch, s, want, limiter, ndays=days_n): s for s in universe
        }
        for fut in as_completed(futures):
            # fetch 内部已兜住网络异常; 这里再保一层, 保证任何意外都不会让
            # 已经抓好的几千只白白丢掉（整轮崩溃 = 当天分区完全没落盘）。
            try:
                results.append(fut.result())
            except Exception as exc:  # noqa: BLE001
                results.append((futures[fut], {}, f"error:{type(exc).__name__}"))
            done += 1
            if done % 500 == 0:
                el = time.time() - t0
                err_n = sum(1 for _, _, st in results if st.startswith("error"))
                print(f"  ... {done}/{len(universe)}  {el:.0f}s  "
                      f"err={err_n}  eta {el/done*(len(universe)-done):.0f}s",
                      flush=True)
                # 熔断: 东财风控的表现是「TLS 通、请求通、回 empty reply」——
                # 探活那 8 只能过, 但主力批次全 error。继续跑 5,500 次既写不出
                # 分区, 又会让封禁更久。一旦失败率 >80% 就停, 已抓到的照常落盘。
                if err_n > done * 0.8:
                    aborted = (f"前 {done} 只里 {err_n} 只失败 (>80%), "
                               f"判定通道被限流或风控")
                    break
    finally:
        pool.shutdown(wait=True, cancel_futures=True)
    if aborted:
        print(f"[abort] {aborted}; 中止本轮, 只落盘已抓到的部分")

    buckets: dict[str, int] = {}
    by_day: dict[str, list[dict]] = {}
    short: list[tuple[str, int]] = []
    for sym, daymap, status in results:
        key = "error" if status.startswith("error") else status
        buckets[key] = buckets.get(key, 0) + 1
        if status == "ok":
            for d, rows in daymap.items():
                by_day.setdefault(d, []).extend(rows)
            # 只对「今天」报根数不足: 历史日停牌/新股本来就可能不满
            today_rows = daymap.get(today)
            if today_rows is not None and len(today_rows) < BARS_PER_DAY:
                short.append((sym, len(today_rows)))

    elapsed = time.time() - t0
    print(f"\n[stat] 耗时 {elapsed:.0f}s ({len(universe)/max(elapsed,1e-9):.1f} req/s)")
    for k, v in sorted(buckets.items(), key=lambda kv: -kv[1]):
        print(f"  {k:<16} {v}")
    if short:
        # 盘中跑时每只都只有一百多根, 说「停牌/新股」会误导, 要说清是没收盘
        last_dt = max((r["datetime"] for r in by_day.get(today, [])), default=None)
        intraday = last_dt is not None and last_dt.strftime("%H:%M") < "15:00"
        hint = (f"盘中运行, 数据只到 {last_dt.strftime('%H:%M')}, 尚未收盘"
                if intraday else "停牌/新股/尾盘缺失")
        print(f"[warn] {len(short)} 只不足 {BARS_PER_DAY} 根 ({hint}), 前 5: {short[:5]}")

    # 失败清单落盘: 这些标的当天没有数据, 事后必须能查到缺了谁。
    failed = sorted(s for s, _, st in results if st.startswith("error"))
    if failed:
        fp = DATA / "logs" / f"minute_sync_failed_{today}.txt"
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_text("\n".join(failed) + "\n", encoding="utf-8")
        print(f"[warn] {len(failed)} 只抓取失败, 前 5: {failed[:5]}")
        print(f"       清单 -> {fp.relative_to(ROOT)}")

    if not by_day:
        print("[fail] 没有任何数据落盘")
        return 1
    if args.dry_run:
        total = sum(len(v) for v in by_day.values())
        print(f"[dry-run] 将写入 {len(by_day)} 天 / {total:,} 行: "
              f"{sorted(by_day)}  跳过落盘")
        return 0

    MARKER.parent.mkdir(parents=True, exist_ok=True)
    MARKER.touch()

    # 按天写盘（新的在前, 让日志先看到今天）
    for day in sorted(by_day, reverse=True):
        rows = by_day[day]
        n, replaced = write_day(day, rows)
        if n == 0:
            # write_day 拒绝覆盖不完整数据时返回 0, 不要再报 [ok] 0 行
            continue
        syms = len({r["symbol"] for r in rows})
        size_mb = (MINUTE_DIR / f"date={day}" / "part.parquet").stat().st_size / 1024 / 1024
        tag = " [整日替换旧240]" if replaced else ""
        print(f"[ok] {day}  {n:,} 行 / {syms} 只  ({size_mb:.1f} MB){tag}")

    for day in sorted(by_day):
        ok, why = day_state(day, len(universe))
        if ok:
            rollup_5m(day)
        else:
            print(f"[rollup] 跳过 {day} 的 5m 聚合: {why}")
    if aborted:
        print("[fail] 本轮因通道风控提前中止, 当天数据可能不完整; "
              "5m 聚合已按完整性判定, 下次 15:45 会按缺口重抓")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
