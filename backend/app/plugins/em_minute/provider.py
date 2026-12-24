"""东方财富分钟K线内置插件 (minute 数据集)。

选型背景 (2026-11 实测, 见 docs/):
  - baostock: 5 分钟起 2020-01-02 可用, 但 **不支持 1 分钟** (错误码 10004012),
    且仅盘后更新; 曾有 IP 黑名单。
  - TickFlow: 免费档无分钟权限 (SDK 提示需完整服务)。
  - tdxquant: Key 无效 (TokenKey Insufficient Or Key Error)。
  - 东财 klt=1: 免费、无需 Key、盘中可取当日 240 根, 4 并发 18 req/s 实测稳定。

契约 (与 custom YAML 源一致, 由 ManagedProvider 包装):
  get_minute(symbols, start_time, end_time, asset_type, freq, on_chunk_done)
  -> pl.DataFrame[symbol, datetime, open, high, low, close, volume, amount]

口径:
  - fqt=0 不复权原始价, 与 TSP "raw OHLC + adj_factor" 契约一致
  - 字段序: f51 时间, f52 开, f53 收, f54 高, f55 低, f56 量(手), f57 额(元)
  - volume 东财已是「手」直接透传; amount 元; datetime 为北京墙钟 naive

边界:
  - klt=1 单次只返回当日 240 根 (lmt/beg/end 怎么传都一样), 更早历史取不到
  - **本插件返回 240 根, 无 09:30 集合竞价根**；本地 kline_minute 自 2026-11-20 起
    是 241 根（09:30 独立竞价根）。差异只在盘中补拉路径上短暂存在: 收盘后由
    tools/em_minute_sync.py（trends2 接口, 241 根）整日替换该分区, 回测只读历史
    分区, 因此不影响策略口径。若要让补拉也达 241, 需把 _fetch 的 klt=1 换成
    trends2（ndays=1 时同样给 241 根）, 但当前东财通道不可用、无法验证, 暂不动。
  - 历史分钟由本地 parquet 提供 (tools/em_minute_sync.py 每日 15:45)
"""
from __future__ import annotations

import json
import logging
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime

import polars as pl

NAME = "em_minute"
DISPLAY_NAME = "东财分钟"

KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
UA = {
    "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"),
    "Referer": "https://quote.eastmoney.com/",
}
# 备用源: 新浪 1 分钟 K 线。东财 push2his kline/trends2 会整段重置连接
# (RemoteDisconnected, 2026-12-24 盘中实测持续失败), 此时降级到新浪;
# 实测同一根 K 的 OHLC/amount 与东财完全一致, 仅 volume 单位是「股」需 /100 成「手」。
SINA_KLINE_URL = (
    "https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_=/CN_MarketDataService.getKLineData"
)
SINA_UA = {
    "User-Agent": UA["User-Agent"],
    "Referer": "https://finance.sina.com.cn/",
}
# 东财失败后暂停尝试的秒数, 避免每只标的都白等一次连接重置
_EM_COOLDOWN_S = 120.0

# 上游支持的粒度 (klt): 1/5/15/30/60 分钟
_FREQ_KLT = {"1m": 1, "5m": 5, "15m": 15, "30m": 30, "60m": 60}
# 全市场单轮并发与速率 (实测 4 并发 18 req/s 稳定; 留余量)
_WORKERS = 6
_RATE = 10.0
_CHUNK = 20  # 单批标的数, 仅用于进度回调

_COLS = ["symbol", "datetime", "open", "high", "low", "close", "volume", "amount"]
_SCHEMA = {
    "symbol": pl.Utf8,
    "datetime": pl.Datetime("us"),
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "amount": pl.Float64,
}

logger = logging.getLogger(__name__)


def availability() -> tuple[bool, str]:
    """无需 Key / 无需额外进程, 恒可用。"""
    return True, "ok"


@dataclass
class _Config:
    """轻量 config shim, 让 loader 的 provider_has_dataset 能识别本 provider。"""

    name: str = NAME
    display_name: str = DISPLAY_NAME
    datasets: dict = field(default_factory=lambda: {"minute": True})
    path: None = None
    builtin: bool = True


def _secid(symbol: str) -> str | None:
    """"600000.SH" → "1.600000"; "000001.SZ" / "920982.BJ" → "0.xxxxxx"。"""
    s = (symbol or "").strip().upper()
    code, _, mkt = s.partition(".")
    if not code.isdigit():
        return None
    if mkt == "SH":
        return f"1.{code}"
    if mkt in ("SZ", "BJ"):
        return f"0.{code}"
    return f"1.{code}" if code.startswith(("5", "6", "9")) else f"0.{code}"


def _parse_dt(value) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value)
    text = str(value).strip().replace("T", " ").replace("Z", "")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def _sina_symbol(symbol: str) -> str | None:
    """"600000.SH" → "sh600000"; "300608.SZ" → "sz300608"; "920982.BJ" → "bj920982"。"""
    s = (symbol or "").strip().upper()
    code, _, mkt = s.partition(".")
    if not code.isdigit():
        return None
    if mkt in ("SH", "SZ", "BJ"):
        return f"{mkt.lower()}{code}"
    return f"{'sh' if code.startswith(('5', '6', '9')) else 'sz'}{code}"


class EmMinuteProvider:
    """东财分钟K。stock/etf 通用, 指数走平台独立路径不经此处。

    东财 push2his kline/trends2 整段重置连接时, 自动降级到新浪 1 分钟 K 线
    (同口径: 不复权原始价、240 根/日、无 09:30 竞价根, OHLC/amount 与东财一致)。
    """

    name = NAME
    builtin = True

    def __init__(self) -> None:
        self.config = _Config()
        self._pool = ThreadPoolExecutor(max_workers=_WORKERS)
        self._rate_lock = threading.Lock()
        self._next_at = 0.0
        self._em_cooldown_until = 0.0

    def close(self) -> None:  # loader.load_all 重建注册表时调用
        pool, self._pool = self._pool, None
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)

    # ---- 取数 ----
    def _throttle(self) -> None:
        """全局令牌桶: 所有工作线程共享同一节奏。"""
        gap = 1.0 / _RATE
        with self._rate_lock:
            now = time.monotonic()
            wait = max(0.0, self._next_at - now)
            self._next_at = max(now, self._next_at) + gap
        if wait > 0:
            time.sleep(wait)

    def _fetch(self, symbol: str, klt: int) -> list[dict]:
        if not _secid(symbol):
            return []
        # 东财冷却期内直接走备用源, 不再白等一次连接重置
        if time.monotonic() >= self._em_cooldown_until:
            try:
                rows = self._fetch_eastmoney(symbol, klt)
                self._em_cooldown_until = 0.0
                return rows
            except Exception as exc:  # noqa: BLE001 — 东财失败降级新浪
                self._em_cooldown_until = time.monotonic() + _EM_COOLDOWN_S
                logger.warning(
                    "em_minute 东财 fetch %s 失败(%s: %s), 降级新浪并冷却 %.0fs",
                    symbol, type(exc).__name__, exc, _EM_COOLDOWN_S,
                )
        try:
            return self._fetch_sina(symbol, klt)
        except Exception as exc:  # noqa: BLE001 — 备用源也失败则交给上层记空
            logger.warning("em_minute 新浪备用源 fetch %s 失败: %s: %s",
                           symbol, type(exc).__name__, exc)
            return []

    def _fetch_eastmoney(self, symbol: str, klt: int) -> list[dict]:
        secid = _secid(symbol)
        if not secid:
            return []
        qs = urllib.parse.urlencode({
            "secid": secid,
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57",
            "klt": str(klt),
            "fqt": "0",
            "end": "20500101",
            "lmt": "5000",
        })
        self._throttle()
        req = urllib.request.Request(f"{KLINE_URL}?{qs}", headers=UA)
        with urllib.request.urlopen(req, timeout=20) as resp:
            payload = _json_loads(resp.read())
        klines = ((payload.get("data") or {}).get("klines")) or []
        rows: list[dict] = []
        for line in klines:
            p = line.split(",")
            if len(p) < 7:
                continue
            ts = p[0]
            dt = _parse_dt(ts)
            if dt is None:
                continue
            rows.append({
                "symbol": symbol,
                "datetime": dt,
                "open": float(p[1]),
                "close": float(p[2]),
                "high": float(p[3]),
                "low": float(p[4]),
                "volume": float(p[5]),
                "amount": float(p[6]),
            })
        return rows

    def _fetch_sina(self, symbol: str, klt: int) -> list[dict]:
        """新浪 1 分钟 K 线备用源 (同口径: 不复权, volume 股→手, amount 元)。"""
        sina_sym = _sina_symbol(symbol)
        if not sina_sym:
            return []
        # 单次最多 240 根(当日), 取 242 覆盖当前交易日全部已走出的分钟
        qs = urllib.parse.urlencode({
            "symbol": sina_sym,
            "scale": str(klt),
            "ma": "no",
            "datalen": "242",
        })
        self._throttle()
        req = urllib.request.Request(f"{SINA_KLINE_URL}?{qs}", headers=SINA_UA)
        with urllib.request.urlopen(req, timeout=20) as resp:
            text = resp.read().decode("utf-8", "ignore")
        start, end = text.find("["), text.rfind("]")
        if start < 0 or end <= start:
            return []
        try:
            items = json.loads(text[start:end + 1])
        except ValueError:
            return []
        rows: list[dict] = []
        for item in items or []:
            dt = _parse_dt(item.get("day"))
            if dt is None:
                continue
            try:
                rows.append({
                    "symbol": symbol,
                    "datetime": dt,
                    "open": float(item["open"]),
                    "high": float(item["high"]),
                    "low": float(item["low"]),
                    "close": float(item["close"]),
                    "volume": float(item["volume"]) / 100.0,
                    "amount": float(item.get("amount") or 0.0),
                })
            except (KeyError, TypeError, ValueError):
                continue
        return rows

    def get_minute(
        self,
        symbols: list[str],
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        asset_type: str = "stock",  # noqa: ARG002 — 东财 secid 规则已覆盖各资产
        freq: str = "1m",
        on_chunk_done=None,
    ) -> pl.DataFrame:
        if not symbols:
            return pl.DataFrame(schema=_SCHEMA)
        if self._pool is None:
            raise RuntimeError("em_minute provider 已关闭")

        klt = _FREQ_KLT.get((freq or "1m").lower(), 1)
        start_dt = _parse_dt(start_time)
        end_dt = _parse_dt(end_time)

        # 东财分时只能取当日; 请求窗口完全落在历史日时直接返回空, 由本地 parquet 兜底。
        today = datetime.now().date()
        if end_dt is not None and end_dt.date() < today:
            return pl.DataFrame(schema=_SCHEMA)

        chunks = [symbols[i:i + _CHUNK] for i in range(0, len(symbols), _CHUNK)]
        frames: list[pl.DataFrame] = []
        done = 0
        for chunk in chunks:
            futures = {self._pool.submit(self._fetch, s, klt): s for s in chunk}
            rows: list[dict] = []
            for fut, sym in futures.items():
                try:
                    rows.extend(fut.result())
                except Exception as exc:  # noqa: BLE001 — 单只失败不拖垮整批
                    logger.warning("em_minute fetch %s failed: %s: %s",
                                   sym, type(exc).__name__, exc)
            if rows:
                frames.append(pl.DataFrame(rows, schema_overrides=_SCHEMA))
            done += 1
            if on_chunk_done:
                on_chunk_done(done, len(chunks))

        if not frames:
            return pl.DataFrame(schema=_SCHEMA)
        df = pl.concat(frames, how="vertical_relaxed")
        if start_dt is not None:
            df = df.filter(pl.col("datetime") >= start_dt)
        if end_dt is not None:
            df = df.filter(pl.col("datetime") <= end_dt)
        return df.unique(subset=["symbol", "datetime"], keep="last").sort(["symbol", "datetime"])


def _json_loads(raw: bytes) -> dict:
    import json
    return json.loads(raw.decode("utf-8", "ignore"))
