"""美股看盘数据 (东方财富美股接口; 日K 失败时用 TickFlow 兜底)。

为什么单独一个模块而不复用 A 股链路:
- A 股的分区仓库、enriched 管线、涨跌停/竞价/概念板块全是 A 股口径, 美股没有对应物;
- 本模块只读外部接口、不落 parquet, 不碰 data/ 下任何分区, 因此可以随时整块删掉。

口径与坑 (均为实测):
- secid 前缀: 105=NASDAQ, 106=NYSE, 107=AMEX/Arca, 100=指数。
- `stock/get` 返回的是整数放大值, 需除以 10**f59; 加 `fltt=2&invt=2` 后直接是浮点,
  本模块统一走 fltt=2, 避免两套缩放逻辑。
- 涨跌幅不要用 f170: 它在 `stock/get` 里是 0.01% 单位 (92 = 0.92%), 在 `clist` 里又是
  百分比 (f3)。统一用 (price/prev_close - 1) * 100 自己算。
- `clist` 的 pz 硬上限是 100, 传 6000 也只回 100 条。涨跌家数因此用「按涨跌幅降序
  二分找零轴」, 56 页只需约 11 次请求; 结果放后台线程刷新, 不阻塞首屏。
- 只取 `m:105+t:1,m:106+t:1,m:107+t:1` (仅股票, 5541 只); 不加 t:1 会把权证/ETF/
  优先股一起算进来 (13887 只), 涨幅榜会被 GGROW 这类权证占满。
- 指数没有成交额 (f6 返回 "-"), 别对它求和。
"""

from __future__ import annotations

import http.client
import io
import json
import logging
import re
import socket
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo

from app.services import us_intraday_curve

logger = logging.getLogger(__name__)

US_TZ = ZoneInfo("America/New_York")

_PUSH2 = "https://push2.eastmoney.com/api/qt"
_PUSH2HIS = "https://push2his.eastmoney.com/api/qt"
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Referer": "https://quote.eastmoney.com/",
    "Accept": "*/*",
}

# 腾讯美股通道。选它是因为实测它是三家里唯一能给「分钟线 + 当日实时日K」的:
# 东财 push2his 对本机整条不可达 (A股也一样), TickFlow 免费档只到已收盘日且无成交额。
_TX_QUOTE = "https://qt.gtimg.cn/q="
_TX_MINUTE = "https://web.ifzq.gtimg.cn/appstock/app/usMinute/query"
_TX_DAILY = "https://web.ifzq.gtimg.cn/appstock/app/usfqkline/get"
_TX_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Referer": "https://gu.qq.com/",
    "Accept": "*/*",
}

# 美股连续交易时段 09:30-16:00, 共 390 分钟 (含 09:30 开盘那根)
US_SESSION_MINUTES = 390

# 仅股票 (排除权证/ETF/优先股), 见模块 docstring
_STOCK_FS = "m:105+t:1,m:106+t:1,m:107+t:1"
_PAGE_SIZE = 100
_MARKETS = (105, 106, 107)

_INDEX_TILES: tuple[dict[str, Any], ...] = (
    {"secid": "100.SPX", "code": "SPX", "name": "标普500"},
    {"secid": "100.NDX", "code": "NDX", "name": "纳斯达克100"},
    {"secid": "100.DJIA", "code": "DJIA", "name": "道琼斯"},
    # 东财没有罗素2000指数 (100.RUT 返回 null), 用 IWM 代理, 前端标注
    {"secid": "107.IWM", "code": "IWM", "name": "罗素2000", "proxy": True},
)

# 腾讯日K的指数代码。实测: 指数 (usINX/usNDX/usDJI) 正常回多根, 而 ETF (usSPY/usIWM)
# 只回 1 根、无法算均量 —— 所以量能对比只能落在指数成分股口径上, 罗素2000 (IWM 代理) 缺席。
_TX_INDEX_CODES: dict[str, str] = {
    "SPX": "usINX",
    "NDX": "usNDX",
    "DJIA": "usDJI",
}

# 实时报价用的腾讯代码: 比日K那套多一个 IWM (罗素2000 代理, 腾讯只给 ETF 报价)。
_TX_INDEX_QUOTE: dict[str, str] = {**_TX_INDEX_CODES, "IWM": "usIWM"}

_RANK_FIELDS = "f2,f3,f4,f5,f6,f8,f12,f13,f14,f15,f16,f17,f18,f20,f21,f124"

_INDEX_SECIDS: dict[str, str] = {t["code"]: t["secid"] for t in _INDEX_TILES}

# (规模, 排序字段, 升降序) —— fid: f3 涨跌幅 / f5 成交量 / f6 成交额
_RANK_SPECS: dict[str, tuple[int, str, int]] = {
    "gainers": (30, "f3", 1),
    "losers": (30, "f3", 0),
    "turnover": (30, "f6", 1),
    "volume": (30, "f5", 1),
}

_QUOTE_TTL = 5.0
_RANK_TTL = 10.0
_BREADTH_TTL = 90.0
_KLINE_TTL = 300.0
_INDEX_TTL = 10.0
_em_kline_block_until = 0.0
_tx_kline_block_until = 0.0

_cache: dict[str, tuple[float, Any]] = {}
_cache_lock = threading.Lock()
_secid_cache: dict[str, str] = {}
_breadth_state: dict[str, Any] = {"pending": False, "ts": 0.0, "value": None, "error": None}


class UsMarketError(RuntimeError):
    """外部接口不可用且无缓存可回。"""


def _now() -> float:
    return time.monotonic()


def _cache_get(key: str, ttl: float) -> Any:
    with _cache_lock:
        hit = _cache.get(key)
    if not hit:
        return None
    ts, value = hit
    if _now() - ts > ttl:
        return None
    return value


def _cache_put(key: str, value: Any) -> None:
    with _cache_lock:
        _cache[key] = (_now(), value)


def _cache_peek(key: str) -> Any:
    """读最后一份成功值, 忽略 TTL —— 上游不可用时用它顶上, 避免整块空白。"""
    with _cache_lock:
        hit = _cache.get(key)
    return hit[1] if hit else None


def _http_json(url: str, params: dict[str, Any], *, timeout: float = 12.0) -> dict:
    query = urllib.parse.urlencode(params)
    req = urllib.request.Request(f"{url}?{query}", headers=_HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    if not raw:
        raise UsMarketError(f"empty response: {url}")
    payload = json.loads(raw.decode("utf-8", "replace"))
    if not isinstance(payload, dict):
        raise UsMarketError(f"unexpected payload: {url}")
    return payload


# ===== 东财 push2 可用性治理 =====
# 实测 (2026-11-30): 整机被东财掐时, 所有 /api/qt/* 路径都回
# `RemoteDisconnected: Remote end closed connection without response` —— TCP 建连成功、
# 但服务端在 60~80ms 内直接 EOF, 与参数/路径无关 (同一时刻腾讯 qt.gtimg.cn 正常 200)。
# 典型的按 IP 限流/风控: 我们每 60s 扫一遍全市场 56 页 × 8 并发 = 每小时约 3,400 次分页。
#
# 因此这里做三件事, 而不是把异常直接抛给上层:
#   1) 单请求重试 (抖动型重置重试一次就过);
#   2) 连续失败进冷却, 冷却期内直接短路 —— 否则每轮 overview 会同时打 13 个区块 × 3 次,
#      在已经被限流时把响应时间从 0.1s 拖到几十秒, 还越打越死;
#   3) 冷却期不是死等: 指数走腾讯兜底, 其余区块读上一次成功的旧值 (见 _cache_peek)。
_EM_COOLDOWN = 45.0       # 首次短路时长 (秒)
_EM_COOLDOWN_MAX = 600.0  # 反复撞墙时逐步拉长, 不然恢复期也一直被自己打
_EM_FAIL_STREAK = 3       # 连续多少个区块失败才判定「整机被掐」
_em_state = {"streak": 0, "until": 0.0, "cool": _EM_COOLDOWN}
_em_lock = threading.Lock()


def _em_available() -> bool:
    with _em_lock:
        return time.time() >= _em_state["until"]


def _em_ok() -> None:
    with _em_lock:
        _em_state["streak"] = 0
        _em_state["cool"] = _EM_COOLDOWN


def _em_fail() -> None:
    with _em_lock:
        _em_state["streak"] += 1
        # 冷却到点后只让「第一个失败」续期, 避免 13 个区块同时把 until 不断往后推
        if _em_state["streak"] >= _EM_FAIL_STREAK and time.time() >= _em_state["until"]:
            cool = _em_state["cool"]
            _em_state["until"] = time.time() + cool
            _em_state["cool"] = min(cool * 2, _EM_COOLDOWN_MAX)
            logger.warning(
                "us_market: 东财接口连续 %s 次连接重置, 短路 %.0fs",
                _em_state["streak"], cool,
            )


def _is_transient(exc: BaseException) -> bool:
    """连接被对端切断/超时才算瞬时错误; 解析失败、4xx 之类重试没有意义。"""
    if isinstance(exc, (ConnectionResetError, ConnectionAbortedError, http.client.RemoteDisconnected,
                        TimeoutError, socket.timeout)):
        return True
    if isinstance(exc, urllib.error.URLError):
        reason = getattr(exc, "reason", None)
        return isinstance(reason, (ConnectionResetError, ConnectionAbortedError,
                                   TimeoutError, socket.timeout))
    return False


def _em_json(url: str, params: dict[str, Any], *, timeout: float = 12.0, attempts: int = 3) -> dict:
    """东财 JSON 请求: 带重试与熔断。冷却期内立刻失败, 由调用方降级。

    失联态下 (streak 已超阈值) 只探一次: 冷却到点后的第一轮请求相当于健康探测,
    失败就再关一轮, 不该让 13 个区块各自重试 3 次把首屏拖到 10 秒。
    """
    if not _em_available():
        raise UsMarketError("东财接口冷却中 (连续连接重置), 本轮跳过")
    with _em_lock:
        probing = _em_state["streak"] >= _EM_FAIL_STREAK
    if probing:
        attempts = 1
    last: BaseException | None = None
    for i in range(attempts):
        try:
            payload = _http_json(url, params, timeout=timeout)
        except Exception as exc:  # noqa: BLE001 - 下面按类型决定是否重试
            last = exc
            if not _is_transient(exc) or i == attempts - 1:
                break
            time.sleep(0.15 * (2 ** i))
            continue
        _em_ok()
        return payload
    _em_fail()
    raise last if last else UsMarketError(f"eastmoney failed: {url}")


def _data_or_raise(payload: dict, what: str) -> Any:
    data = payload.get("data")
    if data is None:
        raise UsMarketError(f"{what}: data is null (rc={payload.get('rc')})")
    return data


def _num(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _norm_symbol(symbol: str) -> str:
    """AAPL / aapl / AAPL.US → AAPL。"""
    text = str(symbol or "").strip().upper()
    if text.endswith(".US"):
        text = text[:-3]
    return text


def _secid(symbol: str) -> str:
    """代码 → 东财 secid。带前缀的直传, 裸代码按 105/106/107 逐个探测并缓存。"""
    raw = str(symbol or "").strip().upper()
    if "." in raw:
        head, _, tail = raw.partition(".")
        if head.isdigit() and len(head) in (2, 3):
            return raw
        raw = tail if head in ("US", "NASDAQ", "NYSE", "AMEX") else head
    code = _norm_symbol(raw)
    if not code:
        raise UsMarketError("empty symbol")
    index_hit = _INDEX_SECIDS.get(code)
    if index_hit:
        return index_hit
    with _cache_lock:
        hit = _secid_cache.get(code)
    if hit:
        return hit
    for market in _MARKETS:
        candidate = f"{market}.{code}"
        try:
            payload = _em_json(
                f"{_PUSH2}/stock/get",
                {"secid": candidate, "fltt": 2, "invt": 2, "fields": "f58,f43"},
                timeout=8.0,
                attempts=2,
            )
        except Exception:  # noqa: BLE001 - 探测失败继续试下一个市场
            continue
        if payload.get("data"):
            with _cache_lock:
                _secid_cache[code] = candidate
            return candidate
    raise UsMarketError(f"未找到美股代码: {code}")


def _http_text(url: str, *, timeout: float = 12.0, encoding: str = "utf-8") -> str:
    req = urllib.request.Request(url, headers=_TX_HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    if not raw:
        raise UsMarketError(f"empty response: {url}")
    return raw.decode(encoding, "replace")


_tc_code_cache: dict[str, str] = {}


def _tencent_code(symbol: str) -> str:
    """AAPL → usAAPL.OQ。

    腾讯美股接口必须带交易所后缀: 用 `usAAPL` 请求日K只会返回 2 根无意义的
    残缺记录 (2011 年上市首日 + 当日), 换成 `usAAPL.OQ` 才是完整历史。
    后缀从实时报价的 `AAPL.OQ` 里取, 免去自建交易所映射表。
    """
    code = _norm_symbol(symbol)
    if not code:
        raise UsMarketError("empty symbol")
    with _cache_lock:
        hit = _tc_code_cache.get(code)
    if hit:
        return hit
    text = _http_text(f"{_TX_QUOTE}us{urllib.parse.quote(code)}", timeout=8.0, encoding="gbk")
    if '="' not in text:
        raise UsMarketError(f"腾讯未返回 {code} 的报价")
    fields = text.split('="', 1)[1].rstrip('";\n').split("~")
    if len(fields) < 3 or not fields[2]:
        raise UsMarketError(f"腾讯报价缺少交易所后缀: {code}")
    full = f"us{fields[2]}"
    with _cache_lock:
        _tc_code_cache[code] = full
    return full


def _parse_tencent_quote(fields: list[str]) -> dict:
    """腾讯报价字段: 1 名称 / 2 带后缀代码 / 3 现价 / 4 昨收 / 5 开盘 / 6 量 /
    30 逐笔时间 / 31 涨跌额 / 32 涨跌幅 / 33 最高 / 34 最低 / 37 成交额(美元)。"""
    def pick(idx: int) -> str:
        return fields[idx] if idx < len(fields) else ""

    price = _to_float(pick(3))
    prev = _to_float(pick(4))
    change_pct = _to_float(pick(32))
    if change_pct is None and price and prev:
        change_pct = (price / prev - 1) * 100.0
    return {
        "symbol": _norm_symbol(pick(2).split(".")[0]),
        "name": pick(1),
        "price": price,
        "prev_close": prev,
        "open": _to_float(pick(5)),
        "high": _to_float(pick(33)),
        "low": _to_float(pick(34)),
        "volume": _to_float(pick(6)),
        "amount": _to_float(pick(37)),
        "change_pct": change_pct,
        "quote_time": pick(30),
    }


def _to_float(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out and out not in (float("inf"), float("-inf")) else None


def tencent_quote(symbol: str) -> dict | None:
    """单只腾讯实时报价 (含逐笔时间戳), 用于盘中刷新单只标的。"""
    code = _norm_symbol(symbol)
    if not code:
        raise UsMarketError("empty symbol")
    cached = _cache_get(f"txq:{code}", _QUOTE_TTL)
    if cached is not None:
        return cached
    text = _http_text(f"{_TX_QUOTE}us{urllib.parse.quote(code)}", timeout=8.0, encoding="gbk")
    if '="' not in text:
        return None
    fields = text.split('="', 1)[1].rstrip('";\n').split("~")
    if len(fields) < 6:
        return None
    row = _parse_tencent_quote(fields)
    _cache_put(f"txq:{code}", row)
    return row


def _session_minutes() -> list[str]:
    """09:30-16:00 的 390 个分钟标签 (美东墙钟, 不含收盘后的盘后)。"""
    out: list[str] = []
    for idx in range(US_SESSION_MINUTES):
        minutes = 9 * 60 + 30 + idx
        out.append(f"{minutes // 60:02d}:{minutes % 60:02d}")
    return out


def _intraday_from_tencent(code: str) -> dict:
    """当日分时: 腾讯返回 `HHMM 价格 累计量`, 需自己差分出分钟量与成交额。

    累计量差分是唯一可靠的口径 —— 接口不给分钟成交额, 用「分钟内最后价 × 分钟量」
    近似出成交额后累加, 得到的均价与日K的 `成交额/成交量` 一致。
    """
    full = _tencent_code(code)
    payload = _http_json_url(f"{_TX_MINUTE}?code={urllib.parse.quote(full)}", timeout=10.0)
    node = (payload.get("data") or {}).get(full) or {}
    inner = node.get("data") or {}
    rows: list[str] = inner.get("data") or []
    if not rows:
        raise UsMarketError(f"腾讯未返回 {code} 的分时数据")
    raw_date = str(inner.get("date") or "")
    day = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:8]}" if len(raw_date) == 8 else ""
    quote_fields = ((node.get("qt") or {}).get(full)) or []
    quote = _parse_tencent_quote(quote_fields) if quote_fields else {}

    by_time: dict[str, tuple[float, float]] = {}
    for row in rows:
        parts = str(row).split()
        if len(parts) < 3:
            continue
        stamp = parts[0]
        if len(stamp) != 4:
            continue
        price = _to_float(parts[1])
        cum_vol = _to_float(parts[2])
        if price is None or cum_vol is None:
            continue
        by_time[f"{stamp[:2]}:{stamp[2:]}"] = (price, cum_vol)

    bars: list[dict] = []
    prev_cum = 0.0
    cum_amount = 0.0
    last_price = quote.get("prev_close")
    # 只在「已发生的分钟」内补空白: 缺分钟按 0 量、价格沿用前一分钟, 让均价线连续;
    # 但不能补到收盘, 否则盘中会画出一条平到 15:59 的假尾巴。
    minutes = _session_minutes()
    happened = [idx for idx, minute in enumerate(minutes) if minute in by_time]
    if not happened:
        raise UsMarketError(f"{code} 分时为空")
    for minute in minutes[: happened[-1] + 1]:
        hit = by_time.get(minute)
        if hit is None:
            price = last_price
            volume = 0.0
        else:
            price, cum = hit
            volume = max(0.0, cum - prev_cum)
            prev_cum = cum
            last_price = price
        if price is None:
            continue
        amount = price * volume
        cum_amount += amount
        total_volume = prev_cum
        bars.append({
            "time": minute,
            "datetime": f"{day} {minute}" if day else minute,
            "price": round(price, 4),
            "volume": round(volume, 2),
            "amount": round(amount, 2),
            "avg": round(cum_amount / total_volume, 4) if total_volume > 0 else round(price, 4),
            "cum_volume": round(total_volume, 2),
            "cum_amount": round(cum_amount, 2),
        })
    if not bars:
        raise UsMarketError(f"{code} 分时为空")

    prices = [b["price"] for b in bars]
    prev_close = quote.get("prev_close")
    last = bars[-1]
    pct = (last["price"] / prev_close - 1) * 100.0 if prev_close else None
    return {
        "symbol": code,
        "name": quote.get("name") or "",
        "date": day,
        "prev_close": prev_close,
        "open": prices[0],
        "high": max(prices),
        "low": min(prices),
        "price": last["price"],
        "change_pct": round(pct, 4) if pct is not None else None,
        "change": round(last["price"] - prev_close, 4) if prev_close else None,
        "volume": last["cum_volume"],
        "amount": last["cum_amount"],
        "avg": last["avg"],
        "bars": bars,
        "source": "tencent",
        "quote_time": quote.get("quote_time") or "",
        "total_minutes": len(bars),
    }


def intraday(symbol: str) -> dict:
    """当日分时 (美股 390 分钟)。盘中缓存 3s, 收盘后不再变化缓存 60s。"""
    code = _norm_symbol(symbol)
    if not code:
        raise UsMarketError("empty symbol")
    state = market_state()
    ttl = 3.0 if state.get("state") == "open" else 60.0
    cached = _cache_get(f"min:{code}", ttl)
    if cached is not None:
        return cached
    out = _intraday_from_tencent(code)
    out["market"] = state
    _cache_put(f"min:{code}", out)
    return out


def _http_json_url(url: str, *, timeout: float = 12.0) -> dict:
    """腾讯部分接口直接返回 JSON, 少数会包一层 jsonp 前缀, 这里统一剥掉。"""
    text = _http_text(url, timeout=timeout)
    body = text.strip()
    if not body.startswith("{"):
        start = body.find("{")
        if start < 0:
            raise UsMarketError(f"非 JSON 响应: {url}")
        body = body[start:]
    payload = json.loads(body)
    if not isinstance(payload, dict):
        raise UsMarketError(f"unexpected payload: {url}")
    return payload


def _quote_row(row: dict) -> dict:
    price = _num(row.get("f2"))
    prev = _num(row.get("f18"))
    change_pct = None
    if price is not None and prev:
        change_pct = (price / prev - 1.0) * 100.0
    return {
        "symbol": str(row.get("f12") or ""),
        "name": str(row.get("f14") or ""),
        "market": _market_label(row.get("f13")),
        "price": price,
        "change_pct": change_pct,
        "change": _num(row.get("f4")),
        "open": _num(row.get("f17")),
        "high": _num(row.get("f15")),
        "low": _num(row.get("f16")),
        "prev_close": prev,
        "volume": _num(row.get("f5")),
        "amount": _num(row.get("f6")),
        "turnover_rate": _num(row.get("f8")),
        "market_cap": _num(row.get("f20")),
        "float_market_cap": _num(row.get("f21")),
        "quote_ts": _num(row.get("f124")),
    }


def _market_label(market: Any) -> str:
    return {105: "NASDAQ", 106: "NYSE", 107: "AMEX/Arca", 100: "INDEX"}.get(
        int(market) if isinstance(market, (int, float)) else -1, "US"
    )


def market_state(now: datetime | None = None) -> dict:
    """美东时间口径的粗略盘口状态 (不含节假日与半日市)。"""
    now = (now or datetime.now(US_TZ)).astimezone(US_TZ)
    minutes = now.hour * 60 + now.minute
    weekend = now.weekday() >= 5
    if weekend:
        state, label = "closed", "周末休市"
    elif minutes < 4 * 60:
        state, label = "closed", "休市"
    elif minutes < 9 * 60 + 30:
        state, label = "pre", "盘前"
    elif minutes < 16 * 60:
        state, label = "open", "盘中"
    elif minutes < 20 * 60:
        state, label = "post", "盘后"
    else:
        state, label = "closed", "休市"
    return {
        "state": state,
        "label": label,
        "et_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "et_date": now.date().isoformat(),
    }


def _scan_ttl(live: float, closed: float) -> float:
    """休市时放宽缓存。

    全市场扫描是 56 页 × 8 并发, 每 60s 一轮 = 每小时约 3,400 次分页请求。周末/夜里
    数据根本不动, 继续按 60s 扫既拿不到新信息, 又最容易触发东财的按 IP 限流
    (2026-11-30 整机被掐即发生在周末)。盘中仍按 live 的秒级口径。
    """
    return live if market_state()["state"] in ("open", "post") else closed


def quotes(symbols: list[str]) -> list[dict]:
    codes = [c for c in (_norm_symbol(s) for s in symbols) if c]
    if not codes:
        return []
    key = "quotes:" + ",".join(sorted(codes))
    cached = _cache_get(key, _QUOTE_TTL)
    if cached is not None:
        return cached
    secids = ",".join(_secid(c) for c in codes)
    payload = _em_json(
        f"{_PUSH2}/ulist.np/get",
        {"secids": secids, "fltt": 2, "invt": 2, "fields": _RANK_FIELDS},
    )
    data = _data_or_raise(payload, "quotes")
    rows = [_quote_row(r) for r in (data.get("diff") or [])]
    _cache_put(key, rows)
    return rows


def _indices_from_eastmoney() -> list[dict]:
    secids = ",".join(t["secid"] for t in _INDEX_TILES)
    payload = _em_json(
        f"{_PUSH2}/ulist.np/get",
        {"secids": secids, "fltt": 2, "invt": 2, "fields": _RANK_FIELDS},
    )
    data = _data_or_raise(payload, "indices")
    by_code = {str(r.get("f12") or ""): r for r in (data.get("diff") or [])}
    out: list[dict] = []
    for tile in _INDEX_TILES:
        row = by_code.get(tile["code"])
        if not row:
            continue
        item = _quote_row(row)
        item["code"] = tile["code"]
        item["name"] = tile["name"]
        item["proxy"] = bool(tile.get("proxy"))
        out.append(item)
    return out


def _indices_from_tencent() -> list[dict]:
    """腾讯兜底: 一次请求拿四只, 字段口径与东财版对齐, 前端无需分支。

    腾讯代码是 usINX (标普) / usNDX (纳指100) / usDJI (道指) / usIWM (罗素2000 代理),
    与 _TX_INDEX_CODES 同一套映射; 只用实时报价, 不碰日K。
    """
    wanted = {tile["code"]: _TX_INDEX_QUOTE[tile["code"]] for tile in _INDEX_TILES}
    text = _http_text(f"{_TX_QUOTE}{','.join(wanted.values())}", timeout=8.0, encoding="gbk")
    rows: dict[str, dict] = {}
    for line in text.splitlines():
        if '="' not in line:
            continue
        key = line.split("=", 1)[0].strip().removeprefix("v_")
        fields = line.split('="', 1)[1].rstrip('";').split("~")
        if len(fields) < 33:
            continue
        rows[key] = _parse_tencent_quote(fields)
    out: list[dict] = []
    for tile in _INDEX_TILES:
        row = rows.get(wanted[tile["code"]])
        if not row:
            continue
        item = dict(row)
        item["code"] = tile["code"]
        item["name"] = tile["name"]
        item["proxy"] = bool(tile.get("proxy"))
        item["market"] = "AMEX/Arca" if tile.get("proxy") else "INDEX"
        item["source"] = "tencent"
        out.append(item)
    if not out:
        raise UsMarketError("腾讯指数报价为空")
    return out


def indices() -> list[dict]:
    """四大指数: 东财 → 腾讯 → 上次成功值, 三级降级。

    东财被限流时本机整条 /api/qt 不通, 只靠它会让首行四张指数卡与侧栏行情一起空白,
    而这四只腾讯一直稳定提供, 因此把腾讯作为第二源而不是让页面直接报错。
    """
    cached = _cache_get("indices", _scan_ttl(_INDEX_TTL, 60.0))
    if cached is not None:
        return cached
    last_exc: Exception | None = None
    for source in (_indices_from_eastmoney, _indices_from_tencent):
        try:
            out = source()
        except Exception as exc:  # noqa: BLE001 - 逐个源降级
            last_exc = exc
            logger.warning("us indices %s failed: %s", source.__name__, exc)
            continue
        if out:
            _cache_put("indices", out)
            return out
    stale = _cache_peek("indices")
    if stale:
        logger.warning("us indices: 全部数据源失败, 返回上次成功值 (%s 只)", len(stale))
        return stale
    raise last_exc or UsMarketError("indices unavailable")


def _rank_page(page: int, size: int, fid: str, order: int) -> tuple[int, list[dict]]:
    payload = _em_json(
        f"{_PUSH2}/clist/get",
        {
            "pn": page,
            "pz": size,
            "po": order,
            "np": 1,
            "fltt": 2,
            "invt": 2,
            "fid": fid,
            "fs": _STOCK_FS,
            "fields": _RANK_FIELDS,
        },
    )
    data = _data_or_raise(payload, f"rank:{fid}")
    return int(data.get("total") or 0), list(data.get("diff") or [])


# 榜单过滤门槛: 美股 5541 只里大量是仙股 (价格 0.0001、成交额几万美元),
# 不过滤的涨幅榜会被 +162% 的 $1 级个股占满, 对看盘没有信息量。
_MIN_PRICE = 1.0
_MIN_AMOUNT = 2_000_000.0  # 东财美股 amount 单位是美元 (实测 NVDA 74.9M 股 × ~147 ≈ 1.11e10)

# 情绪动量取样阈值 —— 极端涨跌幅榜几乎被微盘股占满, 必须过滤掉才能读出主流资金强弱。
# 实测 (2026-11-27): 涨幅榜前 20 只市值中位数仅 0.03B, 前 10 均值 +64%, 而按下面
# 阈值过滤后涨榜剩 42 只、中位数 +10.3%, 才是「强势股」而不是「妖股」的温度。
_SENTIMENT_MIN_CAP = 2e9        # 总市值 ≥ 20 亿美元
_SENTIMENT_MIN_AMOUNT = 2e7     # 成交额 ≥ 2000 万美元
_SENTIMENT_PAGES = 4            # 候选 400 条, 过滤后实测涨榜 40+ / 跌榜 10+
_SENTIMENT_SIDE = 20            # 每侧取前 20 只算中位数
_SENTIMENT_MIN_SAMPLE = 3       # 不足 3 只判为样本不足, 该维按中性处理
_SENTIMENT_TTL = 60.0


def _pct_median_by_cap(order: int) -> tuple[float | None, int]:
    """单侧 (涨/跌) 取样: 从全市场行里筛中大盘 + 有量, 取最极端的 N 只算中位数。

    原来是「翻 4 页榜单再筛」, 因为东财全量要 56 次分页; 现在全量一次到手, 直接在
    6,000 只里筛比只翻 400 条更准 —— 后者可能把排在第 500 位的强势中盘股漏掉。
    """
    try:
        rows = _all_market_rows()
    except Exception as exc:  # noqa: BLE001 - 取样失败按空样本处理
        logger.warning("us sentiment sample failed: %s", exc)
        return None, 0

    picked: list[float] = []
    for r in rows:
        pct = _num(r.get("f3"))
        if pct is None:
            continue
        # 涨榜只收涨、跌榜只收跌: 旧实现靠「降序榜单第一页」天然保证这点, 换成
        # 全量排序后必须显式过滤, 否则全市场普跌时涨榜会拿一堆绿盘当中位数
        if order == 1 and pct <= 0:
            continue
        if order == 0 and pct >= 0:
            continue
        if (_num(r.get("f20")) or 0.0) < _SENTIMENT_MIN_CAP:
            continue
        if (_num(r.get("f6")) or 0.0) < _SENTIMENT_MIN_AMOUNT:
            continue
        picked.append(pct)
    picked.sort(reverse=(order == 1))
    picked = picked[:_SENTIMENT_SIDE]
    if len(picked) < _SENTIMENT_MIN_SAMPLE:
        return None, len(picked)
    return float(median(picked)), len(picked)


def sentiment_sample() -> dict:
    """大中盘动量取样, 供情绪雷达「动量」维使用。

    为什么不能直接用涨幅榜均值: 极端涨跌幅榜被微盘股占满 (实测前 20 只市值中位数
    0.03B、前 10 均值 +64%), 均值只反映少数妖股。按市值/成交额过滤后再取**中位数**
    (双重抗极端), 指标才代表主流资金的强弱分化。
    """
    cached = _cache_get("sentiment", _SENTIMENT_TTL)
    if cached is not None:
        return cached
    gain, n_gain = _pct_median_by_cap(1)
    lose, n_lose = _pct_median_by_cap(0)
    if n_gain == 0 and n_lose == 0:
        # 两侧都没取到样本 (通常是上游整条失败, 单页异常已被吞成空页)。此时若照常返回
        # 全 None, 情绪雷达会把「动量」维画在正中, 看起来像「横盘」—— 那是编出来的读数,
        # 宁可按区块失败降级 (前端显示该项缺失), 也不发布假的中性值。
        raise UsMarketError("情绪取样两测均无样本 (榜单接口不可用)")
    mid = (gain + lose) / 2 if gain is not None and lose is not None else None
    out = {
        "gain_pct": None if gain is None else round(gain, 2),
        "lose_pct": None if lose is None else round(lose, 2),
        "mid_pct": None if mid is None else round(mid, 2),
        "n_gain": n_gain,
        "n_lose": n_lose,
        "min_market_cap": _SENTIMENT_MIN_CAP,
        "min_amount": _SENTIMENT_MIN_AMOUNT,
    }
    _cache_put("sentiment", out)
    return out


_VOLUME_TTL = 60.0
# 与 A 股看板同口径: 63 个交易日 ≈ 一个季度。A 股那边 250 日基准会让指标长期
# 喊「缩量」(见 turnover_baseline 模块 docstring), 美股同样存在中枢漂移, 且
# 一年前的成交股数还混着拆股/指数调整前的口径, 故两边统一取季度。
_VOLUME_BASELINE_DAYS = 63
# 日K 请求条数: 63 个基准日 + 当日 + 余量
_VOLUME_KLINE_COUNT = _VOLUME_BASELINE_DAYS + 10


def _session_progress(state: dict) -> float:
    """已过连续交易时段的百分比 (0-100)。

    只表达「钟表时间走了多少」, 不做任何量能折算 —— 折算交给
    `us_intraday_curve` 用历史累积占比曲线完成。原实现把这段线性进度当成
    量能分母直接去除, 等于假设 390 分钟均匀成交; 而美股开盘第一分钟 (含
    集合竞价 + market-on-open) 就占全天 20~36%, 线性折算在早盘会高估 2~4 倍。
    """
    if state.get("state") == "pre":
        return 0.0
    if state.get("state") != "open":
        return 100.0
    now = datetime.now(US_TZ)
    elapsed = (now.hour * 60 + now.minute) - (9 * 60 + 30)
    clamped = max(0.0, min(float(US_SESSION_MINUTES), float(elapsed)))
    return round(clamped / US_SESSION_MINUTES * 100, 1)


def _tencent_index_volumes(full: str, count: int = _VOLUME_KLINE_COUNT) -> list[tuple[str, float]]:
    """腾讯指数日K的 (日期, 成交股数)。指数代码不接受交易所后缀, 直接 usINX/usNDX/usDJI。"""
    payload = _http_json_url(f"{_TX_DAILY}?param={full},day,,,{count},hfq", timeout=15.0)
    node = (payload.get("data") or {}).get(full) or {}
    rows = node.get("day") or node.get("qfqday") or []
    out: list[tuple[str, float]] = []
    for row in rows:
        if not isinstance(row, list) or len(row) < 6:
            continue
        try:
            vol = float(row[5])
        except (TypeError, ValueError):
            continue
        if vol > 0:
            out.append((str(row[0])[:10], vol))
    return out


def _tx_index_session(full: str) -> dict:
    """从指数分时推断当日「已交易分钟数」, 用来识别半日市。

    分时永远是 391 根 (09:30-16:00 的固定框架), 半日市 (感恩节次日等) 13:00 之后
    价格与累计量都不再变化。固定按 390 分钟折算 pace, 会让半日市的量能越算越缩,
    所以取「累计量最后一次变化的分钟」作为真实进度。
    """
    payload = _http_json_url(f"{_TX_MINUTE}?code={full}", timeout=10.0)
    node = (payload.get("data") or {}).get(full) or {}
    block = node.get("data") or {}
    if not isinstance(block, dict):
        return {}
    rows = block.get("data") or []
    last_change = 0
    prev: float | None = None
    for idx, row in enumerate(rows):
        parts = str(row).split()
        if len(parts) < 3:
            continue
        try:
            cum = float(parts[2])
        except (TypeError, ValueError):
            continue
        if prev is None or cum != prev:
            last_change = idx
        prev = cum
    if not rows:
        return {}
    return {"minutes": last_change + 1}


def _session_info() -> dict:
    """当日交易进度 + 半日市判定, 供量能与换手/量比统计共用。

    半日市 (感恩节次日等) 只交易到 13:00, 但钟表时间照走到 16:00。若不修正, 量能
    节奏倍数会被系统性低估近一半, 量比也会被读成「全市场缩量」。
    """
    state = market_state()
    pct = _session_progress(state)
    errors: dict[str, str] = {}
    minutes: int | None = None
    try:
        minutes = _tx_index_session(_TX_INDEX_CODES["SPX"]).get("minutes")
    except Exception as exc:  # noqa: BLE001 - 探测失败退回按钟表时间
        errors["session"] = str(exc)
    half_day = False
    # 只在「当天真的有交易」时判定: 周末/盘后隔夜 state=closed, 分时量还是上一交易日的;
    # 若照旧按钟表进度 (100%) 与分钟数据比对, 会把周五半日市在周末误报成「已过 54%」。
    if state.get("state") in ("open", "post") and minutes and minutes < US_SESSION_MINUTES - 30:
        milestone = minutes / US_SESSION_MINUTES * 100
        # 只有「钟表进度明显跑在成交量进度前面」才是半日市: 盘中 10 点时量本来就没
        # 走完, 光看 minutes < 390 会把每个正常交易日都判成半日市。
        if pct - milestone >= 15:
            half_day = True
            pct = round(milestone, 1)
    return {"state": state, "pct": pct, "minutes": minutes, "half_day": half_day, "errors": errors}


def volume_stats() -> dict:
    """指数成交量 vs 近 63 个交易日中位量 —— 对应 A 股看板的「量能水位」。

    口径是**指数成分股成交股数合计**, 不是成交额: 美股没有免费的全市场成交额汇总,
    而指数成交量已足以表达参与度。罗素2000 (IWM) 缺席 —— 它是 ETF, 腾讯只回 1 根
    日K, 算不出均量。

    **分子分母必须同源 (都用腾讯)**: 东财 100.NDX 的 f5 实测是纳斯达克综合的量级
    (47 亿股, 与腾讯 usIXIC 吻合), 拿它去比腾讯 usNDX 的 18 亿均量会得出 2.6 倍的
    假放量。宁可接受腾讯免费档几分钟的延迟, 也不能混口径。

    基准窗口与统计量都与 A 股统一 (63 个交易日 / 中位): 期权到期日、指数调整日的
    单日巨量会把均量抬高, 之后两三周都被误读成缩量; 中位数抗这种单日尖峰。

    盘中额外给出 `pace_ratio` (节奏倍数): 分母不是「时间进度」而是「该时点的历史
    典型累计占比」(见 `us_intraday_curve`)。线性折算在开盘 30 分钟内会高估 2~4 倍,
    让三个指数同一天分化出 2 倍差距 —— 那是开盘集中度差异, 不是量能差异。
    曲线尚未积累够样本时 `pace_ratio` 为 None, 只并排给 ratio 与 session_pct,
    绝不拿线性折算顶替。
    """
    cached = _cache_get("volume_stats", _scan_ttl(_VOLUME_TTL, 300.0))
    if cached is not None:
        return cached

    info = _session_info()
    state = info["state"]
    pct = info["pct"]
    half_day = info["half_day"]
    session = {"minutes": info["minutes"]}
    errors: dict[str, str] = dict(info["errors"])
    # 曲线可用时用它折算; 半日市按真实结束分钟取 share (曲线本身是全日的)
    curve_ok = us_intraday_curve.available()
    if half_day and session.get("minutes"):
        eff_seq = float(session["minutes"])
    else:
        eff_seq = us_intraday_curve.seq_now(datetime.now(US_TZ))
    items: list[dict] = []
    from app.services.market_emotion import is_us_early_close

    for code, full in _TX_INDEX_CODES.items():
        name = next((t["name"] for t in _INDEX_TILES if t["code"] == code), code)
        try:
            rows = _tencent_index_volumes(full)
        except Exception as exc:  # noqa: BLE001 - 单个指数失败不影响其余
            errors[code] = str(exc)
            continue
        if len(rows) < 20:
            errors[code] = f"历史样本不足 ({len(rows)})"
            continue
        bar_date, volume = rows[-1]
        hist = [v for _, v in rows[:-1]][-_VOLUME_BASELINE_DAYS:]
        # 中位而非均值: 与 A 股同期基准同口径, 抗单日巨量尖峰
        baseline = median(hist)
        if baseline <= 0 or volume <= 0:
            continue
        # 最新 bar 不是当日 (周末/节假日) 时它已是完整交易日, 进度按 100% 算
        is_today = bar_date == state["et_date"]
        ratio = volume / baseline
        if is_today:
            # 当日半日市以分时实测分钟数 (_session_info) 为准, 不拿日历规则覆盖盘中判断
            item_half = half_day
            eff_seq = float(session["minutes"]) if (half_day and session.get("minutes")) else us_intraday_curve.seq_now(datetime.now(US_TZ))
            if curve_ok:
                p = us_intraday_curve.pace(ratio, eff_seq, code)
                pace_val, share_val = p["pace"], p["share"]
            else:
                pace_val, share_val = None, None
        else:
            # 已收盘的历史 bar: 半日市 (感恩节次日/平安夜/7月3日) 全天量天生只有半日,
            # 直接拿它比「全天中位量」会被读成缩量 (2026-12-24 实测 ratio 0.35~0.48)。
            # 用 13:00 时的典型累计占比把半日累计量还原成全天等效, 再与中位量比。
            item_half = bool(is_us_early_close(bar_date))
            if item_half:
                hs = us_intraday_curve.cum_share(us_intraday_curve.HALF_DAY_MINUTES, code)
                if hs is not None and 0.3 < hs < 1.0:
                    pace_val, share_val = round(ratio / hs, 3), None
                else:
                    pace_val, share_val = round(ratio, 3), 1.0
            else:
                # 已收盘: 全天量 ÷ 中位量 就是节奏本身
                pace_val, share_val = round(ratio, 3), 1.0
        items.append({
            "code": code,
            "name": name,
            "date": bar_date,
            "is_today": is_today,
            "half_day": item_half,
            "volume": volume,
            "baseline": round(baseline, 1),
            "days": len(hist),
            "ratio": round(ratio, 3),
            "pace_ratio": pace_val,
            "typical_share": None if share_val is None else round(share_val * 100, 1),
        })

    ratios = sorted(i["pace_ratio"] if i["pace_ratio"] is not None else i["ratio"] for i in items)
    mid_ratio = ratios[len(ratios) // 2] if ratios else None
    # 以「实际有没有用曲线折算」为准, 而不是「曲线是否可用」: 收盘后 pace 就是
    # 全天量÷中位量, 与曲线无关, 此时不该标成 curve。
    used_curve = curve_ok and any(
        i["pace_ratio"] is not None and i["is_today"] for i in items
    )
    out = {
        "as_of": datetime.now(US_TZ).isoformat(timespec="seconds"),
        "state": state["state"],
        "session_pct": pct,
        "session_minutes": session.get("minutes"),
        # 当日半日市, 或回看的最后一根 bar 是半日市 (此时已按 13:00 累计占比还原全天等效)
        "half_day": bool(half_day or any(i.get("half_day") for i in items)),
        "baseline_days": _VOLUME_BASELINE_DAYS,
        "basis": "指数成分股成交股数合计",
        "items": items,
        "avg_ratio": None if mid_ratio is None else round(mid_ratio, 3),
        "pace_basis": "curve" if used_curve else None,
        "curve": us_intraday_curve.curve_meta(),
        "errors": errors,
    }
    _cache_put("volume_stats", out)
    return out


# 与 _all_market_rows 的 60s 缓存对齐: 涨跌统计/换手量比本来就是那份全量快照的派生物,
# 自己的 TTL 更长只会让这两张卡比底层数据更旧 (盘中最多滞后 2 分钟), 而请求量不变。
_ACTIVITY_TTL = 60.0
_TURNOVER_HIGH = 5.0      # 换手率 ≥5% 记「高换手」
_VOL_RATIO_HIGH = 1.5     # 量比 ≥1.5 记「放量」
_VOL_RATIO_LOW = 0.7      # 量比 ≤0.7 记「缩量」
_TREND_STRONG = 20.0      # 60日涨幅 ≥20% 记「强涨」
_TREND_DEEP = -20.0
_TREND_BUCKETS: tuple[tuple[float, float], ...] = (
    (-1e9, -30.0), (-30.0, -15.0), (-15.0, 0.0),
    (0.0, 15.0), (15.0, 30.0), (30.0, 1e9),
)


def _median(vals: list[float]) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


# ===== 全市场行情: 腾讯主源, 东财降级 =====
# 2026-11-30 起东财 push2 (clist / ulist) 对本机整段 RST, 而腾讯批量报价一次可带
# 120 只、0.2s 返回, 字段还比东财更全 (成交额 f6 / 换手率 f8 / 总股本 / 流通股本都在)。
# 因此全市场扫描改以腾讯为主源; 东财那套分页逻辑整体保留为兜底。
# 两者输出统一成东财的 f 字段字典, 下游 activity_stats / dispatch_stats / ranking
# 一行都不用改 —— 换源不该让「口径」跟着变两次。

_TX_BATCH_SIZE = 120
_TX_BATCH_WORKERS = 6
# 腾讯美股报价字段下标 (自 0 起, 已逐只与日K、股本交叉核对):
#   2 带后缀代码 3 现价 4 昨收 5 开盘 6 量 30 时间 31 涨跌额 32 涨跌幅
#   33 最高 34 最低 35 币种 36 量(重复) 37 成交额(美元) 38 换手率% 39 市盈率
#   62 总股本 63 流通股本
_TX_FULL, _TX_PRICE, _TX_PREV, _TX_OPEN, _TX_VOL = 2, 3, 4, 5, 6
_TX_TS, _TX_CHG, _TX_PCT, _TX_HIGH, _TX_LOW = 30, 31, 32, 33, 34
_TX_AMOUNT, _TX_TURNOVER = 37, 38
_TX_TOTAL_SH, _TX_FLOAT_SH = 62, 63
# 交易所后缀 → 东财市场代码, 只为把 f13 填对 (前端用它显示 NASDAQ/NYSE/AMEX)
_TX_MARKET_CODE = {"OQ": 105, "N": 106, "AM": 107}

_UNIVERSE_TTL = 43200.0   # 名单 12h 一次: 成分变动以天计, 且这份表 2.3MB / 8s
_UNIVERSE_MIN = 1000      # 低于这个数说明接口返回了残缺页, 宁可沿用旧表也不要缩水
_UNIVERSE_TIMEOUT = 10.0  # 单次抓取上限: 2.3MB 正常 ~8s; 超时太久会把首屏拖过前端 30s 上限
_UNIVERSE_FAIL_COOLDOWN = 120.0  # 失败后 2 分钟内不再重试, 避免 7 个区块轮流等满超时
_UNIVERSE_DISK_REL = "us_cache/universe.json"
_universe_state: dict[str, Any] = {
    "ts": 0.0, "value": None, "source": None,
    "fail_until": 0.0, "last_error": None, "disk_loaded": False,
}
_universe_lock = threading.Lock()
_NASDAQ_SCREENER = (
    "https://api.nasdaq.com/api/screener/stocks"
    "?tableonly=true&limit=10000&offset=0&download=true"
)
_NASDAQ_HEADERS = {
    "User-Agent": _HEADERS["User-Agent"],
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.nasdaq.com/",
}


def _http_json_headers(url: str, headers: dict[str, str], *, timeout: float = 20.0) -> Any:
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    if not raw:
        raise UsMarketError(f"empty response: {url}")
    return json.loads(raw.decode("utf-8", "replace"))


def _universe_disk_path():
    """名单快照路径 (data/us_cache/universe.json)。取不到配置时返回 None (只走内存)。"""
    try:
        from app.config import settings

        return settings.data_dir / _UNIVERSE_DISK_REL
    except Exception:  # noqa: BLE001 - 测试/无配置环境降级为纯内存
        return None


def _load_universe_disk() -> tuple[list[str], float, str] | None:
    path = _universe_disk_path()
    if path is None:
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        codes = [str(c).strip().upper() for c in payload.get("codes") or [] if str(c).strip()]
        if len(codes) < _UNIVERSE_MIN:
            return None
        return codes, float(payload.get("ts") or 0.0), str(payload.get("source") or "disk")
    except (OSError, ValueError, TypeError):
        return None


def _save_universe_disk(codes: list[str], source: str) -> None:
    """把名单落盘: 重启后即使 Nasdaq 暂时不可达也能直接用上一份完整名单。"""
    path = _universe_disk_path()
    if path is None:
        return
    try:
        if not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps({"ts": time.time(), "source": source, "codes": codes}),
            encoding="utf-8",
        )
        tmp.replace(path)
    except OSError as exc:
        logger.warning("us_market: 名单快照写入失败: %s", exc)


_NASDAQTRADER_FILES = (
    "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt",
    "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt",
)
_TRADER_TIMEOUT = 6.0


def _fetch_nasdaqtrader_universe() -> list[str]:
    """备用名单源: NasdaqTrader 官方证券目录 (nasdaqlisted / otherlisted)。

    2026-12-18 实测: api.nasdaq.com/screener 对本机间歇性断联时, nasdaqtrader.com
    的同口径文件 2.5s 可达, 且自带 ETF/Test Issue 标志, 过滤后 6,221 只 (screener
    过滤后 5,987 只, 同一量级)。作为主源失败后的第一备用; 仍失败才用磁盘快照。
    """
    def fetch(url: str) -> str:
        req = urllib.request.Request(url, headers=_NASDAQ_HEADERS)
        with urllib.request.urlopen(req, timeout=_TRADER_TIMEOUT) as resp:
            return resp.read().decode("utf-8", "replace")

    with ThreadPoolExecutor(max_workers=len(_NASDAQTRADER_FILES)) as pool:
        texts = list(pool.map(fetch, _NASDAQTRADER_FILES))
    codes: set[str] = set()
    for text in texts:
        lines = text.splitlines()
        if not lines:
            continue
        header = lines[0].split("|")
        col = {name.strip(): i for i, name in enumerate(header)}
        if "ETF" not in col or "Test Issue" not in col:
            continue
        for line in lines[1:]:
            if not line.strip() or line.startswith("File Creation Time"):
                continue
            parts = line.split("|")
            if len(parts) < len(header):
                continue
            if parts[col["Test Issue"]].strip() != "N" or parts[col["ETF"]].strip() != "N":
                continue
            sym = parts[0].strip().upper()
            if not re.fullmatch(r"[A-Z]{1,5}(\.[A-Z])?", sym):
                continue
            if len(sym) > 4 and sym.endswith(("W", "U", "R")):
                continue
            codes.add(sym)
    out = sorted(codes)
    if len(out) < _UNIVERSE_MIN:
        raise UsMarketError(f"NasdaqTrader 名单过短: {len(out)}")
    return out


def _fetch_nasdaq_universe() -> list[str]:
    payload = _http_json_headers(_NASDAQ_SCREENER, _NASDAQ_HEADERS, timeout=_UNIVERSE_TIMEOUT)
    rows = ((payload.get("data") or {}).get("rows")) or []
    codes: list[str] = []
    for r in rows:
        sym = str(r.get("symbol") or "").strip().upper()
        if not sym or not (r.get("sector") or "").strip():
            continue
        # SPAC 的权证/权利: 名单里以 `.WS` 这种带点形式出现 (AAC.WS 等 40 余只),
        # 腾讯报价也不认, 留着只会白占批次。真正的分股 BRK.B / BF.B 不受影响。
        if sym.rsplit(".", 1)[-1] in ("WS", "WT", "RT"):
            continue
        if len(sym) > 4 and sym.endswith(("W", "U", "R")):
            continue
        codes.append(sym)
    if len(codes) < _UNIVERSE_MIN:
        raise UsMarketError(f"Nasdaq 名单过短: {len(codes)}")
    return codes


def _us_universe() -> list[str]:
    """全市场股票代码表 (NASDAQ / NYSE / AMEX)。

    名单来自 Nasdaq 官方 screener, 实测 7,372 只 / 2.3MB / ~8s。原表混了 ETF、
    SPAC 的权证(W)/单位(U)/权利(R), 直接进统计会把家数抬高约 1,300 只 —— 这些标的
    几乎不动, 会把「平盘」比例灌水。过滤规则: sector 为空的一律不要 (ETF/优先股),
    长代码去掉 W/U/R 结尾。过滤后 6,039 只, 与东财原口径 5,541 只同一量级,
    实测涨跌比 3.40:1 vs 东财 3.60:1。

    2026-12-18 起加固(上游断联时首页不再被拖死):
    - 成功名单落盘到 data/us_cache/universe.json, 进程重启/冷启动可直接复用;
    - 抓取超时 40s→15s; 失败后 2 分钟内短路(用 fail_until), 不再让 7 个并发区块
      各自等满超时;
    - 单飞锁: 并发请求只放一个去探上游, 其余等结果, 避免重复打 Nasdaq。
    缓存命中也回写来源, 否则降级后仍报官方 —— 与成分名单那次踩的是同一个坑。
    """
    now = time.time()
    state = _universe_state
    if state["value"] and now - float(state["ts"] or 0) <= _UNIVERSE_TTL:
        return state["value"]
    with _universe_lock:
        now = time.time()
        if state["value"] and now - float(state["ts"] or 0) <= _UNIVERSE_TTL:
            return state["value"]
        # 内存空时先读磁盘快照 (重启后首次请求)
        if not state["value"] and not state["disk_loaded"]:
            state["disk_loaded"] = True
            disk = _load_universe_disk()
            if disk:
                codes, ts, source = disk
                state.update(value=codes, ts=ts, source=source)
                logger.info("us_market: 名单 %s 只 (磁盘快照 %s)", len(codes), source)
                if now - ts <= _UNIVERSE_TTL:
                    return codes
        if now < float(state["fail_until"] or 0):
            if state["value"]:
                return state["value"]
            raise UsMarketError(
                f"全市场名单不可用: {state['last_error'] or '上游失败'}"
                f" ({max(0.0, state['fail_until'] - now):.0f}s 后重试)"
            )
        codes: list[str] = []
        source = ""
        failures: list[str] = []
        for source_name, fetch in (
            ("nasdaqtrader", _fetch_nasdaqtrader_universe),
            ("nasdaq", _fetch_nasdaq_universe),
        ):
            try:
                codes = fetch()
                source = source_name
                break
            except Exception as exc:  # noqa: BLE001 - 逐个源降级
                failures.append(f"{source_name}: {exc}")
        if not codes:
            detail = "; ".join(failures) or "unknown"
            state["last_error"] = detail
            state["fail_until"] = time.time() + _UNIVERSE_FAIL_COOLDOWN
            if state["value"]:
                logger.warning(
                    "us_market: 名单刷新失败, 沿用旧表 %s 只 (%.0fs 内不重试): %s",
                    len(state["value"]), _UNIVERSE_FAIL_COOLDOWN, detail,
                )
                return state["value"]
            logger.warning(
                "us_market: 全市场名单不可用 (%.0fs 内不重试): %s",
                _UNIVERSE_FAIL_COOLDOWN, detail,
            )
            raise UsMarketError(f"全市场名单不可用: {detail}")
        state.update(
            ts=time.time(), value=codes, source=source, fail_until=0.0, last_error=None,
        )
        logger.info("us_market: 名单 %s 只 (%s)", len(codes), source)
        _save_universe_disk(codes, source)
        return codes


def _tx_batch(codes: list[str]) -> list[list[str]]:
    """一次批量报价 (最多 120 只)。返回腾讯原始字段数组。"""
    url = f"{_TX_QUOTE}{','.join('us' + c for c in codes)}"
    text = _http_text(url, timeout=20.0, encoding="gbk")
    out: list[list[str]] = []
    for line in text.splitlines():
        if '="' not in line or "none_match" in line:
            continue
        fields = line.split('="', 1)[1].rstrip('";').split("~")
        # 少于 64 位的是退市/无股本的长尾标的, 拿不到市值, 留着只会污染加权
        if len(fields) < 64:
            continue
        out.append(fields)
    return out


def _tx_em_row(fields: list[str], perf: dict[str, dict] | None) -> dict | None:
    """腾讯字段 → 东财 f 字段字典, 让下游三个统计函数零改动复用。"""
    def at(idx: int) -> float | None:
        try:
            return float(fields[idx])
        except (IndexError, TypeError, ValueError):
            return None

    price, pct = at(_TX_PRICE), at(_TX_PCT)
    if price is None or pct is None or price <= 0:
        return None
    # 腾讯报价第 2 位是 `AAPL.OQ` (不带 us 前缀), 日K 接口要的是 `usAAPL.OQ`;
    # 这里补上前缀, 顺手把 symbol 与后缀拆出来判市场。
    raw = str(fields[_TX_FULL] or "")
    sym, _, suffix = raw.partition(".")
    if not sym:
        return None
    full = f"us{raw}"
    total_sh, float_sh = at(_TX_TOTAL_SH), at(_TX_FLOAT_SH)
    p = (perf or {}).get(sym) or {}
    return {
        "f2": price,
        "f3": pct,
        "f5": at(_TX_VOL),
        "f6": at(_TX_AMOUNT),
        "f8": at(_TX_TURNOVER),
        "f10": p.get("vol_ratio"),
        "f12": sym,
        "f13": _TX_MARKET_CODE.get(suffix),
        "f14": str(fields[1] or sym),
        "f18": at(_TX_PREV),
        "f20": price * total_sh if total_sh else None,
        "f21": price * float_sh if float_sh else None,
        "f24": p.get("chg60"),
        "f25": p.get("chg_ytd"),
        "_full": full,
    }


# --- 日K派生: 60日涨幅 / YTD / 5日均量 ---
# 这三个字段腾讯报价里没有, 只能逐只读日K。全市场 5,764 只按 8 并发实测约 110s,
# 对首屏不可接受, 所以: 只算市值前 _PERF_LIMIT 只 (覆盖绝大部分市值与成交), 后台
# 异步跑, 结果缓存 6 小时 (这三个量都是日频, 盘中不变)。首次请求返回 None, 前端
# 按 pending 展示; 拿到后一直复用, 不再重算。
_PERF_TTL = 21600.0
_PERF_LIMIT = 1000       # 市值前 1000 只, 约占全市场市值九成, 估分布够用; 实测 ~24s
_PERF_WORKERS = 8
_PERF_BARS = 260          # 覆盖一年, 才能算 YTD
_perf_state: dict[str, Any] = {
    "pending": False, "ts": 0.0, "value": None, "error": None, "progress": 0,
}
_perf_lock = threading.Lock()


def _tx_daily_bars(full: str, days: int) -> list[list[Any]]:
    """腾讯日K原始行 (含当日未收盘 bar)。字段序: [日期, 开, 收, 高, 低, 量, ...]。"""
    count = max(30, min(int(days), 1000))
    payload = _http_json_url(
        f"{_TX_DAILY}?param={urllib.parse.quote(full)},day,,,{count},hfq", timeout=15.0
    )
    node = (payload.get("data") or {}).get(full) or {}
    rows = node.get("day") or node.get("qfqday") or []
    return [r for r in rows if isinstance(r, list) and len(r) >= 6]


def _perf_one(full: str, progress: float) -> dict | None:
    """单只: 60日涨幅 / YTD涨幅 / 5日均量。"""
    try:
        bars = _tx_daily_bars(full, _PERF_BARS)
    except Exception:  # noqa: BLE001 - 单只失败不影响整体
        return None
    closes: list[float] = []
    vols: list[float] = []
    for r in bars:
        try:
            c, v = float(r[2]), float(r[5])
        except (TypeError, ValueError):
            continue
        if c > 0:
            closes.append(c)
            vols.append(v)
    if len(closes) < 6:
        return None
    out: dict[str, Any] = {
        "chg60": round((closes[-1] / closes[-61] - 1) * 100, 2) if len(closes) >= 61 else None,
        "chg_ytd": None,
    }
    # 5 日均量取「不含当日」的前 5 根, 否则当日半根量会把分母压低
    if len(vols) >= 6:
        base = sum(vols[-6:-1]) / 5
        out["avg5"] = base or None
        today = vols[-1]
        # 与东财 f10 同口径: 按已过时段折算; 半日市的二次修正交给 activity_stats
        out["vol_ratio"] = (
            round(today / (base * progress), 2) if base and progress else None
        )
    # YTD: 找到当年第一根
    year = datetime.now(US_TZ).year
    for r in bars:
        if str(r[0])[:4] == str(year):
            try:
                first = float(r[2])
            except (TypeError, ValueError):
                break
            if first > 0:
                out["chg_ytd"] = round((closes[-1] / first - 1) * 100, 2)
            break
    return out


def _refresh_perf_async(rows: list[dict]) -> None:
    """后台跑日K派生, 按市值取前 _PERF_LIMIT 只。"""
    with _perf_lock:
        if _perf_state["pending"]:
            return
        _perf_state.update(pending=True, progress=0, error=None)
    targets = sorted(
        (r for r in rows if r.get("_full")),
        key=lambda r: -(r.get("f20") or 0),
    )[:_PERF_LIMIT]
    pairs = [(str(r["f12"]), str(r["_full"])) for r in targets]

    def run() -> None:
        out: dict[str, dict] = {}
        done = 0
        # 盘口进度在整轮里只算一次: _session_info 要读指数日K, 逐只调用会凭空多出
        # 1500 次请求, 而且同一轮里每只的 progress 本就该一致
        try:
            progress = max(0.02, _session_info()["pct"] / 100.0)
        except Exception:  # noqa: BLE001
            progress = 1.0
        try:
            def one(item: tuple[str, str]) -> tuple[str, dict | None]:
                return item[0], _perf_one(item[1], progress)

            with ThreadPoolExecutor(max_workers=_PERF_WORKERS) as pool:
                for sym, val in pool.map(one, pairs):
                    done += 1
                    if done % 100 == 0:
                        _perf_state["progress"] = done
                    if val:
                        out[sym] = val
            if not out:
                raise UsMarketError("日K派生全部为空")
            with _perf_lock:
                _perf_state.update(
                    pending=False, ts=time.time(), value=out, error=None, progress=len(pairs)
                )
            logger.info("us_market: 日K派生完成 %s/%s 只", len(out), len(pairs))
        except Exception as exc:  # noqa: BLE001
            with _perf_lock:
                _perf_state.update(pending=False, error=str(exc))
            logger.warning("us_market: 日K派生失败: %s", exc)

    threading.Thread(target=run, name="us-perf", daemon=True).start()


def _perf_snapshot(rows: list[dict]) -> dict[str, dict] | None:
    """日K派生快照; 过期则触发后台刷新并返回旧值 (可能为 None)。"""
    age = time.time() - float(_perf_state["ts"] or 0)
    fresh = _perf_state["value"] is not None and age <= _PERF_TTL
    if not fresh and not _perf_state["pending"]:
        _refresh_perf_async(rows)
    return _perf_state["value"]


def _tx_all_rows() -> list[dict]:
    """腾讯全市场扫描: 名单 + 120 只/批 × 6 并发 (实测 6,039 只 → 命中 5,764 / 1.6s)。"""
    codes = _us_universe()
    chunks = [codes[i:i + _TX_BATCH_SIZE] for i in range(0, len(codes), _TX_BATCH_SIZE)]

    def fetch(chunk: list[str]) -> list[list[str]]:
        try:
            return _tx_batch(chunk)
        except Exception as exc:  # noqa: BLE001 - 单批失败只丢这一批
            logger.warning("us_market: 批量报价失败 (%s 只): %s", len(chunk), exc)
            return []

    raw: list[list[str]] = []
    with ThreadPoolExecutor(max_workers=_TX_BATCH_WORKERS) as pool:
        for part in pool.map(fetch, chunks):
            raw.extend(part)
    if not raw:
        raise UsMarketError("腾讯批量报价全部为空")

    rows = [r for r in (_tx_em_row(f, None) for f in raw) if r]
    if not rows:
        raise UsMarketError("腾讯批量报价无可解析行")

    perf = _perf_snapshot(rows)
    if perf:
        for r in rows:
            p = perf.get(str(r["f12"]))
            if not p:
                continue
            r["f10"] = p.get("vol_ratio")
            r["f24"] = p.get("chg60")
            r["f25"] = p.get("chg_ytd")
    return rows


_scan_lock = threading.Lock()


_DUAL_CLASS_WORD_RE = re.compile(r"[\s\-]+(?:class|series|pfd|preferred)\s*[a-z0-9]+$", re.I)
_DUAL_CLASS_LETTER_RE = re.compile(r"(?:[\s\-]+[A-Z](?:股)?|(?<=[\u4e00-\u9fff])[A-Z])$")
# 同一公司不同股份类别的总市值按各类别自己的价格算 (价格通常差 0~2 倍),
# 只有市值接近才认作同一家公司的多个类别, 防止仅中文译名相同 (如三家「联合银行」) 被误合并
_DUAL_CLASS_CAP_RATIO = 2.5


def _company_base_name(name: str) -> str:
    """公司名去掉股份类别后缀: 谷歌-A / 谷歌-C、福克斯公司-A、新闻集团 Class A、伯克希尔B …"""
    text = unicodedata.normalize("NFKC", str(name or "")).strip()
    prev = None
    while text and prev != text:
        prev = text
        text = _DUAL_CLASS_WORD_RE.sub("", text)
        text = _DUAL_CLASS_LETTER_RE.sub("", text).strip()
    return text.upper()


def _row_float(value: Any) -> float:
    try:
        return float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _strip_dual_class(rows: list[dict]) -> list[dict]:
    """同一家公司只保留主代码一条记录, 避免多股份类别在统计里被重复计入。

    美股不少公司有多个股份类别代码 (GOOGL/GOOG、FOXA/FOX、NWSA/NWS、UAA/UA、
    LBTYA/B/K、FWONA/K、BRK.A/B …), 腾讯报价给每条记录的 f20 都是「总股本 × 该类别价格」
    ≈ 整家公司市值, 两条都算等于把这家公司算了两遍 (Alphabet 权重翻倍, 贡献度虚增)。
    另外腾讯批量报价按代码前缀匹配, 会顺带返回同公司的另一只 (查 HEI 同时回 HEI 与
    HEI.A, 且都挂在 f12=HEI 下), 所以先按代码去重。

    规则:
    1. 同一 f12 多条 → 只留当日成交额 (f6) 最大的一条;
    2. 公司名去类别后缀后相同、且市值在 2.5 倍以内 → 认作同一家公司, 只留成交额最大的
       主代码 (GOOGL 留、GOOG 去; FOXA 留、FOX 去); 市值差很远的同名公司不合并。
    """
    by_symbol: dict[str, dict] = {}
    for r in rows:
        sym = str(r.get("f12") or "").strip().upper()
        if not sym:
            continue
        prev = by_symbol.get(sym)
        if prev is None or _row_float(r.get("f6")) > _row_float(prev.get("f6")):
            by_symbol[sym] = r

    groups: dict[str, list[dict]] = {}
    for r in by_symbol.values():
        base = _company_base_name(str(r.get("f14") or ""))
        groups.setdefault(base or f"__sym__{r.get('f12')}", []).append(r)

    dropped: set[int] = set()
    for group in groups.values():
        if len(group) < 2:
            continue
        caps = [_row_float(r.get("f20")) for r in group]
        positive = [c for c in caps if c > 0]
        if not positive or max(positive) / min(positive) > _DUAL_CLASS_CAP_RATIO:
            continue
        keep = max(group, key=lambda r: _row_float(r.get("f6")))
        for r in group:
            if r is not keep:
                dropped.add(id(r))
    return [r for r in rows if id(r) not in dropped and by_symbol.get(str(r.get("f12") or "").strip().upper()) is r]


def _all_market_rows() -> list[dict]:
    """全市场行情, 腾讯优先, 东财兜底。

    两个源都输出东财 f 字段, 调用方无需感知来源差异; `source` 记在 overview 顶层。
    加单飞锁: overview 里 4 个区块 (涨跌/换手/背离/榜单) 会并发调这里, 缓存全失效时
    不加锁就是 4 份全量扫描同时打上游 —— 这正是当初把东财打到限流的模式。
    """
    with _scan_lock:
        cached = _cache_get("all_rows", _scan_ttl(60.0, 300.0))
        if cached is not None:
            return cached
        rows: list[dict] = []
        try:
            rows = _tx_all_rows()
            _cache_put("all_rows_src", "tencent")
        except Exception as exc:  # noqa: BLE001 - 腾讯不通时回落到东财
            logger.warning("us_market: 腾讯全市场失败, 回落东财: %s", exc)
            rows = _em_all_rows()
            _cache_put("all_rows_src", "eastmoney")
        rows = _strip_dual_class(rows)
        _cache_put("all_rows", rows)
        return rows


def _em_all_rows() -> list[dict]:
    """全市场分页拉取 (实测 5,541 只 / 56 页 / 8 并发约 1.4s)。

    换手率、量比、60日涨幅这些「分布型」指标必须看全量: 二分法只能定位涨跌零轴,
    给不出中位数与分位; 用榜单前 30 只代替则会系统性偏向极端值。

    加缓存: 背离度与换手统计都要用这份全量, 不缓存的话同一轮 overview 会扫两遍
    (5,541 只 × 2 = 112 次分页请求), 冷启动直接翻倍。

    盘中 120s / 休市 300s, 并发 4 —— 这三个数是为「不被东财限流」定的, 不是性能调参:
    全市场是 56 页, 按 60s 一轮 × 8 并发相当于每小时 ~3,400 次分页, 连跑几小时就会被
    按 IP 掐 (2026-11-30 实测)。这份数据的用途是「分布」(中位数/涨跌家数/换手分布),
    2 分钟的滞后对分布几乎没有影响; 真正的秒级实时由指数、榜单、腾讯报价承担。
    """
    fields = "f3,f5,f6,f8,f10,f12,f13,f14,f20,f24,f25"

    def fetch(pn: int) -> tuple[int, list[dict]]:
        payload = _em_json(
            f"{_PUSH2}/clist/get",
            {
                "pn": pn, "pz": _PAGE_SIZE, "po": 1, "np": 1,
                "fltt": 2, "invt": 2, "fid": "f6", "fs": _STOCK_FS, "fields": fields,
            },
            timeout=12.0,
            attempts=2,
        )
        data = payload.get("data") or {}
        return int(data.get("total") or 0), (data.get("diff") or [])

    total, first = fetch(1)
    rows = list(first)
    pages = (total + _PAGE_SIZE - 1) // _PAGE_SIZE
    if pages > 1:
        with ThreadPoolExecutor(max_workers=4) as pool:
            for _, chunk in pool.map(fetch, range(2, pages + 1)):
                rows.extend(chunk)
    return rows


def activity_stats() -> dict:
    """全市场换手率 / 量比 / 60日趋势分布 —— 对应 A 股看板的「活跃换手」「趋势强度」。

    字段口径 (已逐只与日K核对): 东财 f8 = 换手率%, f10 = 量比 (今日量 ÷ 前5日均量),
    f24 = 60日涨跌幅, f25 = 年初至今涨跌幅。

    **f24 不能叫「站上 MA60」**: 它是「现价 vs 60 个交易日前收盘价」, 与「现价 vs
    60日均价」是两件事, 后者需要逐只算均线 (5541 次请求, 不现实)。标签必须写清,
    否则会与 A 股那一栏读成同一口径。

    量比在东财已按当日进度折算, 但半日市收盘后仍会整体偏低 (11-27 全市场中位 0.41),
    因此半日市时额外给出 half_day, 由前端提示「不是真缩量」。
    """
    cached = _cache_get("activity", _scan_ttl(_ACTIVITY_TTL, 300.0))
    if cached is not None:
        return cached

    rows = _all_market_rows()
    if not rows:
        raise UsMarketError("all-market scan returned no rows")

    def pick(key: str, *, positive: bool = False) -> list[float]:
        out: list[float] = []
        for r in rows:
            v = r.get(key)
            if not isinstance(v, (int, float)) or isinstance(v, bool):
                continue
            if positive and v <= 0:
                continue
            out.append(float(v))
        return out

    turnover = pick("f8", positive=True)
    vol_ratio = pick("f10", positive=True)
    chg60 = pick("f24")
    ytd = pick("f25")
    chg_day = pick("f3")
    info = _session_info()

    # 半日市: 量比的分子只走了 64% 的时间, 全市场看起来都在缩量 (实测 86% 低于 0.7)。
    # 按已过时段还原成「全天等效」才可比 —— 只在半日市做, 盘中不算, 因为东财盘中
    # 的量比本身已按进度折算过, 再除一次就等于折算两遍。
    if info["half_day"] and info["pct"] >= 8:
        factor = info["pct"] / 100
        vol_ratio = [v / factor for v in vol_ratio]
        vol_ratio_adjusted = True
    else:
        vol_ratio_adjusted = False

    def share(vals: list[float], ok) -> float | None:
        return round(sum(1 for v in vals if ok(v)) / len(vals) * 100, 1) if vals else None

    buckets = []
    for lo, hi in _TREND_BUCKETS:
        cnt = sum(1 for v in chg60 if lo <= v < hi)
        buckets.append({
            "lo": None if lo <= -1e9 else lo,
            "hi": None if hi >= 1e9 else hi,
            "count": cnt,
            "pct": round(cnt / len(chg60) * 100, 1) if chg60 else None,
        })

    out = {
        "as_of": datetime.now(US_TZ).isoformat(timespec="seconds"),
        "total": len(rows),
        "turnover": {
            "median": None if _median(turnover) is None else round(_median(turnover), 2),
            "high_count": sum(1 for v in turnover if v >= _TURNOVER_HIGH),
            "high_pct": share(turnover, lambda v: v >= _TURNOVER_HIGH),
            "threshold": _TURNOVER_HIGH,
            "n": len(turnover),
        },
        "vol_ratio": {
            "median": None if _median(vol_ratio) is None else round(_median(vol_ratio), 2),
            "high_pct": share(vol_ratio, lambda v: v >= _VOL_RATIO_HIGH),
            "low_pct": share(vol_ratio, lambda v: v <= _VOL_RATIO_LOW),
            "adjusted": vol_ratio_adjusted,
            "n": len(vol_ratio),
        },
        "today": {
            "median": None if _median(chg_day) is None else round(_median(chg_day), 2),
            "up5_count": sum(1 for v in chg_day if v >= _DAY_STRONG),
            "down5_count": sum(1 for v in chg_day if v <= -_DAY_STRONG),
            "up5_pct": share(chg_day, lambda v: v >= _DAY_STRONG),
            "down5_pct": share(chg_day, lambda v: v <= -_DAY_STRONG),
            "threshold": _DAY_STRONG,
            "n": len(chg_day),
        },
        "trend": {
            "up60_pct": share(chg60, lambda v: v > 0),
            "strong60_pct": share(chg60, lambda v: v >= _TREND_STRONG),
            "deep60_pct": share(chg60, lambda v: v <= _TREND_DEEP),
            "ytd_up_pct": share(ytd, lambda v: v > 0),
            "median60": None if _median(chg60) is None else round(_median(chg60), 2),
            "buckets": buckets,
            "n": len(chg60),
        },
        "state": info["state"].get("state"),
        "half_day": info["half_day"],
    }
    _cache_put("activity", out)
    return out


_DAY_STRONG = 5.0   # 当日涨跌幅 ≥5% / ≤−5% 视为强势/弱势异动

_DISPATCH_TTL = 60.0
_CONTRIB_TOP = 5
# 等权样本的市值下限。等权最怕微盘: 一只 $30M 的票涨 200% 会把全样本均值拉偏,
# 而它对加权几乎没影响 —— 两端样本不一致时, 「背离」里就混进了「微盘股表现」这个
# 第三变量, 读不出真正的风格差异。取 10 亿美元, 约 1,500 只, 与加权样本量级相当。
_EQUAL_MIN_CAP = 1e9


def dispatch_stats() -> dict:
    """加权 vs 等权背离 —— 判断「真普涨」还是「少数大票拉指数」。

    家数口径的广度在结构分化行情里会骗人: 指数涨 1.6%、上涨家数 55%, 读起来温和,
    实际可能是前 10 大权重贡献了 1.2 个点、其余 5,000 只在跌。三个口径一起看才准:

      加权 = Σ(cap × pct) / Σcap   「指数体感」, 与持仓市值分布相关
      等权 = mean(pct)             「个股体感」, 买一只随机股票的平均收益
      中位 = median(pct)           抗微盘极端值 (微盘股动辄 +200%, 会把等权拉爆)

    背离 = 加权 − 等权。正值 = 大票跑赢 (窄幅上涨, 涨势不牢), 负值 = 小票跑赢 (普涨/投机)。

    贡献度用同一套市值权重算, 是**估算**: 免费源没有官方指数成分权重, 这里用的是
    全市场市值权重, 所以数值比真实指数贡献略大 (分母含微盘), 只用于排序与定性。
    """
    cached = _cache_get("dispatch", _scan_ttl(_DISPATCH_TTL, 300.0))
    if cached is not None:
        return cached

    rows = _all_market_rows()
    if not rows:
        raise UsMarketError("all-market scan returned no rows")

    samples: list[tuple[str, str, float, float | None]] = []
    for r in rows:
        pct = _num(r.get("f3"))
        if pct is None:
            continue
        cap = _num(r.get("f20"))
        samples.append((
            str(r.get("f12") or ""),
            str(r.get("f14") or ""),
            pct,
            cap if cap and cap > 0 else None,
        ))
    if not samples:
        raise UsMarketError("no valid change_pct in all-market scan")

    capped = [(s, n, p, c) for s, n, p, c in samples if c]
    total_cap = sum(c for *_, c in capped)
    weighted = sum(c * p for _, _, p, c in capped) / total_cap if total_cap else None
    # 等权只取市值 ≥10 亿美元, 剔除微盘对均值的污染 (实测全样本均值 1.99% 而中位
    # 1.12%, 差 0.87pct, 差异全在微盘那几只暴涨股上)
    equal_pool = [p for _, _, p, c in capped if c >= _EQUAL_MIN_CAP]
    equal = sum(equal_pool) / len(equal_pool) if equal_pool else None
    mid = median([p for _, _, p, _ in samples])

    cap_up_pct = (
        sum(c for _, _, p, c in capped if p > 0) / total_cap * 100 if total_cap else None
    )
    count_up_pct = sum(1 for _, _, p, _ in samples if p > 0) / len(samples) * 100

    contrib: list[tuple[float, str, str, float, float]] = []
    if total_cap:
        for s, n, p, c in capped:
            contrib.append((c / total_cap * p, s, n, p, c))
    contrib.sort(key=lambda x: -x[0])

    def pack(items) -> list[dict]:
        return [
            {
                "symbol": s,
                "name": n,
                "pct": round(p, 2),
                "contrib": round(v, 3),
                "cap_b": round(c / 1e9, 1),
            }
            for v, s, n, p, c in items
        ]

    top = pack(contrib[:_CONTRIB_TOP])
    bottom = pack(list(reversed(contrib[-_CONTRIB_TOP:])))

    out = {
        "as_of": datetime.now(US_TZ).isoformat(timespec="seconds"),
        "n": len(samples),
        "equal_n": len(equal_pool),
        "equal_min_cap": _EQUAL_MIN_CAP,
        "total_cap_b": round(total_cap / 1e9, 0) if total_cap else None,
        "weighted_pct": None if weighted is None else round(weighted, 3),
        "equal_pct": None if equal is None else round(equal, 3),
        "median_pct": round(mid, 3),
        "divergence": (
            None if weighted is None or equal is None else round(weighted - equal, 3)
        ),
        "cap_up_pct": None if cap_up_pct is None else round(cap_up_pct, 2),
        "count_up_pct": round(count_up_pct, 2),
        "top": top,
        "bottom": bottom,
        # 前十只净贡献 (百分点) —— 用来回答「这波涨是不是就靠这几家」
        "top10_contrib": round(sum(v for v, *_ in contrib[:10]), 3) if contrib else None,
        "bottom10_contrib": round(sum(v for v, *_ in contrib[-10:]), 3) if contrib else None,
    }
    _cache_put("dispatch", out)
    return out


_CBOE_QUOTE = "https://cdn.cboe.com/api/global/delayed_quotes/quotes/{sym}.json"
_CBOE_HIST = "https://cdn.cboe.com/api/global/delayed_quotes/charts/historical/{sym}.json"
_CBOE_HEADERS = {
    "User-Agent": _HEADERS["User-Agent"],
    "Referer": "https://www.cboe.com/",
    "Accept": "application/json, text/plain, */*",
}
_VOL_TTL = 300.0
_VIX_HIST_TTL = 21600.0   # 历史日线 6 小时够用, 且全量有 9,326 行、单次要 4 秒, 不宜频繁拉
# 期限结构的判定阈值: 1.05 以上才是真 backwardation, 0.98~1.05 之间算临界 ——
# 11-27 实测 VIX/VIX3M = 0.9996, 正好卡在两种状态之间, 不能二分成「平静」。
_TERM_BACKWARD = 1.05
_TERM_FLAT = 0.98
_vix_hist_state: dict[str, Any] = {"pending": False, "ts": 0.0, "value": None, "error": None}


def _cboe_json(url: str, *, timeout: float = 8.0) -> dict:
    """CBOE 官方延迟 15 分钟数据。需要 cboe.com 的 Referer, 否则 403。"""
    req = urllib.request.Request(url, headers=_CBOE_HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    if not raw:
        raise UsMarketError(f"empty cboe response: {url}")
    payload = json.loads(raw.decode("utf-8", "replace"))
    if not isinstance(payload, dict):
        raise UsMarketError(f"unexpected cboe payload: {url}")
    return payload


def _sina_vix() -> dict:
    """新浪 VIX 兜底, 只用于在 CBOE 历史尚未加载时立刻给出前收与涨跌幅。

    返回格式 (gbk, 逗号分隔): 名称,现价,涨跌额,涨跌幅%,?,?,日期,时间,开,前收,高,低,?
    实测与 CBOE 历史日线一致 (前收 26.81 vs 26.80, 差在取整)。
    """
    req = urllib.request.Request(
        "https://hq.sinajs.cn/list=znb_VIX",
        headers={"User-Agent": _HEADERS["User-Agent"], "Referer": "https://finance.sina.com.cn/"},
    )
    with urllib.request.urlopen(req, timeout=5.0) as resp:
        raw = resp.read().decode("gbk", "ignore")
    body = raw.split('="', 1)[-1].rstrip('";\n')
    parts = body.split(",")
    if len(parts) < 12:
        raise UsMarketError("新浪 VIX 字段不足")
    return {
        "last": _to_float(parts[1]),
        "change": _to_float(parts[2]),
        "change_pct": _to_float(parts[3]),
        "prev": _to_float(parts[9]),
        "open": _to_float(parts[8]),
        "high": _to_float(parts[10]),
        "low": _to_float(parts[11]),
        "time": f"{parts[6]} {parts[7]}",
    }


def _refresh_vix_history_async() -> None:
    if _vix_hist_state["pending"]:
        return
    _vix_hist_state["pending"] = True

    def worker() -> None:
        try:
            payload = _cboe_json(_CBOE_HIST.format(sym="_VIX"), timeout=15.0)
            bars: list[tuple[str, float]] = []
            for row in payload.get("data") or []:
                close = _to_float(row.get("close"))
                day = str(row.get("date") or "")
                if close and close > 0 and day:
                    bars.append((day, close))
            if bars:
                _vix_hist_state["value"] = bars
                _vix_hist_state["ts"] = time.time()
                _vix_hist_state["error"] = None
        except Exception as exc:  # noqa: BLE001 - 后台任务只记录
            _vix_hist_state["error"] = str(exc)
            logger.warning("vix history failed: %s", exc)
        finally:
            _vix_hist_state["pending"] = False

    threading.Thread(target=worker, name="us-vix-hist", daemon=True).start()


def _vix_history() -> list[tuple[str, float]]:
    age = time.time() - float(_vix_hist_state["ts"] or 0)
    if _vix_hist_state["value"] is None or age > _VIX_HIST_TTL:
        _refresh_vix_history_async()
    return _vix_hist_state["value"] or []


def volatility_stats() -> dict:
    """VIX 与波动率期限结构 —— 美股看盘的第一指标, 也是仓位决策的分母。

    数据来自 CBOE 官方 (延迟 15 分钟, 免费): 实时报价 + 历史日线。

    **坑: 实时 JSON 的 `prev_day_close` 字段是坏的**, 实测 _VIX.json 返回
    prev_day_close = 23.81 = 当前价, price_change_percent 因此算成 -18.8%,
    而真实前收是 26.80、跌幅 -11.16%。前收一律从历史日线取, 不用这个字段。

    期限结构 ratio = VIX / VIX3M:
      ≥1.05  backwardation —— 短端恐慌, 市场为「最近几周」的风险定价 (通常是急跌底部)
      <0.98  contango      —— 常态, 波动率随时间衰减
      中间   临界           —— 刚从恐慌里出来或刚要进去, 方向未定
    """
    cached = _cache_get("vol_quotes", _VOL_TTL)
    if cached is not None:
        quotes, errors = cached
        errors = dict(errors)  # 复制一份: 下面还要往上加 prev/history 的错误, 不能污染缓存
    else:
        errors = {}
        quotes = {}
        # CBOE 是境外 CDN, 单个接口要 2~4 秒; 串行取 4 个会到 11 秒, 必须并行。
        wanted = (("_VIX", "vix"), ("_VIX9D", "vix9d"), ("_VIX3M", "vix3m"), ("_VVIX", "vvix"))

        def one(sym: str, key: str) -> tuple[str, dict]:
            data = _cboe_json(_CBOE_QUOTE.format(sym=sym)).get("data") or {}
            return key, {
                "last": _to_float(data.get("current_price")),
                "high": _to_float(data.get("high")),
                "low": _to_float(data.get("low")),
                "time": data.get("last_trade_time"),
            }

        with ThreadPoolExecutor(max_workers=len(wanted)) as pool:
            futures = {k: pool.submit(one, s, k) for s, k in wanted}
            for key, fut in futures.items():
                try:
                    k, payload = fut.result()
                    quotes[k] = payload
                except Exception as exc:  # noqa: BLE001 - 单个指标失败不影响其余
                    errors[key] = str(exc)
        if quotes.get("vix", {}).get("last"):
            _cache_put("vol_quotes", (quotes, errors))

    if not quotes.get("vix", {}).get("last"):
        raise UsMarketError(f"VIX 不可用: {errors.get('vix', 'no data')}")

    vix = quotes["vix"]["last"]
    quote_date = str(quotes["vix"].get("time") or "")[:10]

    # 前收 / 20日均 / 一年分位都来自历史日线 (后台加载, 首次为 None);
    # 历史未就绪时用新浪兜底, 否则首屏只能显示一个没有涨跌的绝对值。
    bars = _vix_history()
    prev: float | None = None
    history: list[float] = []
    prev_source = "cboe_history"
    if bars:
        # 历史最后一根就是当日 → 前收是倒数第二根; 否则历史停在昨日 → 最后一根即前收
        same_day = quote_date == bars[-1][0]
        prev = bars[-2][1] if same_day and len(bars) >= 2 else bars[-1][1]
        history = [c for _, c in (bars[:-1] if same_day else bars)]
    else:
        try:
            sina = _sina_vix()
            prev = sina.get("prev")
            prev_source = "sina_fallback"
        except Exception as exc:  # noqa: BLE001 - 兜底失败就只显示绝对值
            errors["prev"] = str(exc)
            prev_source = "unavailable"

    change = None if prev is None else vix - prev
    change_pct = None if not prev else (vix / prev - 1) * 100

    ma20 = sum(history[-20:]) / 20 if len(history) >= 20 else None
    year = history[-252:]
    pct_1y = (
        sum(1 for v in year if v < vix) / len(year) * 100 if year else None
    )

    vix9d = quotes.get("vix9d", {}).get("last")
    vix3m = quotes.get("vix3m", {}).get("last")
    ratio = vix / vix3m if vix and vix3m else None
    if ratio is None:
        regime, regime_label = None, "待算"
    elif ratio >= _TERM_BACKWARD:
        regime, regime_label = "backwardation", "倒挂·恐慌"
    elif ratio < _TERM_FLAT:
        regime, regime_label = "contango", "正价差·平静"
    else:
        regime, regime_label = "flat", "临界"

    out = {
        "as_of": datetime.now(US_TZ).isoformat(timespec="seconds"),
        "source": "cboe_delayed_15m",
        "vix": {
            "last": round(vix, 2),
            "prev": None if prev is None else round(prev, 2),
            "change": None if change is None else round(change, 2),
            "change_pct": None if change_pct is None else round(change_pct, 2),
            "high": quotes["vix"].get("high"),
            "low": quotes["vix"].get("low"),
            "ma20": None if ma20 is None else round(ma20, 2),
            "pct_1y": None if pct_1y is None else round(pct_1y, 1),
            "high_1y": None if not year else round(max(year), 2),
            "low_1y": None if not year else round(min(year), 2),
            "quote_time": quotes["vix"].get("time"),
        },
        "term": {
            "vix": round(vix, 2),
            "vix9d": None if vix9d is None else round(vix9d, 2),
            "vix3m": None if vix3m is None else round(vix3m, 2),
            "ratio": None if ratio is None else round(ratio, 3),
            "state": regime,
            "label": regime_label,
        },
        "vvix": None if quotes.get("vvix", {}).get("last") is None else round(quotes["vvix"]["last"], 2),
        "history_days": len(history),
        "prev_source": prev_source,
        "errors": errors,
    }
    # 只缓存报价, 不缓存整体结果: 历史日线是后台加载的, 若把 ma20=null 的快照缓存
    # 5 分钟, 历史就绪后页面也会一直显示「—」。
    # 另存一份供上游失败时兜底 (overview 的 stale 机制只 peek, 不参与 TTL 命中)。
    _cache_put("volatility_stale", out)
    return out


_FG_URL = "https://production.dataviz.cnn.io/index/fearandgreed/graphdata"
_FG_TTL = 300.0
# 直连会被挡: 返回 418 "I'm a teapot. You're a bot."。必须伪装成 cnn.com 页面里
# 发的 XHR —— Origin/Referer 给 cnn.com, 再加 Sec-Fetch-* 三件套, 缺一可能被拦。
_FG_HEADERS = {
    "User-Agent": _HEADERS["User-Agent"],
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": "https://www.cnn.com",
    "Referer": "https://www.cnn.com/",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "cross-site",
}
# CNN 官方口径是 7 项子指标等权; market_volatility_vix_50 是 VIX 的 50 日均线,
# 属于波动率那项的衍生, 不单独计入。
_FG_INDICATORS: tuple[tuple[str, str], ...] = (
    ("market_momentum_sp500", "股价动能"),
    ("stock_price_strength", "股价强度"),
    ("stock_price_breadth", "市场宽度"),
    ("put_call_options", "看跌看涨"),
    ("market_volatility_vix", "波动率"),
    ("junk_bond_demand", "垃圾债"),
    ("safe_haven_demand", "避险需求"),
)
_FG_RATING_CN = {
    "extreme fear": "极度恐慌",
    "fear": "恐慌",
    "neutral": "中性",
    "greed": "贪婪",
    "extreme greed": "极度贪婪",
}


def _fg_rating_cn(rating: Any) -> str:
    return _FG_RATING_CN.get(str(rating or "").strip().lower(), "—")


def fear_greed_stats() -> dict | None:
    """CNN Business 恐慌贪婪指数 (Fear & Greed)。

    与 VIX 的分工: VIX 只反映期权隐含波动率一个维度, 恐慌贪婪把 7 个维度
    (动能/强度/宽度/看跌看涨/波动率/垃圾债/避险) 等权合成 0~100 的分数。
    两者背离时更有信息量 —— VIX 高位但分数回升, 通常是急跌后的底部特征。

    官方按日更新 (timestamp 为美东收盘 23:59:59Z), 盘中偶尔刷新, 5 分钟缓存足够。
    接口每次约 180KB, 且被风控挡的代价是整块为空, 因此失败不抛错, 返回 None,
    前端显示「待算」即可, 不拖累 overview 其余区块。
    """
    cached = _cache_get("fear_greed", _FG_TTL)
    if cached is not None:
        return cached
    try:
        req = urllib.request.Request(_FG_URL, headers=_FG_HEADERS)
        with urllib.request.urlopen(req, timeout=8.0) as resp:
            payload = json.loads(resp.read().decode("utf-8", "replace"))
    except Exception as exc:  # noqa: BLE001 - 第三方情绪源, 失败只降级
        logger.warning("fear&greed failed: %s", exc)
        return None

    fg = payload.get("fear_and_greed") or {}
    score = _to_float(fg.get("score"))
    if score is None:
        return None

    hist = (payload.get("fear_and_greed_historical") or {}).get("data") or []
    series = [v for v in (_to_float(row.get("y")) for row in hist) if v is not None]
    year = series[-252:]
    pct_1y = sum(1 for v in year if v < score) / len(year) * 100 if year else None

    indicators = []
    for key, label in _FG_INDICATORS:
        block = payload.get(key) or {}
        sub = _to_float(block.get("score"))
        if sub is None:
            continue
        indicators.append(
            {
                "key": key,
                "label": label,
                "score": round(sub, 1),
                "rating": block.get("rating"),
                "rating_cn": _fg_rating_cn(block.get("rating")),
            }
        )

    def _round(value: Any) -> float | None:
        num = _to_float(value)
        return None if num is None else round(num, 1)

    out = {
        "as_of": fg.get("timestamp"),
        "source": "cnn_business",
        "score": round(score, 1),
        "rating": fg.get("rating"),
        "rating_cn": _fg_rating_cn(fg.get("rating")),
        "prev_close": _round(fg.get("previous_close")),
        "prev_1w": _round(fg.get("previous_1_week")),
        "prev_1m": _round(fg.get("previous_1_month")),
        "prev_1y": _round(fg.get("previous_1_year")),
        "pct_1y": None if pct_1y is None else round(pct_1y, 1),
        "high_1y": None if not year else round(max(year), 1),
        "low_1y": None if not year else round(min(year), 1),
        "indicators": indicators,
    }
    _cache_put("fear_greed", out)
    return out


_MA_TTL = 45.0
_MA_SYMBOLS: tuple[tuple[str, str], ...] = (("QQQ", "纳指100 ETF"), ("SPY", "标普500 ETF"))
_MA_WINDOWS = (20, 50)


def index_ma_stats() -> list[dict]:
    """QQQ / SPY 自身的 MA20 / MA50 站位。

    与 52 周卡里的均线不是一回事: 那里是「全市场个股站上各自均线的家数占比」(广度),
    这里是「两只核心 ETF 自身价格相对均线的偏离」(趋势本身)。广度说要跌、指数自己
    还站在 MA20 上, 这种分歧通常意味着调整只在中小盘。

    日K 走腾讯 hfq, 盘中最后一根是未收盘 bar、随行情更新, 所以最后一根 close 就是
    最新价, 不必再发一次实时报价请求。
    """
    cached = _cache_get("index_ma", _MA_TTL)
    if cached is not None:
        return cached

    def one(symbol: str, label: str) -> dict:
        bars = _daily_from_tencent(symbol, 80)
        closes = [b["close"] for b in bars if b.get("close")]
        if len(closes) < 21:
            raise UsMarketError(f"{symbol} 日K不足 21 根")
        last, prev = closes[-1], closes[-2] if len(closes) >= 2 else None
        row: dict = {
            "symbol": symbol,
            "name": label,
            "last": round(last, 2),
            "change_pct": None if not prev else round((last / prev - 1) * 100, 2),
            "date": bars[-1].get("date"),
        }
        for n in _MA_WINDOWS:
            ma = sum(closes[-n:]) / n if len(closes) >= n else None
            row[f"ma{n}"] = None if ma is None else round(ma, 2)
            row[f"dev{n}"] = None if not ma else round((last / ma - 1) * 100, 2)
        return row

    rows: list[dict] = []
    with ThreadPoolExecutor(max_workers=len(_MA_SYMBOLS)) as pool:
        futures = [pool.submit(one, sym, label) for sym, label in _MA_SYMBOLS]
        for fut in futures:
            try:
                rows.append(fut.result())
            except Exception as exc:  # noqa: BLE001 - 单只失败不影响另一只
                logger.warning("index ma failed: %s", exc)
    if not rows:
        raise UsMarketError("QQQ/SPY 均线不可用")
    rows.sort(key=lambda r: r["symbol"])
    _cache_put("index_ma", rows)
    return rows


_POSITION_TTL = 3600.0
_POSITION_UNIVERSE = 300     # 市值前 300 只, 覆盖美股约 80% 市值
_POSITION_WINDOW = 250       # 52 周 ≈ 250 个交易日
_POSITION_BUCKETS: tuple[tuple[float, float], ...] = (
    (0.0, 20.0), (20.0, 40.0), (40.0, 60.0), (60.0, 80.0), (80.0, 101.0),
)
_position_state: dict[str, Any] = {
    "pending": False, "ts": 0.0, "value": None, "error": None, "progress": (0, 0),
}


# ── QQQ / SPY 成分股站上 MA20 / MA50 的家数 ────────────────────────────────
#
# 52 周卡里的「站上均线的个股占比」是市值前 300 只的抽样, 回答「全市场有多宽」;
# 这张卡换成分口径 —— QQQ 的 100 只、SPY 的 505 只, 回答「指数内部有多宽」。
# 两者会背离: 2026-11-27 全市场 68.8% 个股上涨, 但 QQQ / SPY 自身都还在 MA20 下方。
#
# 名单来源: SPY 走 SSGA 官方 holdings.xlsx (每日), QQQ 走 Nasdaq 指数的 nasdaq100
# 列表 (NDX 成分)。两家都可能改版, 因此解析失败就退回「市值前 N」并标明来源。
_CONST_TTL = 900.0            # 广度结果 15 分钟 —— 逐只日K, 太频繁会被限流
_CONST_LIST_TTL = 43200.0     # 成分名单 12 小时
_CONST_WINDOW = 60            # 判 MA50 需要 50 根, 多留 10 根余量
_CONST_WORKERS = 12
_CONST_MIN_COUNT = 20         # 名单少于这个数视为解析失败

_SPY_HOLDINGS_URL = (
    "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/"
    "holdings-daily-us-en-spy.xlsx"
)
_NDX_LIST_URL = "https://api.nasdaq.com/api/quote/list-type/nasdaq100"

_SPY_HEADERS = {
    "User-Agent": _HEADERS["User-Agent"],
    "Accept": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet,*/*",
    "Accept-Language": "en-US,en;q=0.9",
}
_NDX_HEADERS = {
    "User-Agent": _HEADERS["User-Agent"],
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}

_const_list_lock = threading.Lock()
_const_list_cache: dict[str, Any] = {"ts": 0.0, "spy": [], "qqq": [], "source": "official"}
_const_state: dict[str, Any] = {
    "ts": 0.0, "value": None, "pending": False, "progress": (0, 0), "error": None,
}


def _http_bytes(url: str, headers: dict[str, str], *, timeout: float = 20.0) -> bytes:
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    if not raw:
        raise UsMarketError(f"empty response: {url}")
    return raw


def _json_with_headers(url: str, headers: dict[str, str], *, timeout: float = 20.0) -> dict:
    raw = _http_bytes(url, headers, timeout=timeout)
    payload = json.loads(raw.decode("utf-8", "replace"))
    if not isinstance(payload, dict):
        raise UsMarketError(f"unexpected payload: {url}")
    return payload


def _cell_col(ref: str) -> str:
    """'AB12' → 'AB'。xlsx 的单元格引用只取字母部分。"""
    head = ""
    for ch in ref:
        if not ch.isalpha():
            break
        head += ch
    return head


def _xlsx_tickers(raw: bytes) -> list[str]:
    """SSGA holdings.xlsx → 股票代码列表。

    xlsx 本质是 zip + 两个 xml, 用标准库解析即可, 不引入 openpyxl 这种重依赖。
    表头行以 A 列 'Name' 起始, 其后 B 列是 Ticker; 文件尾部有大段免责声明,
    因此额外用 C 列 (ISIN, 12 位) 做有效性校验, 否则会把 'Please click here'
    之类的段落当成代码。
    """
    ns = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    with zipfile.ZipFile(io.BytesIO(raw)) as zf:
        shared: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            sroot = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in sroot.findall(f"{ns}si"):
                shared.append("".join(t.text or "" for t in si.iter(f"{ns}t")))
        sheet = next((n for n in zf.namelist() if n.startswith("xl/worksheets/sheet")), None)
        if not sheet:
            raise UsMarketError("xlsx 缺少工作表")
        root = ET.fromstring(zf.read(sheet))

    rows: list[dict[str, str]] = []
    for r in root.iter(f"{ns}row"):
        cells: dict[str, str] = {}
        for c in r:
            v = c.find(f"{ns}v")
            if v is None or v.text is None:
                continue
            val = v.text
            if c.get("t") == "s":
                try:
                    val = shared[int(val)]
                except (ValueError, IndexError):
                    continue
            cells[_cell_col(c.get("r") or "")] = val
        rows.append(cells)

    start = next((i for i, r in enumerate(rows) if (r.get("A") or "").strip() == "Name"), None)
    if start is None:
        raise UsMarketError("xlsx 未找到 Name/Ticker 表头")

    out: list[str] = []
    for r in rows[start + 1:]:
        sym = (r.get("B") or "").strip().upper()
        isin = (r.get("C") or "").strip()
        # C 列是 CUSIP(9 位) 或 ISIN(12 位), 用它挡掉文末免责声明里的散文段落
        if not sym or len(sym) > 6 or len(isin) not in (9, 12):
            continue
        if not all(ch.isalnum() or ch in ".-" for ch in sym):
            continue
        out.append(sym)
    return out


def _spy_constituents() -> list[str]:
    raw = _http_bytes(_SPY_HOLDINGS_URL, _SPY_HEADERS, timeout=30.0)
    tickers = _xlsx_tickers(raw)
    if len(tickers) < 400:
        raise UsMarketError(f"SPY 成分解析只得到 {len(tickers)} 只")
    return tickers


def _qqq_constituents() -> list[str]:
    payload = _json_with_headers(_NDX_LIST_URL, _NDX_HEADERS, timeout=20.0)
    node = (payload.get("data") or {}).get("data") or {}
    rows = node.get("rows") or []
    out = [
        str(r.get("symbol") or "").strip().upper()
        for r in rows
        if isinstance(r, dict) and r.get("symbol")
    ]
    out = [x for x in out if x and len(x) <= 6]
    if len(out) < 80:
        raise UsMarketError(f"纳指100 成分只得到 {len(out)} 只")
    return out


def _constituent_lists() -> tuple[list[str], list[str], str]:
    """返回 (spy, qqq, source)。任一源失败就用市值前 N 兜底, 并把 source 标出来。"""
    now = time.time()
    with _const_list_lock:
        if _const_list_cache["spy"] and _const_list_cache["qqq"] and now - float(_const_list_cache["ts"]) < _CONST_LIST_TTL:
            return _const_list_cache["spy"], _const_list_cache["qqq"], str(_const_list_cache["source"])

    spy: list[str] = []
    qqq: list[str] = []
    source = "official"
    try:
        spy = _spy_constituents()
    except Exception as exc:  # noqa: BLE001 - 官方文件不可用时退化为市值近似
        logger.warning("spy constituents failed: %s", exc)
    try:
        qqq = _qqq_constituents()
    except Exception as exc:  # noqa: BLE001
        logger.warning("qqq constituents failed: %s", exc)

    if len(spy) < 400 or len(qqq) < 80:
        source = "cap_proxy"
        ranked = sorted(
            (r for r in _all_market_rows() if (_num(r.get("f20")) or 0) > 0),
            key=lambda r: -(_num(r.get("f20")) or 0),
        )
        codes = [str(r.get("f12") or "") for r in ranked if r.get("f12")]
        if len(spy) < 400:
            spy = codes[:500]
        if len(qqq) < 80:
            qqq = codes[:100]

    if len(spy) < _CONST_MIN_COUNT or len(qqq) < _CONST_MIN_COUNT:
        raise UsMarketError("成分名单不可用")

    with _const_list_lock:
        _const_list_cache.update({"ts": now, "spy": spy, "qqq": qqq, "source": source})
    return spy, qqq, source


def _scan_ma_flags(symbol: str) -> dict | None:
    """单只成分股: 收盘价是否严格高于自身 MA20 / MA50。"""
    bars = _daily_from_tencent(symbol, _CONST_WINDOW)
    closes = [b["close"] for b in bars if b.get("close")]
    if len(closes) < 20:
        return None
    last = closes[-1]
    out: dict[str, Any] = {"symbol": symbol, "date": bars[-1].get("date")}
    for n in (20, 50):
        out[f"ma{n}"] = None if len(closes) < n else bool(last > sum(closes[-n:]) / n)
    return out


def _summarize_constituent(
    spy: list[str], qqq: list[str], flags: dict[str, dict], source: str
) -> dict:
    """把逐只标志汇总成两组广度。分母只算拿到日K的 (base), 拿不到的 (如港股双重上市
    的代码腾讯取不到) 不进分母, 否则会把占比压低。"""

    def group(symbol: str, name: str, members: list[str]) -> dict:
        rows = [flags[c] for c in members if c in flags]
        out: dict[str, Any] = {
            "symbol": symbol,
            "name": name,
            "total": len(members),
            "scanned": len(rows),
        }
        for n in (20, 50):
            key = f"ma{n}"
            vals = [r[key] for r in rows if r.get(key) is not None]
            up = sum(1 for v in vals if v)
            out[f"ma{n}_up"] = up
            out[f"ma{n}_base"] = len(vals)
            out[f"ma{n}_pct"] = round(up / len(vals) * 100, 1) if vals else None
        return out

    groups = [group("QQQ", "纳指100", qqq), group("SPY", "标普500", spy)]
    if not any(g["scanned"] for g in groups):
        raise UsMarketError("成分广度: 无有效日K")
    return {
        "pending": False,
        "as_of": datetime.now(US_TZ).isoformat(timespec="seconds"),
        "date": max((f.get("date") or "" for f in flags.values()), default=None),
        "window": _CONST_WINDOW,
        "source": source,
        "scanned": len(flags),
        "groups": groups,
    }


def constituent_breadth() -> dict:
    """QQQ / SPY 成分股里站上 MA20、MA50 的家数。

    非阻塞: 冷启动返回 pending 与进度, 前端显示「已扫 120/530」。
    """
    age = time.time() - float(_const_state["ts"] or 0)
    if _const_state["value"] is None:
        if age > 120.0:
            _refresh_constituent_async()
    elif age > _CONST_TTL:
        _refresh_constituent_async()

    value = _const_state["value"]
    if value is not None:
        return value
    done, total = _const_state["progress"]
    return {
        "pending": True,
        "progress": done,
        "total": total,
        "error": _const_state["error"],
    }


def _refresh_constituent_async() -> None:
    if _const_state["pending"]:
        return
    _const_state["pending"] = True

    def worker() -> None:
        try:
            spy, qqq, source = _constituent_lists()
            universe: list[str] = []
            seen: set[str] = set()
            for code in list(spy) + list(qqq):
                if code and code not in seen:
                    seen.add(code)
                    universe.append(code)

            total = len(universe)
            _const_state["progress"] = (0, total)
            done = 0
            flags: dict[str, dict] = {}
            lock = threading.Lock()

            def scan(sym: str) -> None:
                nonlocal done
                try:
                    item = _scan_ma_flags(sym)
                except Exception:  # noqa: BLE001 - 单只失败跳过, 不拖垮整张卡
                    item = None
                with lock:
                    done += 1
                    _const_state["progress"] = (done, total)
                    if item:
                        flags[sym] = item

            with ThreadPoolExecutor(max_workers=_CONST_WORKERS) as pool:
                list(pool.map(scan, universe))

            _const_state["value"] = _summarize_constituent(spy, qqq, flags, source)
            _const_state["ts"] = time.time()
            _const_state["error"] = None
        except Exception as exc:  # noqa: BLE001 - 后台任务只记录
            _const_state["error"] = str(exc)
            _const_state["ts"] = time.time()
            logger.warning("us constituent breadth failed: %s", exc)
        finally:
            _const_state["pending"] = False

    threading.Thread(target=worker, name="us-constituent", daemon=True).start()


def _scan_position(symbol: str) -> dict | None:
    """单只标的的 52 周位置、距高点回撤与均线站位。

    需要逐只日K (市值前 300 只 ≈ 300 次请求), 全市场不可能, 因此只在后台算。
    """
    bars = _daily_from_tencent(symbol, _POSITION_WINDOW + 15)
    if len(bars) < 60:
        return None
    closes = [b["close"] for b in bars if b.get("close")]
    if len(closes) < 60:
        return None
    window = min(_POSITION_WINDOW, len(bars))
    highs = [b["high"] for b in bars[-window:]]
    lows = [b["low"] for b in bars[-window:]]
    hi, lo, last = max(highs), min(lows), closes[-1]
    if not last or hi <= 0:
        return None
    pos = (last - lo) / (hi - lo) * 100 if hi > lo else None
    dd = (last / hi - 1) * 100 if hi > 0 else None

    def above(n: int) -> bool | None:
        if len(closes) < n:
            return None
        return last > sum(closes[-n:]) / n

    return {
        "symbol": symbol,
        "pos": pos,
        "dd": dd,
        "ma20": above(20),
        "ma50": above(50),
        "ma200": above(200),
        "bars": len(bars),
        "last_date": bars[-1]["date"],
    }


def _pct(vals: list[float], ok) -> float | None:
    return round(sum(1 for v in vals if ok(v)) / len(vals) * 100, 1) if vals else None


def position_stats() -> dict:
    """52 周分位 / 距高点回撤 / 均线站位 —— 回答「现在的位置贵不贵」。

    与 A 股的「站上 MA5/MA20/MA60」对应, 但均线周期换成美股惯例的 20/50/200。

    非阻塞: 缓存新鲜就直接返回, 过期则在后台重算并返回旧值; 冷启动返回 pending
    与当前进度, 由前端显示「已扫 120/300」。全量约 300 次日K请求, 首次 30~60 秒。
    """
    age = time.time() - float(_position_state["ts"] or 0)
    # 还没有值时只要过了 120 秒就重试 (失败后别每 15 秒重扫 300 次请求);
    # 有值时按 1 小时 TTL 刷新。
    if _position_state["value"] is None:
        if age > 120.0:
            _refresh_position_async()
    elif age > _POSITION_TTL:
        _refresh_position_async()
    value = _position_state["value"]
    if value is not None:
        return value
    done, total = _position_state["progress"]
    return {
        "pending": True,
        "progress": done,
        "total": total,
        "universe": _POSITION_UNIVERSE,
        "error": _position_state["error"],
    }


def _refresh_position_async() -> None:
    if _position_state["pending"]:
        return
    _position_state["pending"] = True

    def worker() -> None:
        try:
            rows = [r for r in _all_market_rows() if (_num(r.get("f20")) or 0) > 0]
            rows.sort(key=lambda r: -(_num(r.get("f20")) or 0))
            universe = [str(r.get("f12") or "") for r in rows[:_POSITION_UNIVERSE] if r.get("f12")]
            total = len(universe)
            _position_state["progress"] = (0, total)
            done = 0
            samples: list[dict] = []
            lock = threading.Lock()

            def scan(sym: str) -> None:
                nonlocal done
                try:
                    item = _scan_position(sym)
                except Exception:  # noqa: BLE001 - 单只失败跳过, 不影响整体分位
                    item = None
                with lock:
                    done += 1
                    _position_state["progress"] = (done, total)
                    if item:
                        samples.append(item)

            with ThreadPoolExecutor(max_workers=13) as pool:
                list(pool.map(scan, universe))

            if not samples:
                raise UsMarketError("52周分位: 无有效样本")

            pos = [s["pos"] for s in samples if s["pos"] is not None]
            dd = [s["dd"] for s in samples if s["dd"] is not None]
            buckets = []
            for lo, hi in _POSITION_BUCKETS:
                cnt = sum(1 for v in pos if lo <= v < hi)
                buckets.append({
                    "lo": lo,
                    "hi": None if hi > 100 else hi,
                    "count": cnt,
                    "pct": round(cnt / len(pos) * 100, 1) if pos else None,
                })

            def above_share(key: str) -> tuple[float | None, int]:
                vals = [s[key] for s in samples if s[key] is not None]
                return _pct([1.0 if v else 0.0 for v in vals], lambda x: x > 0), len(vals)

            ma20_pct, n20 = above_share("ma20")
            ma50_pct, n50 = above_share("ma50")
            ma200_pct, n200 = above_share("ma200")
            _position_state["value"] = {
                "pending": False,
                "as_of": datetime.now(US_TZ).isoformat(timespec="seconds"),
                "universe": total,
                "scanned": len(samples),
                "window_days": _POSITION_WINDOW,
                "pos_median": None if _median(pos) is None else round(_median(pos), 1),
                "pos_buckets": buckets,
                "dd_median": None if _median(dd) is None else round(_median(dd), 2),
                "deep_dd_pct": _pct(dd, lambda v: v <= -20.0),
                "near_high_pct": _pct(dd, lambda v: v >= -1.0),
                "above": {
                    "ma20": ma20_pct, "ma50": ma50_pct, "ma200": ma200_pct,
                    "ma20_n": n20, "ma50_n": n50, "ma200_n": n200,
                },
                "date": max((s["last_date"] for s in samples), default=None),
            }
            _position_state["ts"] = time.time()
            _position_state["error"] = None
        except Exception as exc:  # noqa: BLE001 - 后台任务只记录
            _position_state["error"] = str(exc)
            _position_state["ts"] = time.time()  # 失败也记时间, 避免每个请求都重扫一遍
            logger.warning("us position stats failed: %s", exc)
        finally:
            _position_state["pending"] = False

    threading.Thread(target=worker, name="us-position", daemon=True).start()


def ranking(kind: str) -> list[dict]:
    spec = _RANK_SPECS.get(kind)
    if not spec:
        raise UsMarketError(f"unknown ranking: {kind}")
    limit, fid, order = spec
    cached = _cache_get(f"rank:{kind}", _scan_ttl(_RANK_TTL, 120.0))
    if cached is not None:
        return cached
    # 全市场已经在手时直接排序: 比「翻 4 页凑 400 条再筛」更准 —— 涨幅榜前 30 名
    # 一定落在全量里, 不会因为只翻了 4 页而漏掉排在第 500 位的强势股。
    try:
        rows = _all_market_rows()
    except Exception as exc:  # noqa: BLE001 - 全量不可用才走东财分页
        logger.warning("us_market: 榜单改用东财分页 (%s): %s", kind, exc)
        rows = []
    if rows:
        picked: list[dict] = []
        for item in (_quote_row(r) for r in rows):
            if not item["symbol"]:
                continue
            if (item["price"] or 0) < _MIN_PRICE:
                continue
            if (item["amount"] or 0) < _MIN_AMOUNT:
                continue
            picked.append(item)
        key = {"f3": "change_pct", "f6": "amount", "f5": "volume"}[fid]
        picked.sort(key=lambda x: (x.get(key) is None, -(x.get(key) or 0) if order else (x.get(key) or 0)))
        out = picked[:limit]
        _cache_put(f"rank:{kind}", out)
        return out
    # 极端涨跌幅榜被仙股占满, 过滤后常常凑不满一页, 因此最多翻 4 页 (400 条) 凑数
    out: list[dict] = []
    seen: set[str] = set()
    for page in range(1, 5):
        _, rows = _rank_page(page, _PAGE_SIZE, fid, order)
        if not rows:
            break
        for row in rows:
            item = _quote_row(row)
            if not item["symbol"] or item["symbol"] in seen:
                continue
            if (item["price"] or 0) < _MIN_PRICE:
                continue
            if (item["amount"] or 0) < _MIN_AMOUNT:
                continue
            seen.add(item["symbol"])
            out.append(item)
            if len(out) >= limit:
                break
        if len(out) >= limit:
            break
    _cache_put(f"rank:{kind}", out)
    return out


# 涨跌分布分桶: 与 A 股看板 market_overview_builder._pct_band_rows 完全同口径
# (左闭右开, 0 归入 0~1%), 这样两个市场看板上的直方图能直接对照。
_PCT_BANDS: tuple[tuple[str, float | None, float | None], ...] = (
    ("<-5%", None, -5.0),
    ("-5~-3%", -5.0, -3.0),
    ("-3~-1%", -3.0, -1.0),
    ("-1~0%", -1.0, 0.0),
    ("0~1%", 0.0, 1.0),
    ("1~3%", 1.0, 3.0),
    ("3~5%", 3.0, 5.0),
    (">5%", 5.0, None),
)
_STRONG_PCT = 3.0  # 强势/弱势阈值 (与 A 股 KPI 的「涨跌 ≥3%」一致)


def _pct_band_rows(values: list[float]) -> list[dict]:
    """把涨跌幅列表切成 8 档 (只统计家数占比, 供前端画涨跌分布直方图)。"""
    total = len(values) or 1
    out: list[dict] = []
    for label, low, high in _PCT_BANDS:
        if low is None:
            count = sum(1 for v in values if v < high)
        elif high is None:
            count = sum(1 for v in values if v >= low)
        else:
            count = sum(1 for v in values if low <= v < high)
        out.append({"label": label, "count": count, "pct": round(count / total * 100, 2)})
    return out


def compute_breadth() -> dict:
    """涨跌家数 + 涨跌分布。全市场行已在手时直接计数 —— 原来那套「按涨跌幅降序二分定位零轴」
    是东财分页时代的产物 (56 页不能全取, 只能二分省请求), 现在全量一次就位,
    二分反而多绕一圈且更容易在边界上算错。

    除家数外一并给: 平均/中位涨跌幅、强势(≥3%)/弱势(≤−3%)家数、8 档分布 ——
    与 A 股看板「涨跌分布 / 广度」卡同一套展示口径, 前端直接复用同一组件。
    """
    try:
        rows = _all_market_rows()
    except Exception as exc:  # noqa: BLE001
        raise UsMarketError(f"涨跌家数不可用: {exc}") from exc
    if not rows:
        return {
            "total": 0, "up": 0, "down": 0, "flat": 0, "up_pct": None,
            "avg_pct": None, "median_pct": None,
            "strong_up": 0, "strong_down": 0, "strong_threshold": _STRONG_PCT,
            "distribution": [],
        }
    values: list[float] = []
    up = down = flat = 0
    for r in rows:
        v = _num(r.get("f3"))
        if v is None:
            continue
        values.append(v)
        if v > 0:
            up += 1
        elif v < 0:
            down += 1
        else:
            flat += 1
    total = up + down + flat
    return {
        "total": total,
        "up": up,
        "down": down,
        "flat": flat,
        "up_pct": round(up / total * 100.0, 2) if total else None,
        # 单位是百分数 (与 f3 一致, 如 1.98 表示 +1.98%), 前端用 fmtIndexPct 显示
        "avg_pct": round(sum(values) / len(values), 2) if values else None,
        "median_pct": round(float(median(values)), 2) if values else None,
        "strong_up": sum(1 for v in values if v >= _STRONG_PCT),
        "strong_down": sum(1 for v in values if v <= -_STRONG_PCT),
        "strong_threshold": _STRONG_PCT,
        "distribution": _pct_band_rows(values),
    }


def _refresh_breadth_async() -> None:
    if _breadth_state["pending"]:
        return
    _breadth_state["pending"] = True

    def worker() -> None:
        try:
            value = compute_breadth()
            _breadth_state["value"] = value
            _breadth_state["ts"] = time.time()
            _breadth_state["error"] = None
        except Exception as exc:  # noqa: BLE001 - 后台任务只记录, 不抛出
            _breadth_state["error"] = str(exc)
            logger.warning("us breadth failed: %s", exc)
        finally:
            _breadth_state["pending"] = False

    threading.Thread(target=worker, name="us-breadth", daemon=True).start()


def top_by_amount(limit: int = 100) -> dict:
    """全市场当日成交额排序前 N 名（给交易闸门用：成交额全市场 Top100）。

    复用 _all_market_rows 缓存（腾讯优先，盘中 60s / 休市 300s），只保留
    现价 > 0 且成交额 > 0 的标的，按成交额降序给出 1 起排名。
    """
    limit = max(1, min(500, int(limit)))
    rows = _all_market_rows()
    items: list[dict] = []
    for r in rows:
        item = _quote_row(r)
        if not item["symbol"] or (item.get("price") or 0) <= 0:
            continue
        if (item.get("amount") or 0) <= 0:
            continue
        items.append(item)
    items.sort(key=lambda x: x.get("amount") or 0, reverse=True)
    out = []
    for i, item in enumerate(items[:limit], start=1):
        out.append({
            "rank": i, "symbol": item["symbol"], "name": item.get("name") or "",
            "price": item.get("price"), "amount": item.get("amount"),
            "volume": item.get("volume"), "change_pct": item.get("change_pct"),
        })
    return {"as_of": datetime.now(US_TZ).isoformat(timespec="seconds"),
            "count": len(out), "rows": out}


def breadth() -> dict | None:
    """非阻塞: 缓存新鲜就返回, 过期则触发后台刷新并返回旧值 (可能为 None)。"""
    age = time.time() - float(_breadth_state["ts"] or 0)
    if _breadth_state["value"] is None or age > _BREADTH_TTL:
        _refresh_breadth_async()
    return _breadth_state["value"]


def _daily_from_tencent(code: str, days: int) -> list[dict]:
    """腾讯后复权日K, 含当日未收盘 bar 与逐日成交额 (美元)。

    数组字段顺序是 [日期, 开, 收, 高, 低, 量, {}, 换手/振幅, 成交额, {}, 换手],
    与常见 OHLC 顺序不同, 且实测 hfq 是「不复权的原始价」(AAPL 2025-04 首根仍
    是 206 附近), 只是比 qfq 多一天、且带成交额 —— 故选 hfq 而不是 qfq。
    """
    full = _tencent_code(code)
    count = max(30, min(int(days), 1000))
    payload = _http_json_url(f"{_TX_DAILY}?param={urllib.parse.quote(full)},day,,,{count},hfq", timeout=15.0)
    node = (payload.get("data") or {}).get(full) or {}
    rows = node.get("day") or node.get("qfqday") or []
    bars: list[dict] = []
    prev_close: float | None = None
    for row in rows:
        if not isinstance(row, list) or len(row) < 6:
            continue
        try:
            close = float(row[2])
        except (TypeError, ValueError):
            continue
        amount = None
        if len(row) > 8:
            try:
                amount = float(row[8]) or None
            except (TypeError, ValueError):
                amount = None
        bars.append({
            "date": str(row[0])[:10],
            "open": float(row[1]),
            "close": close,
            "high": float(row[3]),
            "low": float(row[4]),
            "volume": float(row[5]),
            "amount": amount,
            "change_pct": round((close / prev_close - 1.0) * 100.0, 4) if prev_close else None,
        })
        prev_close = close
    return bars


def _daily_from_eastmoney(secid: str, days: int) -> list[dict]:
    """东财日K兜底 (本机 push2his 整条不可达, 留着备用)。"""
    payload = _em_json(
        f"{_PUSH2HIS}/stock/kline/get",
        {
            "secid": secid,
            "klt": 101,
            "fqt": 1,
            "lmt": max(1, min(days, 1000)),
            "end": "20500101",
            "fields1": "f1,f2,f3,f4,f5,f6",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
        },
        timeout=15.0,
    )
    data = _data_or_raise(payload, "kline")
    bars: list[dict] = []
    for line in data.get("klines") or []:
        parts = str(line).split(",")
        if len(parts) < 8:
            continue
        try:
            bars.append(
                {
                    "date": parts[0],
                    "open": float(parts[1]),
                    "close": float(parts[2]),
                    "high": float(parts[3]),
                    "low": float(parts[4]),
                    "volume": float(parts[5]),
                    "amount": float(parts[6]) if parts[6] not in ("", "-") else None,
                    "change_pct": float(parts[8]) if len(parts) > 8 and parts[8] not in ("", "-") else None,
                }
            )
        except (TypeError, ValueError):
            continue
    return bars


def _daily_from_tickflow(code: str, days: int) -> list[dict]:
    """东财不可达时的兜底: TickFlow 免费档日K (历史, 盘中不更新)。"""
    from app.tickflow.client import get_client

    raw = get_client().klines.batch([f"{code}.US"], count=max(1, min(days, 1000)), as_dataframe=False)
    series = raw.get(f"{code}.US") or {}
    stamps = series.get("timestamp") or []
    bars: list[dict] = []
    for idx, ts in enumerate(stamps):
        try:
            day = datetime.fromtimestamp(int(ts) / 1000, tz=US_TZ).date().isoformat()
            close = float(series["close"][idx])
            volume = float(series["volume"][idx])
            bars.append(
                {
                    "date": day,
                    "open": float(series["open"][idx]),
                    "close": close,
                    "high": float(series["high"][idx]),
                    "low": float(series["low"][idx]),
                    "volume": volume,
                    "amount": None,
                    "change_pct": None,
                }
            )
        except (KeyError, IndexError, TypeError, ValueError):
            continue
    return bars


def _append_live_bar(bars: list[dict], quote: dict | None) -> bool:
    """把当天的实时报价拼成一根「进行中」的日线。

    TickFlow 免费档的日K只包含已收盘的交易日 (实测盘中最后一条是前一日),
    不补这一根, 看盘页的图就永远慢一天。返回是否追加成功。
    """
    if not quote or not quote.get("price"):
        return False
    today = datetime.now(US_TZ).date().isoformat()
    if bars and bars[-1]["date"] >= today:
        return False
    row = {
        "date": today,
        "open": quote.get("open") or quote["price"],
        "close": quote["price"],
        "high": quote.get("high") or quote["price"],
        "low": quote.get("low") or quote["price"],
        "volume": quote.get("volume") or 0.0,
        "amount": quote.get("amount"),
        "change_pct": quote.get("change_pct"),
        "live": True,
    }
    if not row["volume"]:
        return False  # 当日还没成交 (节假日/未开盘), 不补假数据
    bars.append(row)
    return True


def daily(symbol: str, days: int = 180) -> dict:
    code = _norm_symbol(symbol)
    if not code:
        raise UsMarketError("empty symbol")
    days = max(20, min(int(days or 180), 1000))
    # 盘中最后一根 bar 是「进行中」的, 缓存必须短; 休市后数据不再变化, 拉到 5 分钟
    kline_ttl = 10.0 if market_state().get("state") == "open" else _KLINE_TTL
    cached = _cache_get(f"kline:{code}:{days}", kline_ttl)
    if cached is not None:
        return cached
    quote = None
    try:
        quote = next((q for q in quotes([code]) if q["symbol"] == code), None)
    except Exception:  # noqa: BLE001 - 报价只用于补当日与标题
        quote = None

    # 腾讯优先: 它是目前唯一同时给「完整历史 + 当日未收盘 bar + 成交额」的源。
    # 盘中缓存压到 10s, 让最后一根随实时报价一起动。
    source = "tencent"
    bars: list[dict] = []
    if time.time() >= _tx_kline_block_until:
        try:
            bars = _daily_from_tencent(code, days)
        except Exception as exc:  # noqa: BLE001 - 腾讯失败降级
            logger.info("us kline tencent failed (%s), fallback to eastmoney", exc)
            bars = []
            globals()["_tx_kline_block_until"] = time.time() + 300.0
    if not bars and time.time() >= _em_kline_block_until:
        source = "eastmoney"
        try:
            bars = _daily_from_eastmoney(_secid(code), days)
        except Exception as exc:  # noqa: BLE001 - 东财失败走兜底
            logger.info("us kline eastmoney failed (%s), fallback to tickflow", exc)
            bars = []
            # 实测该主机对本机会直接断开连接, 熔断 5 分钟, 免得每次点开都白等一次超时
            globals()["_em_kline_block_until"] = time.time() + 300.0
    if not bars:
        source = "tickflow"
        bars = _daily_from_tickflow(code, days)
    if not bars:
        raise UsMarketError(f"无 {code} 的日K数据")
    live = _append_live_bar(bars, quote)
    if not live and bars:
        today = datetime.now(US_TZ).date().isoformat()
        if bars[-1].get("date") == today and (bars[-1].get("volume") or 0) > 0:
            bars[-1]["live"] = True
            live = market_state().get("state") in ("open", "pre", "post")
    out = {
        "symbol": code,
        "name": (quote or {}).get("name") or "",
        "source": source,
        "live_bar": live,
        "bars": bars,
    }
    # 盘中K线要跟着实时走, 收盘后再拉长缓存
    _cache_put(f"kline:{code}:{days}", out)
    return out


# 区块名 → 该区块自己的缓存键。上游挂掉时用它回退到最后一份成功值,
# 让页面保持可读 (由 stale 字段标明), 而不是整块空白。
_STALE_KEY: dict[str, str] = {
    "indices": "indices",
    "gainers": "rank:gainers",
    "losers": "rank:losers",
    "turnover": "rank:turnover",
    "volume": "rank:volume",
    "volume_stats": "volume_stats",
    "activity": "activity",
    "dispatch": "dispatch",
    "sentiment": "sentiment",
    "volatility": "volatility_stale",
    "fear_greed": "fear_greed",
    "index_ma": "index_ma",
}

# 整轮组装的总截止时间。单个上游慢/挂时, 未完成的区块以 stale 或空值收尾,
# 必须早于前端 30s 请求超时 —— 否则整页弹「请求超时」, 连已就绪的区块也看不到。
_OVERVIEW_DEADLINE = 20.0


def overview() -> dict:
    """一次组装看盘所需全部数据; 单区块失败只在 errors 里记账, 不整体失败。

    为什么不再「一个区块挂掉就 503」: 2026-11-30 东财按 IP 限流, 13 个区块同时失败,
    前端整页弹「行情接口不可用」, 连腾讯能给的指数、CNN 恐慌贪婪、CBOE 波动率一起黑了。
    现在改为: 单区块失败 → 回退该区块上次成功值 (stale) → 仍无值则留空;
    只有**所有区块都拿不到任何数据**时才 503, 那时确实是全线不可用。

    2026-12-18 起再加一层总截止 (20s): 上游连接被对端 hang 住时, 单个区块可能拖过
    前端 30s 超时, 导致整页白屏; 到时未完成的区块记 errors['超时'] 并回退 stale。
    """
    started = _now()
    errors: dict[str, str] = {}
    stale: list[str] = []

    def guarded(name: str, fn):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - 各区块独立降级
            errors[name] = str(exc)
            logger.warning("us overview %s failed: %s", name, exc)
            key = _STALE_KEY.get(name)
            if key:
                last = _cache_peek(key)
                if last is not None:
                    stale.append(name)
                    return last
            return None

    executor = ThreadPoolExecutor(max_workers=13, thread_name_prefix="us-overview")
    futures: dict[str, Any] = {}
    try:
        futures = {
            "indices": executor.submit(guarded, "indices", indices),
            "gainers": executor.submit(guarded, "gainers", lambda: ranking("gainers")),
            "losers": executor.submit(guarded, "losers", lambda: ranking("losers")),
            "turnover": executor.submit(guarded, "turnover", lambda: ranking("turnover")),
            "volume": executor.submit(guarded, "volume", lambda: ranking("volume")),
            "sentiment": executor.submit(guarded, "sentiment", sentiment_sample),
            "volume_stats": executor.submit(guarded, "volume_stats", volume_stats),
            "activity": executor.submit(guarded, "activity", activity_stats),
            "dispatch": executor.submit(guarded, "dispatch", dispatch_stats),
            "volatility": executor.submit(guarded, "volatility", volatility_stats),
            "fear_greed": executor.submit(guarded, "fear_greed", fear_greed_stats),
            "index_ma": executor.submit(guarded, "index_ma", index_ma_stats),
            "constituent": executor.submit(guarded, "constituent", constituent_breadth),
            "position": executor.submit(guarded, "position", position_stats),
        }
        _, pending = wait(futures.values(), timeout=_OVERVIEW_DEADLINE)
        result: dict[str, Any] = {}
        for name, fut in futures.items():
            if fut in pending:
                errors.setdefault(name, f"超时（>{_OVERVIEW_DEADLINE:.0f}s）")
                logger.warning("us overview %s timeout (>%.0fs)", name, _OVERVIEW_DEADLINE)
                key = _STALE_KEY.get(name)
                last = _cache_peek(key) if key else None
                if last is not None:
                    stale.append(name)
                    result[name] = last
                else:
                    result[name] = None
            else:
                result[name] = fut.result()
    finally:
        # 不等待卡住的上游线程: 它们继续在后台跑, 完成后自然写回各自缓存。
        for fut in futures.values():
            fut.cancel()
        executor.shutdown(wait=False, cancel_futures=True)

    state = market_state()
    body = {
        "as_of": datetime.now(US_TZ).isoformat(timespec="seconds"),
        "source": "eastmoney",
        "market": state,
        "indices": result.get("indices") or [],
        "breadth": breadth(),
        "sentiment": result.get("sentiment"),
        "volume_stats": result.get("volume_stats"),
        "activity": result.get("activity"),
        "dispatch": result.get("dispatch"),
        "volatility": result.get("volatility"),
        "fear_greed": result.get("fear_greed"),
        "index_ma": result.get("index_ma") or [],
        "constituent": result.get("constituent"),
        "position": result.get("position"),
        "rankings": {k: (result.get(k) or []) for k in ("gainers", "losers", "turnover", "volume")},
        "errors": errors,
        "stale": sorted(set(stale)),
        "degraded": bool(errors),
        "took_ms": int((_now() - started) * 1000),
    }
    # 顶层 source 记「指数实际来自哪个源」: 东财挂掉时指数由腾讯兜底, 报 eastmoney 会误导。
    idx_src = next((t.get("source") for t in body["indices"] if t.get("source")), None)
    if idx_src:
        body["source"] = idx_src
    # 全市场扫描是另一条链路 (涨跌统计/换手/背离/榜单都从它派生), 来源单独标,
    # 否则腾讯行情 + 东财指数这种混合状态下, 一个 source 说不清数是谁给的。
    body["scan_source"] = _cache_peek("all_rows_src") or None
    # 情绪雷达: 与 A 股/港股共用 market_emotion 的统一六维骨架 (指数/广度/量能/
    # 风险偏好/抗跌/动量), 按自身历史分位计分; 半日市量能置空取中性, 不再被误判缩量。
    try:
        from app.services import market_emotion

        metrics, data_date = market_emotion.metrics_from_overview("us", body)
        body["emotion"] = market_emotion.evaluate("us", metrics, data_date)
    except Exception as exc:  # noqa: BLE001 - 评分失败不影响看盘其余区块
        logger.warning("us overview emotion failed: %s", exc)
        body["emotion"] = None
    has_data = bool(
        body["indices"]
        or body["rankings"]["gainers"]
        or body["rankings"]["losers"]
        or body["rankings"]["turnover"]
        or body["rankings"]["volume"]
        or body["activity"]
        or body["dispatch"]
        or body["volume_stats"]
        or body["sentiment"]
        or body["volatility"]
        or body["fear_greed"]
    )
    if not has_data:
        raise UsMarketError("; ".join(f"{k}: {v}" for k, v in errors.items()) or "行情数据全部不可用")
    return body


def warm_up() -> None:
    """启动预热: 名单(7s) + 全市场批量报价(1.6s) + 日K派生(后台 25s)。

    这三步都是首屏硬成本, 且清单 12h、日K派生 6h 才失效。启动时先跑一轮,
    用户第一次打开 /us 看到的就是热缓存。任何一步失败都静默 —— 页面被打开时
    会自己再触发, 不该让预热异常影响服务启动。
    """
    try:
        _us_universe()
        _all_market_rows()
    except Exception as exc:  # noqa: BLE001 - 预热失败不影响服务
        logger.debug("us_market: 预热跳过 (%s)", exc)
