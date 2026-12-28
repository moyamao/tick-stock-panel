"""港股看盘数据 (东方财富港股列表 + 腾讯港股报价/分时/日K)。

与美股看盘 (us_market) 同版式、同口径, 但按港股市场做了本地化:
- 指数: 恒生指数 / 恒生科技 / 国企指数 / 红筹指数 (腾讯报价, 东财兜底);
- 全市场: 东财港股主板+创业板 (m:128 t:3 + t:4, 约 2,900 只), 不含 ETF / 权证 / CBBC;
- 交易时段: 09:30-12:00 + 13:00-16:00 (330 分钟), 午间 12:00-13:00 为休市;
- 量能: 指数成交额 (HKD) vs 近 63 个交易日中位, 与 A 股/美股窗口一致;
- 波动率: 恒指波幅指数 VHSI (腾讯 hkVHSI);
- 恐慌贪婪: CNN 只覆盖美股, 港股改为本地合成的 7 项情绪指数 (来源标 hk_composite),
  历史按日落盘 data/hk_cache/fear_greed_history.json, 冷启动前几天前值为空;
- 52 周位置 / 均线广度: 市值前 300 只逐只取腾讯日K (后台上跑, 与美股同款非阻塞)。

口径与坑 (均为实测):
- 腾讯港股日K: `hkfqkline/get` 取 qfq, 个股返回 `qfqday`, 指数/VHSI 返回 `day`;
  数组序 [日期, 开, 收, 高, 低, 量, {}, 换手, 成交额(万HKD), ...];
  注意指数行第 5 位是成交额 (HKD) 不是股数, 统一用第 8 位 × 10000 得成交额。
- 腾讯港股分时: `hkMinute/query` 行格式 `HHMM 价格 累计量 累计额`, 累计额直接可用,
  均价 = 累计额 / 累计量, 不必再用「价×量」近似。
- 东财港股 clist 的 f6 (成交额) / f20 (市值) 单位是港元; f8 换手率 / f10 量比 /
  f24 60日涨跌幅 / f25 年初至今涨跌幅与 A 股口径一致。
"""

from __future__ import annotations

import http.client
import json
import logging
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime
from statistics import median
from typing import Any
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

HK_TZ = ZoneInfo("Asia/Hong_Kong")

_PUSH2 = "https://push2.eastmoney.com/api/qt"
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Referer": "https://quote.eastmoney.com/",
    "Accept": "*/*",
}
_TX_QUOTE = "https://qt.gtimg.cn/q="
_TX_MINUTE = "https://web.ifzq.gtimg.cn/appstock/app/hkMinute/query"
_TX_DAILY = "https://web.ifzq.gtimg.cn/appstock/app/hkfqkline/get"
_TX_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Referer": "https://gu.qq.com/",
    "Accept": "*/*",
}

# 港股连续交易 09:30-12:00 + 13:00-16:00, 共 330 分钟
HK_SESSION_MINUTES = 330
_HK_MORNING_MINUTES = 150   # 09:30-12:00
_HK_AFTERNOON_MINUTES = 180  # 13:00-16:00

# 港股主板 + 创业板 (排除 ETF/杠杆产品/权证/CBBC)
_STOCK_FS = "m:128+t:3,m:128+t:4"
_PAGE_SIZE = 100

_INDEX_TILES: tuple[dict[str, Any], ...] = (
    {"code": "HSI", "name": "恒生指数", "tx": "hkHSI", "em_secid": "100.HSI"},
    {"code": "HSTECH", "name": "恒生科技", "tx": "hkHSTECH", "em_secid": None},
    {"code": "HSCEI", "name": "国企指数", "tx": "hkHSCEI", "em_secid": "100.HSCEI"},
    {"code": "HSCCI", "name": "红筹指数", "tx": "hkHSCCI", "em_secid": None},
)

# 量能对比的指数 (成交额口径, 与美股三指数同构)
_TX_INDEX_CODES: dict[str, str] = {
    "HSI": "hkHSI",
    "HSTECH": "hkHSTECH",
    "HSCEI": "hkHSCEI",
}

_TX_VHSI = "hkVHSI"

_RANK_FIELDS = "f2,f3,f4,f5,f6,f8,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f24,f25,f124"
_EM_ROW_FIELDS = "f2,f3,f4,f5,f6,f8,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f24,f25,f124"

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

_cache: dict[str, tuple[float, Any]] = {}
_cache_lock = threading.Lock()
_scan_lock = threading.Lock()

# 榜单过滤门槛: 港股大量细价股 (价格 0.0x, 成交额几万港元), 不过滤涨幅榜会被
# 单日翻倍的小票占满。1 港元 / 200 万港元与美股的 $1 / $2M 量级对齐。
_MIN_PRICE = 1.0
_MIN_AMOUNT = 2_000_000.0

# 情绪动量取样阈值 (港元): 市值 ≥ 20 亿 / 成交额 ≥ 2000 万
_SENTIMENT_MIN_CAP = 2e9
_SENTIMENT_MIN_AMOUNT = 2e7
_SENTIMENT_SIDE = 20
_SENTIMENT_MIN_SAMPLE = 3
_SENTIMENT_TTL = 60.0


class HkMarketError(RuntimeError):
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
    """读最后一份成功值, 忽略 TTL —— 上游不可用时用它顶上。"""
    with _cache_lock:
        hit = _cache.get(key)
    return hit[1] if hit else None


def _http_json(url: str, params: dict[str, Any], *, timeout: float = 12.0) -> dict:
    query = urllib.parse.urlencode(params)
    req = urllib.request.Request(f"{url}?{query}", headers=_HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    if not raw:
        raise HkMarketError(f"empty response: {url}")
    payload = json.loads(raw.decode("utf-8", "replace"))
    if not isinstance(payload, dict):
        raise HkMarketError(f"unexpected payload: {url}")
    return payload


# ===== 东财 push2 可用性治理 (与美股服务同一套) =====
_EM_COOLDOWN = 45.0
_EM_COOLDOWN_MAX = 600.0
_EM_FAIL_STREAK = 3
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
        if _em_state["streak"] >= _EM_FAIL_STREAK and time.time() >= _em_state["until"]:
            cool = _em_state["cool"]
            _em_state["until"] = time.time() + cool
            _em_state["cool"] = min(cool * 2, _EM_COOLDOWN_MAX)
            logger.warning(
                "hk_market: 东财接口连续 %s 次连接重置, 短路 %.0fs",
                _em_state["streak"], cool,
            )


def _is_transient(exc: BaseException) -> bool:
    if isinstance(exc, (ConnectionResetError, ConnectionAbortedError, http.client.RemoteDisconnected,
                        TimeoutError, socket.timeout)):
        return True
    if isinstance(exc, urllib.error.URLError):
        reason = getattr(exc, "reason", None)
        return isinstance(reason, (ConnectionResetError, ConnectionAbortedError,
                                   TimeoutError, socket.timeout))
    return False


def _em_json(url: str, params: dict[str, Any], *, timeout: float = 12.0, attempts: int = 3) -> dict:
    if not _em_available():
        raise HkMarketError("东财接口冷却中 (连续连接重置), 本轮跳过")
    with _em_lock:
        probing = _em_state["streak"] >= _EM_FAIL_STREAK
    if probing:
        attempts = 1
    last: BaseException | None = None
    for i in range(attempts):
        try:
            payload = _http_json(url, params, timeout=timeout)
        except Exception as exc:  # noqa: BLE001 - 按类型决定是否重试
            last = exc
            if not _is_transient(exc) or i == attempts - 1:
                break
            time.sleep(0.15 * (2 ** i))
            continue
        _em_ok()
        return payload
    _em_fail()
    raise last if last else HkMarketError(f"eastmoney failed: {url}")


def _data_or_raise(payload: dict, what: str) -> Any:
    data = payload.get("data")
    if data is None:
        raise HkMarketError(f"{what}: data is null (rc={payload.get('rc')})")
    return data


def _num(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _to_float(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out and out not in (float("inf"), float("-inf")) else None


def _median(vals: list[float]) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


# ===== 代码归一 =====
_INDEX_CODES = {"HSI", "HSTECH", "HSCEI", "HSCCI", "VHSI"}


def _norm_symbol(symbol: str) -> str:
    """00700 / 700 / hk00700 / 0700.HK → 00700; 指数代码保持原样。"""
    text = str(symbol or "").strip().upper()
    for suffix in (".HK",):
        if text.endswith(suffix):
            text = text[: -len(suffix)]
    if text.startswith("HK") and text[2:].isdigit():
        text = text[2:]
    if text in _INDEX_CODES:
        return text
    if text.isdigit():
        return text.zfill(5)
    return text


def _tx_code(symbol: str) -> str:
    code = _norm_symbol(symbol)
    if not code:
        raise HkMarketError("empty symbol")
    if code in _INDEX_CODES:
        return f"hk{code}"
    return f"hk{code}"


def _em_secid(symbol: str) -> str:
    code = _norm_symbol(symbol)
    if code in ("HSI", "HSCEI"):
        return f"100.{code}"
    if not code.isdigit():
        raise HkMarketError(f"未找到港股代码: {code}")
    return f"128.{code}"


def _http_text(
    url: str, *, timeout: float = 12.0, encoding: str = "utf-8", headers: dict[str, str] | None = None
) -> str:
    req = urllib.request.Request(url, headers=headers or _TX_HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    if not raw:
        raise HkMarketError(f"empty response: {url}")
    return raw.decode(encoding, "replace")


def _http_json_url(url: str, *, timeout: float = 12.0) -> dict:
    text = _http_text(url, timeout=timeout)
    body = text.strip()
    if not body.startswith("{"):
        start = body.find("{")
        if start < 0:
            raise HkMarketError(f"非 JSON 响应: {url}")
        body = body[start:]
    payload = json.loads(body)
    if not isinstance(payload, dict):
        raise HkMarketError(f"unexpected payload: {url}")
    return payload


# ===== 腾讯报价 =====
def _parse_tencent_quote(fields: list[str]) -> dict:
    """腾讯港股报价字段: 1 名称 / 2 代码 / 3 现价 / 4 昨收 / 5 开盘 / 6 量 /
    30 时间 / 31 涨跌额 / 32 涨跌幅 / 33 最高 / 34 最低 / 37 成交额(HKD)。"""
    def pick(idx: int) -> str:
        return fields[idx] if idx < len(fields) else ""

    price = _to_float(pick(3))
    prev = _to_float(pick(4))
    change_pct = _to_float(pick(32))
    if change_pct is None and price and prev:
        change_pct = (price / prev - 1) * 100.0
    return {
        "symbol": _norm_symbol(pick(2)),
        "name": pick(1),
        "price": price,
        "prev_close": prev,
        "open": _to_float(pick(5)),
        "high": _to_float(pick(33)),
        "low": _to_float(pick(34)),
        "volume": _to_float(pick(6)),
        "amount": _to_float(pick(37)),
        "change": _to_float(pick(31)),
        "change_pct": change_pct,
        "quote_time": pick(30),
    }


# 新浪港股实时报价 (rt_hk): 实测 2026-12-18 腾讯 qt.gtimg.cn 的港股/指数报价滞后
# 约 15 分钟 (13:58 的价 14:13 才刷新), 新浪 rt_hk 与东财分时都是实时, 所以实时报价
# 统一走新浪 (80 只/次 8 并发, 全市场 2900 只 ~0.8s); 腾讯只作兜底, 以及补换手率/
# 市值这类新浪列表没有的字段 (这些字段对 15 分钟延迟不敏感)。
_SINA_RT = "https://hq.sinajs.cn/list="
_SINA_RT_BATCH = 80
_SINA_RT_WORKERS = 8
# 新浪列表已是实时的字段: 腾讯批量报价补全时不得用滞后值覆盖
_RT_ROW_KEYS = frozenset({"f2", "f3", "f4", "f5", "f6", "f14", "f15", "f16", "f17", "f18"})


def _parse_sina_rt_line(line: str) -> dict | None:
    """新浪 rt_hk 行 → 与 _parse_tencent_quote 同构的 dict。

    字段: 0 英文名 / 1 中文名 / 2 今开 / 3 昨收 / 4 最高 / 5 最低 / 6 最新 /
    7 涨跌额 / 8 涨跌幅(%) / 11 成交额(HKD) / 12 成交量(股) / 17 日期 / 18 时间。
    """
    if '="' not in line:
        return None
    key, body = line.split('="', 1)
    code = key.rsplit("rt_hk", 1)[-1].strip()
    if not code:
        return None
    fields = body.rstrip('";\n').split(",")
    if len(fields) < 19:
        return None
    price = _to_float(fields[6])
    prev = _to_float(fields[3])
    change_pct = _to_float(fields[8])
    if change_pct is None and price and prev:
        change_pct = (price / prev - 1) * 100.0
    day = fields[17].strip()
    clock = fields[18].strip()
    return {
        "symbol": _norm_symbol(code),
        "name": fields[1].strip(),
        "price": price,
        "prev_close": prev,
        "open": _to_float(fields[2]),
        "high": _to_float(fields[4]),
        "low": _to_float(fields[5]),
        "volume": _to_float(fields[12]),
        "amount": _to_float(fields[11]),
        "change": _to_float(fields[7]),
        "change_pct": change_pct,
        "quote_time": f"{day} {clock}".strip(),
    }


def _sina_rt_quotes(codes: list[str]) -> dict[str, dict]:
    """批量取新浪港股实时报价, 返回 {code: row}; 单批失败静默跳过 (调用方自行兜底)。"""
    wanted = list(dict.fromkeys(c for c in (_norm_symbol(s) for s in codes) if c))
    if not wanted:
        return {}
    chunks = [wanted[i:i + _SINA_RT_BATCH] for i in range(0, len(wanted), _SINA_RT_BATCH)]
    out: dict[str, dict] = {}

    def fetch(chunk: list[str]) -> dict[str, dict]:
        url = f"{_SINA_RT}{','.join('rt_hk' + c for c in chunk)}"
        try:
            text = _http_text(url, timeout=12.0, encoding="gbk", headers=_SINA_HEADERS)
        except Exception:  # noqa: BLE001 - 单批失败不拖垮整轮
            return {}
        got: dict[str, dict] = {}
        for line in text.splitlines():
            row = _parse_sina_rt_line(line)
            if row and row.get("symbol") and row.get("price") is not None:
                got[row["symbol"]] = row
        return got

    with ThreadPoolExecutor(max_workers=min(_SINA_RT_WORKERS, len(chunks))) as pool:
        for part in pool.map(fetch, chunks):
            out.update(part)
    return out


def tencent_quote(symbol: str) -> dict | None:
    """单只实时报价: 新浪 rt_hk 为主 (实时), 腾讯 qt 兜底 (港股实测滞后 ~15 分钟)。"""
    code = _norm_symbol(symbol)
    if not code:
        raise HkMarketError("empty symbol")
    cached = _cache_get(f"txq:{code}", _QUOTE_TTL)
    if cached is not None:
        return cached
    row = _sina_rt_quotes([code]).get(code)
    if row is None:
        text = _http_text(f"{_TX_QUOTE}{_tx_code(code)}", timeout=8.0, encoding="gbk")
        if '="' not in text:
            return None
        fields = text.split('="', 1)[1].rstrip('";\n').split("~")
        if len(fields) < 35:
            return None
        row = _parse_tencent_quote(fields)
    _cache_put(f"txq:{code}", row)
    return row


def _tx_batch_quotes(codes: list[str]) -> list[dict]:
    """腾讯批量报价 (一次最多 ~60 只), 返回解析后的行。"""
    if not codes:
        return []
    keys = ",".join(_tx_code(c) for c in codes)
    text = _http_text(f"{_TX_QUOTE}{keys}", timeout=15.0, encoding="gbk")
    out: list[dict] = []
    for line in text.splitlines():
        if '="' not in line or "none_match" in line:
            continue
        fields = line.split('="', 1)[1].rstrip('";').split("~")
        if len(fields) < 35:
            continue
        row = _parse_tencent_quote(fields)
        if row.get("symbol"):
            out.append(row)
    return out


def quotes(symbols: list[str]) -> list[dict]:
    codes = [c for c in (_norm_symbol(s) for s in symbols) if c]
    if not codes:
        return []
    key = "quotes:" + ",".join(sorted(codes))
    cached = _cache_get(key, _QUOTE_TTL)
    if cached is not None:
        return cached
    rt = _sina_rt_quotes(codes)
    rows = [rt[c] for c in codes if c in rt]
    if not rows:
        rows = _tx_batch_quotes(codes)
    if not rows:
        raise HkMarketError("港股报价为空")
    _cache_put(key, rows)
    return rows


# ===== 交易时段 =====
def market_state(now: datetime | None = None) -> dict:
    """香港时间口径的粗略盘口状态 (不含节假日与半日市)。"""
    now = (now or datetime.now(HK_TZ)).astimezone(HK_TZ)
    minutes = now.hour * 60 + now.minute
    weekend = now.weekday() >= 5
    if weekend:
        state, label = "closed", "周末休市"
    elif minutes < 9 * 60:
        state, label = "closed", "休市"
    elif minutes < 9 * 60 + 30:
        state, label = "pre", "盘前"
    elif minutes < 12 * 60:
        state, label = "open", "盘中"
    elif minutes < 13 * 60:
        state, label = "break", "午间休市"
    elif minutes < 16 * 60:
        state, label = "open", "盘中"
    else:
        state, label = "closed", "休市"
    stamp = now.strftime("%Y-%m-%d %H:%M:%S")
    day = now.date().isoformat()
    return {
        "state": state,
        "label": label,
        "et_time": stamp,
        "et_date": day,
        "hk_time": stamp,
        "hk_date": day,
    }


def _scan_ttl(live: float, closed: float) -> float:
    return live if market_state()["state"] in ("open", "break") else closed


def _session_minutes() -> list[str]:
    """09:30-11:59 与 13:00-15:59 的 330 个分钟标签。"""
    out: list[str] = []
    for idx in range(_HK_MORNING_MINUTES):
        m = 9 * 60 + 30 + idx
        out.append(f"{m // 60:02d}:{m % 60:02d}")
    for idx in range(_HK_AFTERNOON_MINUTES):
        m = 13 * 60 + idx
        out.append(f"{m // 60:02d}:{m % 60:02d}")
    return out


def _session_progress(state: dict) -> float:
    """已过交易时段的百分比 (0-100), 午间休市停在 45.5%。"""
    if state.get("state") == "pre":
        return 0.0
    if state.get("state") == "break":
        return round(_HK_MORNING_MINUTES / HK_SESSION_MINUTES * 100, 1)
    now = datetime.now(HK_TZ)
    minutes = now.hour * 60 + now.minute
    if state.get("state") == "closed":
        if now.weekday() >= 5 or minutes >= 16 * 60:
            return 100.0
        return 0.0  # 开盘前 (或节假日) 记 0
    if minutes < 12 * 60:
        elapsed = max(0, minutes - (9 * 60 + 30))
    elif minutes < 13 * 60:
        elapsed = _HK_MORNING_MINUTES
    else:
        elapsed = _HK_MORNING_MINUTES + max(0, minutes - 13 * 60)
    clamped = max(0.0, min(float(HK_SESSION_MINUTES), float(elapsed)))
    return round(clamped / HK_SESSION_MINUTES * 100, 1)


# ===== 指数 =====
def _indices_from_tencent() -> list[dict]:
    # 指数报价也走新浪 rt_hk (实时); 腾讯 qt 的指数报价实测同样滞后 ~15 分钟, 只补缺
    rt = _sina_rt_quotes([tile["tx"][2:] for tile in _INDEX_TILES])
    rows: dict[str, dict] = {}
    for tile in _INDEX_TILES:
        row = rt.get(tile["code"])
        if row:
            rows[tile["tx"]] = row
    missing = {tile["code"]: tile["tx"] for tile in _INDEX_TILES if tile["tx"] not in rows}
    if missing:
        text = _http_text(f"{_TX_QUOTE}{','.join(missing.values())}", timeout=8.0, encoding="gbk")
        for line in text.splitlines():
            if '="' not in line:
                continue
            key = line.split("=", 1)[0].strip().removeprefix("v_")
            fields = line.split('="', 1)[1].rstrip('";').split("~")
            if len(fields) < 35:
                continue
            rows[key] = _parse_tencent_quote(fields)
    out: list[dict] = []
    for tile in _INDEX_TILES:
        row = rows.get(tile["tx"])
        if not row:
            continue
        item = dict(row)
        item["code"] = tile["code"]
        item["name"] = tile["name"]
        item["proxy"] = False
        item["market"] = "INDEX"
        item["source"] = "sina" if tile["code"] in rt else "tencent"
        out.append(item)
    if not out:
        raise HkMarketError("港股指数报价为空")
    return out


def _indices_from_eastmoney() -> list[dict]:
    tiles = [t for t in _INDEX_TILES if t.get("em_secid")]
    secids = ",".join(t["em_secid"] for t in tiles)
    payload = _em_json(
        f"{_PUSH2}/ulist.np/get",
        {"secids": secids, "fltt": 2, "invt": 2, "fields": _RANK_FIELDS},
    )
    data = _data_or_raise(payload, "indices")
    by_code = {str(r.get("f12") or ""): r for r in (data.get("diff") or [])}
    out: list[dict] = []
    for tile in tiles:
        row = by_code.get(tile["code"])
        if not row:
            continue
        item = _quote_row(row)
        item["code"] = tile["code"]
        item["name"] = tile["name"]
        item["proxy"] = False
        item["source"] = "eastmoney"
        out.append(item)
    return out


def indices() -> list[dict]:
    """四大指数: 腾讯 → 东财 → 上次成功值, 三级降级。"""
    cached = _cache_get("indices", _scan_ttl(_INDEX_TTL, 60.0))
    if cached is not None:
        return cached
    last_exc: Exception | None = None
    for source in (_indices_from_tencent, _indices_from_eastmoney):
        try:
            out = source()
        except Exception as exc:  # noqa: BLE001 - 逐个源降级
            last_exc = exc
            logger.warning("hk indices %s failed: %s", source.__name__, exc)
            continue
        if out:
            _cache_put("indices", out)
            return out
    stale = _cache_peek("indices")
    if stale:
        logger.warning("hk indices: 全部数据源失败, 返回上次成功值 (%s 只)", len(stale))
        return stale
    raise last_exc or HkMarketError("indices unavailable")


# ===== 全市场行情 (东财港股列表) =====
def _quote_row(row: dict) -> dict:
    price = _num(row.get("f2"))
    prev = _num(row.get("f18"))
    change_pct = _num(row.get("f3"))
    if change_pct is None and price is not None and prev:
        change_pct = (price / prev - 1.0) * 100.0
    return {
        "symbol": str(row.get("f12") or ""),
        "name": str(row.get("f14") or ""),
        "market": "HK",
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


def _em_all_rows() -> list[dict]:
    """东财港股全市场分页 (约 2,900 只 / 30 页 / 4 并发约 1.5s)。"""
    def fetch(pn: int) -> tuple[int, list[dict]]:
        try:
            payload = _em_json(
                f"{_PUSH2}/clist/get",
                {
                    "pn": pn, "pz": _PAGE_SIZE, "po": 1, "np": 1,
                    "fltt": 2, "invt": 2, "fid": "f6", "fs": _STOCK_FS,
                    "fields": _EM_ROW_FIELDS,
                },
                timeout=12.0,
                attempts=2,
            )
            data = payload.get("data") or {}
            return int(data.get("total") or 0), list(data.get("diff") or [])
        except Exception as exc:  # noqa: BLE001 - 单页失败不拖垮整轮
            logger.warning("hk_market: 全市场第 %s 页失败: %s", pn, exc)
            return 0, []

    total, first = fetch(1)
    if total <= 0 and not first:
        raise HkMarketError("东财港股列表首页为空")
    rows = list(first)
    pages = (total + _PAGE_SIZE - 1) // _PAGE_SIZE if total else 1
    if pages > 1:
        with ThreadPoolExecutor(max_workers=4) as pool:
            for _, chunk in pool.map(fetch, range(2, pages + 1)):
                rows.extend(chunk)
    if not rows:
        raise HkMarketError("东财港股列表为空")
    # 分页容错：部分页失败会静默返回空列表，整轮行数远小于 total 时判为残缺（交给上层回退新浪备用源）
    if total and len(rows) < int(total * 0.9):
        raise HkMarketError(f"东财港股分页不完整: {len(rows)}/{total}")
    return rows


_SINA_LIST = (
    "http://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHKStockData"
)
_SINA_HEADERS = {
    "User-Agent": _HEADERS["User-Agent"],
    "Referer": "http://finance.sina.com.cn/",
    "Accept": "*/*",
}
_SINA_PAGE_SIZE = 60  # 新浪单页上限 60 条 (实测传 200 也只回 60)
_SINA_BATCH = 8


def _sina_page(pn: int) -> list[dict]:
    url = (
        f"{_SINA_LIST}?page={pn}&num={_SINA_PAGE_SIZE}"
        "&sort=symbol&asc=1&node=qbgg_hk"
    )
    req = urllib.request.Request(url, headers=_SINA_HEADERS)
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        raw = resp.read().decode("gbk", "replace").strip()
    if not raw or raw == "null":
        return []
    data = json.loads(raw)
    return data if isinstance(data, list) else []


def _sina_to_row(item: dict) -> dict | None:
    symbol = str(item.get("symbol") or "").strip()
    if not symbol:
        return None
    mv = _to_float(item.get("market_value"))
    return {
        "f12": symbol,
        "f14": str(item.get("name") or ""),
        "f2": _to_float(item.get("lasttrade")),
        "f3": _to_float(item.get("changepercent")),
        "f4": _to_float(item.get("pricechange")),
        "f18": _to_float(item.get("prevclose")),
        "f17": _to_float(item.get("open")),
        "f15": _to_float(item.get("high")),
        "f16": _to_float(item.get("low")),
        "f5": _to_float(item.get("volume")),
        "f6": _to_float(item.get("amount")),
        "f8": None, "f10": None, "f20": mv if mv and mv > 0 else None, "f21": None,
        "f24": None, "f25": None, "f124": None,
    }


_TX_BATCH = 60  # 腾讯批量报价一次最多约 60 只


def _tx_quote_batches(codes: list[str]) -> dict[str, dict]:
    """批量取腾讯报价 (60 只/次, 8 并发), 用于补全新浪备用源缺失的字段。"""
    chunks = [codes[i:i + _TX_BATCH] for i in range(0, len(codes), _TX_BATCH)]
    out: dict[str, dict] = {}

    def fetch(chunk: list[str]) -> dict[str, dict]:
        try:
            text = _http_text(f"{_TX_QUOTE}{','.join(_tx_code(c) for c in chunk)}", timeout=12.0, encoding="gbk")
        except Exception:  # noqa: BLE001 - 单批失败不拖垮整轮
            return {}
        got: dict[str, dict] = {}
        for line in text.splitlines():
            if '="' not in line or "none_match" in line:
                continue
            fields = line.split('="', 1)[1].rstrip('";').split("~")
            if len(fields) < 78:
                continue
            code = _norm_symbol(fields[2])
            if not code:
                continue

            def pick(idx: int) -> float | None:
                return _to_float(fields[idx]) if idx < len(fields) else None

            cap = pick(45) or pick(44)
            float_cap = pick(44) or pick(45)
            got[code] = {
                "f2": pick(3), "f3": pick(32), "f4": pick(31), "f5": pick(36), "f6": pick(37),
                "f8": pick(59), "f10": None, "f12": code, "f14": fields[1] or None,
                "f15": pick(33), "f16": pick(34), "f17": pick(5), "f18": pick(4),
                "f20": cap * 1e8 if cap and cap > 0 else None,
                "f21": float_cap * 1e8 if float_cap and float_cap > 0 else None,
                "f24": None, "f25": None, "f124": None,
            }
        return got

    if not chunks:
        return out
    with ThreadPoolExecutor(max_workers=8) as pool:
        for part in pool.map(fetch, chunks):
            out.update(part)
    return out


def realtime_quote_map(codes: list[str]) -> dict[str, dict]:
    """全市场实时报价 (新浪 rt_hk 主源, 腾讯批量兜底), 返回东财 f 字段形状。

    给速涨监控这类每 3 秒扫全市场的场景用: 腾讯批量报价滞后 ~15 分钟, 不能拿来做
    1 分钟急拉判定; 新浪 80 只/批 8 并发, 2900 只 ~0.8s, 够一个采样周期。
    """
    wanted = list(dict.fromkeys(c for c in (_norm_symbol(s) for s in codes) if c))
    rt = _sina_rt_quotes(wanted)
    out: dict[str, dict] = {}
    for code, row in rt.items():
        out[code] = {
            "f2": row["price"], "f3": row["change_pct"], "f4": row["change"],
            "f5": row["volume"], "f6": row["amount"], "f12": code, "f14": row["name"],
            "f15": row["high"], "f16": row["low"], "f17": row["open"], "f18": row["prev_close"],
        }
    if len(out) < max(1, len(wanted) // 2):
        for code, extra in _tx_quote_batches(wanted).items():
            out.setdefault(code, extra)
    return out


def _sina_all_rows() -> list[dict]:
    """备用全市场源 (新浪港股列表 + 腾讯批量报价补字段): 东财 push2 被 WAF 断连时兜底。

    实测 2026-12-18: 东财 clist 对本机间歇性直接 RST, 新浪同口径全量 47 页
    (2,807 只) 8 并发约 1.0s 可达; 再用腾讯批量报价 (60 只/次) 补回新浪缺的
    换手率(字段 59, 与成交量/流通股本吻合) / 市值(字段 44/45, 亿港元) / 成交额(字段 37),
    使广度、加权等权、情绪取样与榜单在降级时仍可用; 量比 (f10) 与 60 日/年初至今
    涨跌幅 (f24/f25) 仍为空 —— 腾讯字段 47 经抽查不是量比, 宁可缺值也不填错,
    这些区块待主源恢复。
    """
    first = _sina_page(1)
    if not first:
        raise HkMarketError("新浪港股列表首页为空")
    items: list[dict] = list(first)
    page = 2
    while page <= 80:
        batch = list(range(page, page + _SINA_BATCH))
        with ThreadPoolExecutor(max_workers=_SINA_BATCH) as pool:
            chunks = list(pool.map(_sina_page, batch))
        done = False
        for chunk in chunks:
            if not chunk:
                done = True
                break
            items.extend(chunk)
        if done:
            break
        page += _SINA_BATCH
    rows = [r for r in (_sina_to_row(it) for it in items) if r]
    if len(rows) < _ROWS_DISK_MIN:
        raise HkMarketError(f"新浪港股列表过短: {len(rows)}")
    tx = _tx_quote_batches([r["f12"] for r in rows])
    for row in rows:
        extra = tx.get(row["f12"])
        if not extra:
            continue
        for key, value in extra.items():
            if value is None:
                continue
            # 新浪列表的价/量/额本身是实时的, 不能被腾讯 (滞后 ~15 分钟) 覆盖
            if key in _RT_ROW_KEYS and row.get(key) is not None:
                continue
            row[key] = value
    return rows


_ROWS_DISK_REL = "hk_cache/all_rows.json"
_ROWS_DISK_MIN = 1000  # 低于这个数视为残缺快照, 宁可不用


def _rows_disk_path():
    try:
        from app.config import settings

        return settings.data_dir / _ROWS_DISK_REL
    except Exception:  # noqa: BLE001 - 测试/无配置环境降级为纯内存
        return None


def _load_rows_disk() -> list[dict] | None:
    path = _rows_disk_path()
    if path is None:
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None
    rows = payload.get("rows") if isinstance(payload, dict) else None
    if not isinstance(rows, list) or len(rows) < _ROWS_DISK_MIN:
        return None
    return [r for r in rows if isinstance(r, dict)]


def _save_rows_disk(rows: list[dict]) -> None:
    """全市场快照落盘: 东财断联/冷启动时仍能给出上一份完整快照。"""
    path = _rows_disk_path()
    if path is None:
        return
    try:
        if not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
        # 防缩水覆写：新快照明显小于磁盘已有快照（部分页失败）时不覆盖，保留上一份完整快照
        try:
            prev = json.loads(path.read_text(encoding="utf-8"))
            prev_rows = prev.get("rows") if isinstance(prev, dict) else None
            if isinstance(prev_rows, list) and len(prev_rows) > 0 and len(rows) < int(len(prev_rows) * 0.9):
                logger.warning(
                    "hk_market: 全市场快照缩水（%s → %s 只），不覆盖磁盘快照",
                    len(prev_rows), len(rows),
                )
                return
        except (OSError, ValueError, TypeError):
            pass
        tmp = path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps({"ts": time.time(), "rows": rows}, ensure_ascii=False),
            encoding="utf-8",
        )
        tmp.replace(path)
    except OSError as exc:
        logger.warning("hk_market: 全市场快照写入失败: %s", exc)


def _is_rmb_counter(code: str) -> bool:
    """港股人民币柜台 (8xxxx): 与港币柜台 (0xxxx) 是同一家公司, 只是计价币种不同。"""
    return len(code) == 5 and code.startswith("8")


def _strip_rmb_counters(rows: list[dict]) -> list[dict]:
    """剔除人民币柜台, 避免同一家公司被统计两次。

    东财全市场列表把双柜台证券的港币柜台 (00700 腾讯控股) 与人民币柜台
    (80700 腾讯控股－Ｒ) 列为两条独立记录, 且 f20 都给的是整家公司总市值
    (人民币柜台按汇率折成人民币, 约为港币柜台的 0.86 倍), 成交额又只在
    港币柜台集中。若不剔除, 加权指数/正负贡献 Top 会被同一家公司重复计入
    (腾讯权重多算约 0.86 倍), 家数/等权/中位也会把同一家公司数成两只。
    只保留港币柜台, 与恒指等官方指数的成分口径一致。
    """
    return [r for r in rows if not _is_rmb_counter(str(r.get("f12") or "").strip())]


def _all_market_rows() -> list[dict]:
    """全市场港股行情快照 (东财, 带 60s/300s 缓存、单飞锁与磁盘快照兜底)。"""
    with _scan_lock:
        cached = _cache_get("all_rows", _scan_ttl(60.0, 300.0))
        if cached is not None:
            return cached
        src = "eastmoney"
        try:
            rows = _em_all_rows()
        except Exception as exc:  # noqa: BLE001 - 失败回退备用源/快照
            logger.warning("hk_market: 东财全市场扫描失败, 尝试备用源: %s", exc)
            try:
                rows = _sina_all_rows()
                src = "sina"
            except Exception as exc2:  # noqa: BLE001 - 备用源也失败再回退快照
                logger.warning("hk_market: 新浪备用源也失败: %s", exc2)
                stale = _cache_peek("all_rows")
                if stale:
                    logger.warning("hk_market: 沿用内存快照 (%s 只)", len(stale))
                    return _strip_rmb_counters(stale)
                disk = _load_rows_disk()
                if disk:
                    logger.warning("hk_market: 沿用磁盘快照 (%s 只)", len(disk))
                    _cache_put("all_rows_src", "snapshot")
                    return _strip_rmb_counters(disk)
                raise HkMarketError(f"全市场列表不可用: 东财 {exc}; 新浪 {exc2}") from exc2
        rows = _strip_rmb_counters(rows)
        _cache_put("all_rows_src", src)
        _cache_put("all_rows", rows)
        if src == "eastmoney":
            _save_rows_disk(rows)
        return rows


def ranking(kind: str) -> list[dict]:
    spec = _RANK_SPECS.get(kind)
    if not spec:
        raise HkMarketError(f"unknown ranking: {kind}")
    limit, fid, order = spec
    cached = _cache_get(f"rank:{kind}", _scan_ttl(_RANK_TTL, 120.0))
    if cached is not None:
        return cached
    rows = _all_market_rows()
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


# ===== 涨跌分布 / 广度 =====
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
_STRONG_PCT = 3.0


def _pct_band_rows(values: list[float]) -> list[dict]:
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


def _traded_rows(rows: list[dict]) -> list[dict]:
    """只保留当日有成交 (f6>0) 的标的。

    东财港股列表含大量停牌/零成交壳股 (约 1500 只, f3=0 且 f6 为空/0), 若纳入
    统计会把「平盘」占比推到 50% 以上, 并把中位涨跌、换手、量比与加权/等权
    均值全部拉向 0, 因此广度与活跃度类指标统一按有成交样本计算。
    """
    out: list[dict] = []
    for r in rows:
        amt = _num(r.get("f6"))
        if amt is not None and amt > 0:
            out.append(r)
    return out


def compute_breadth() -> dict:
    rows = _traded_rows(_all_market_rows())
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
        "avg_pct": round(sum(values) / len(values), 2) if values else None,
        "median_pct": round(float(median(values)), 2) if values else None,
        "strong_up": sum(1 for v in values if v >= _STRONG_PCT),
        "strong_down": sum(1 for v in values if v <= -_STRONG_PCT),
        "strong_threshold": _STRONG_PCT,
        "distribution": _pct_band_rows(values),
    }


def breadth() -> dict | None:
    cached = _cache_get("breadth", _scan_ttl(_BREADTH_TTL, 300.0))
    if cached is not None:
        return cached
    try:
        value = compute_breadth()
    except Exception as exc:  # noqa: BLE001 - 失败回退旧值
        stale = _cache_peek("breadth")
        if stale:
            logger.warning("hk breadth failed, use stale: %s", exc)
            return stale
        raise
    _cache_put("breadth", value)
    return value


# ===== 情绪动量取样 =====
def _pct_median_by_cap(order: int) -> tuple[float | None, int]:
    try:
        rows = _all_market_rows()
    except Exception as exc:  # noqa: BLE001 - 取样失败按空样本处理
        logger.warning("hk sentiment sample failed: %s", exc)
        return None, 0
    picked: list[float] = []
    for r in rows:
        pct = _num(r.get("f3"))
        if pct is None:
            continue
        if order == 1 and pct <= 0:
            continue
        if order == 0 and pct >= 0:
            continue
        cap = _num(r.get("f20"))
        # 新浪备用源无市值字段: 有市值时按 20 亿门槛, 缺失时只用成交额 2000 万门槛
        if cap is not None and cap > 0 and cap < _SENTIMENT_MIN_CAP:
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
    cached = _cache_get("sentiment", _SENTIMENT_TTL)
    if cached is not None:
        return cached
    gain, n_gain = _pct_median_by_cap(1)
    lose, n_lose = _pct_median_by_cap(0)
    if n_gain == 0 and n_lose == 0:
        raise HkMarketError("情绪取样两侧均无样本 (全市场扫描不可用)")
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


# ===== 换手 / 量比 / 趋势 =====
_ACTIVITY_TTL = 60.0
_TURNOVER_HIGH = 5.0
_VOL_RATIO_HIGH = 1.5
_VOL_RATIO_LOW = 0.7
_TREND_STRONG = 20.0
_TREND_DEEP = -20.0
_TREND_BUCKETS: tuple[tuple[float, float], ...] = (
    (-1e9, -30.0), (-30.0, -15.0), (-15.0, 0.0),
    (0.0, 15.0), (15.0, 30.0), (30.0, 1e9),
)


def activity_stats() -> dict:
    cached = _cache_get("activity", _scan_ttl(_ACTIVITY_TTL, 300.0))
    if cached is not None:
        return cached
    rows = _traded_rows(_all_market_rows())
    if not rows:
        raise HkMarketError("all-market scan returned no rows")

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
        "as_of": datetime.now(HK_TZ).isoformat(timespec="seconds"),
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
            "adjusted": False,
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
        "state": market_state().get("state"),
        "half_day": False,
    }
    _cache_put("activity", out)
    return out


_DAY_STRONG = 5.0

# ===== 加权 vs 等权背离 =====
_DISPATCH_TTL = 60.0
_CONTRIB_TOP = 5
# 等权样本市值下限 (港元): 100 亿港元, 剔除细价股对等权均值的污染
_EQUAL_MIN_CAP = 1e10


def dispatch_stats() -> dict:
    cached = _cache_get("dispatch", _scan_ttl(_DISPATCH_TTL, 300.0))
    if cached is not None:
        return cached
    rows = _traded_rows(_all_market_rows())
    if not rows:
        raise HkMarketError("all-market scan returned no rows")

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
        raise HkMarketError("no valid change_pct in all-market scan")

    capped = [(s, n, p, c) for s, n, p, c in samples if c]
    total_cap = sum(c for *_, c in capped)
    weighted = sum(c * p for _, _, p, c in capped) / total_cap if total_cap else None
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
        "as_of": datetime.now(HK_TZ).isoformat(timespec="seconds"),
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
        "top10_contrib": round(sum(v for v, *_ in contrib[:10]), 3) if contrib else None,
        "bottom10_contrib": round(sum(v for v, *_ in contrib[-10:]), 3) if contrib else None,
    }
    _cache_put("dispatch", out)
    return out


# ===== 日K (腾讯港股 qfq) =====
def _daily_from_tencent(symbol: str, days: int) -> list[dict]:
    """腾讯港股日K (前复权), 数组 [日期, 开, 收, 高, 低, 量, {}, 换手, 成交额(万HKD)]。"""
    full = _tx_code(symbol)
    count = max(30, min(int(days), 1000))
    payload = _http_json_url(
        f"{_TX_DAILY}?param={urllib.parse.quote(full)},day,,,{count},qfq", timeout=15.0
    )
    node = (payload.get("data") or {}).get(full) or {}
    rows = node.get("qfqday") or node.get("day") or []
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
                wan = float(row[8])
                amount = wan * 10000.0 if wan else None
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


def daily(symbol: str, days: int = 180) -> dict:
    code = _norm_symbol(symbol)
    if not code:
        raise HkMarketError("empty symbol")
    days = max(20, min(int(days or 180), 1000))
    kline_ttl = 10.0 if market_state().get("state") == "open" else _KLINE_TTL
    cached = _cache_get(f"kline:{code}:{days}", kline_ttl)
    if cached is not None:
        return cached
    bars = _daily_from_tencent(code, days)
    if not bars:
        raise HkMarketError(f"无 {code} 的日K数据")
    quote = None
    try:
        quote = tencent_quote(code)
    except Exception:  # noqa: BLE001 - 报价只用于标题与实时标记
        quote = None
    today = datetime.now(HK_TZ).date().isoformat()
    live = False
    if bars[-1].get("date") == today and (bars[-1].get("volume") or 0) > 0:
        bars[-1]["live"] = True
        live = market_state().get("state") in ("open", "break", "pre")
    out = {
        "symbol": code,
        "name": (quote or {}).get("name") or "",
        "source": "tencent",
        "live_bar": live,
        "bars": bars,
    }
    _cache_put(f"kline:{code}:{days}", out)
    return out


# ===== 分时 =====
def _intraday_from_tencent(symbol: str) -> dict:
    code = _norm_symbol(symbol)
    full = _tx_code(code)
    payload = _http_json_url(f"{_TX_MINUTE}?code={urllib.parse.quote(full)}", timeout=10.0)
    node = (payload.get("data") or {}).get(full) or {}
    inner = node.get("data") or {}
    rows: list[str] = inner.get("data") or []
    if not rows:
        raise HkMarketError(f"腾讯未返回 {code} 的分时数据")
    raw_date = str(inner.get("date") or "")
    day = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:8]}" if len(raw_date) == 8 else ""
    quote_fields = (node.get("qt") or {}).get(full) or []
    quote = _parse_tencent_quote(quote_fields) if isinstance(quote_fields, list) and len(quote_fields) >= 35 else {}

    # 每行: "HHMM 价格 累计量 累计额"
    by_time: dict[str, tuple[float, float, float | None]] = {}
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
        cum_amt = _to_float(parts[3]) if len(parts) > 3 else None
        by_time[f"{stamp[:2]}:{stamp[2:]}"] = (price, cum_vol, cum_amt)

    minutes = _session_minutes()
    happened = [idx for idx, minute in enumerate(minutes) if minute in by_time]
    if not happened:
        raise HkMarketError(f"{code} 分时为空")
    bars: list[dict] = []
    prev_cum = 0.0
    prev_amt = 0.0
    last_price = quote.get("prev_close")
    for minute in minutes[: happened[-1] + 1]:
        hit = by_time.get(minute)
        if hit is None:
            price = last_price
            volume = 0.0
            amount = 0.0
            cum_amt = prev_amt
        else:
            price, cum, cum_amt = hit
            volume = max(0.0, cum - prev_cum)
            prev_cum = cum
            last_price = price
            if cum_amt is not None:
                amount = max(0.0, cum_amt - prev_amt)
                prev_amt = cum_amt
            else:
                amount = price * volume
                prev_amt += amount
                cum_amt = prev_amt
        if price is None:
            continue
        bars.append({
            "time": minute,
            "datetime": f"{day} {minute}" if day else minute,
            "price": round(price, 4),
            "volume": round(volume, 2),
            "amount": round(amount, 2),
            "avg": round(prev_amt / prev_cum, 4) if prev_cum > 0 else round(price, 4),
            "cum_volume": round(prev_cum, 2),
            "cum_amount": round(prev_amt, 2),
        })
    if not bars:
        raise HkMarketError(f"{code} 分时为空")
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
    code = _norm_symbol(symbol)
    if not code:
        raise HkMarketError("empty symbol")
    state = market_state()
    ttl = 3.0 if state.get("state") == "open" else 60.0
    cached = _cache_get(f"min:{code}", ttl)
    if cached is not None:
        return cached
    out = _intraday_from_tencent(code)
    out["market"] = state
    _cache_put(f"min:{code}", out)
    return out


# ===== 量能对比 (指数成交额 vs 近 63 日中位) =====
_VOLUME_TTL = 60.0
_VOLUME_BASELINE_DAYS = 63
_VOLUME_KLINE_COUNT = _VOLUME_BASELINE_DAYS + 10


def _tencent_index_amounts(full: str, count: int = _VOLUME_KLINE_COUNT) -> list[tuple[str, float]]:
    """腾讯港股指数日K的 (日期, 成交额 HKD)。指数行第 8 位是万港元。"""
    payload = _http_json_url(f"{_TX_DAILY}?param={full},day,,,{count},qfq", timeout=15.0)
    node = (payload.get("data") or {}).get(full) or {}
    rows = node.get("day") or node.get("qfqday") or []
    out: list[tuple[str, float]] = []
    for row in rows:
        if not isinstance(row, list) or len(row) < 9:
            continue
        try:
            wan = float(row[8])
        except (TypeError, ValueError):
            continue
        if wan > 0:
            out.append((str(row[0])[:10], wan * 10000.0))
    return out


# ===== 日内成交额累积占比曲线 (港股) =====
#
# 量能对比的「节奏倍数」需要「该时点的历史典型累计成交额占比」做分母, 否则只能拿
# 线性时间进度折算 —— 港股与美股一样早盘集中 (实测恒指 09:35 已占全天 8.8%、
# 10:30 占 37.5%), 线性折算会在早盘系统性高估。
#
# 数据源: 东财 push2his 分时 trends2 (secid: 100.HSI / 124.HSTECH / 100.HSCEI),
# ndays=5 返回 4 个完整交易日 + 当日进行中分时, 每分钟成交额直接可用。
# 注意: push2(列表) 常被 WAF 断连, 但 push2his(分时历史) 实测可用且金额与腾讯
# 指数日K完全对得上 (恒指 12-16/12-17 逐日一致), 因此独立于 clist 的熔断器。
# 样本: 每次拉取到的完整日 (含 16:00 尾盘; 半日市只有上午, 不纳入) 会落盘到
# data/hk_cache/intraday_curve_history.json, 逐日积累, 最多保留 20 日取中位数。
_EM_TRENDS2 = "https://push2his.eastmoney.com/api/qt/stock/trends2/get"
_CURVE_SECIDS: dict[str, str] = {
    "HSI": "100.HSI",
    "HSTECH": "124.HSTECH",
    "HSCEI": "100.HSCEI",
}
_CURVE_HISTORY_REL = "hk_cache/intraday_curve_history.json"
_CURVE_MAX_DAYS = 20
_CURVE_MIN_DAYS = 2
_CURVE_TTL = 1800.0
_CURVE_RETRY = 300.0  # 拉取失败且无可用曲线时 5 分钟后再试
_CURVE_MIN_SEQ = 1.5   # 开盘头一分多钟曲线未站稳, 不折算
_CURVE_MIN_SHARE = 0.03
_curve_lock = threading.Lock()
_curve_state: dict[str, Any] = {
    "curves": {},      # code -> [0..330] 典型累计占比
    "days": {},        # code -> 样本天数
    "latest": {},      # code -> 最新样本日期 (采集线程判断当日是否已入库)
    "from": "",
    "to": "",
    "errors": {},
    "ts": 0.0,
}


def _curve_seq(label: str) -> int | None:
    """东财港股分时时间标签 → 交易分钟序号: 09:30→0, 12:00→150, 13:01→151, 16:00→330。"""
    try:
        hh, mm = label.split(":")[:2]
        minutes = int(hh) * 60 + int(mm)
    except (ValueError, AttributeError):
        return None
    if minutes == 12 * 60:
        return _HK_MORNING_MINUTES
    if 9 * 60 + 30 <= minutes < 12 * 60:
        return minutes - (9 * 60 + 30)
    if 13 * 60 < minutes <= 16 * 60:
        return _HK_MORNING_MINUTES + (minutes - 13 * 60)
    return None


def _parse_curve_days(trends: list) -> dict[str, list[float]]:
    """trends2 行数组 → {日期: 331 点累计成交额占比}。

    行格式: "YYYY-MM-DD HH:MM,开,收,高,低,量,成交额,均价"。只保留走到 16:00
    的完整交易日 (半日市/数据残缺不纳入); 累计占比按当日总成交额归一。
    """
    by_day: dict[str, dict[int, float]] = {}
    for row in trends:
        if not isinstance(row, str):
            continue
        parts = row.split(",")
        if len(parts) < 7:
            continue
        stamp = parts[0].strip()
        if " " not in stamp:
            continue
        date, label = stamp.split(" ", 1)
        seq = _curve_seq(label.strip())
        if seq is None:
            continue
        try:
            amount = float(parts[6])
        except ValueError:
            continue
        if amount <= 0:
            continue
        bucket = by_day.setdefault(date.strip(), {})
        bucket[seq] = bucket.get(seq, 0.0) + amount
    out: dict[str, list[float]] = {}
    for date, bucket in by_day.items():
        if max(bucket) < HK_SESSION_MINUTES:
            continue
        total = sum(bucket.values())
        if total <= 0:
            continue
        curve: list[float] = []
        running = 0.0
        for seq in range(HK_SESSION_MINUTES + 1):
            running += bucket.get(seq, 0.0)
            curve.append(round(running / total, 5))
        curve[HK_SESSION_MINUTES] = 1.0
        out[date] = curve
    return out


def _curve_history_path():
    try:
        from app.config import settings

        return settings.data_dir / _CURVE_HISTORY_REL
    except Exception:  # noqa: BLE001 - 测试/无配置环境降级为纯内存
        return None


def _load_curve_history() -> dict[str, dict[str, list[float]]]:
    path = _curve_history_path()
    if path is None:
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return {}
    days = payload.get("days") if isinstance(payload, dict) else None
    if not isinstance(days, dict):
        return {}
    out: dict[str, dict[str, list[float]]] = {}
    for code, per_day in days.items():
        if not isinstance(per_day, dict):
            continue
        clean = {
            str(d): v
            for d, v in per_day.items()
            if isinstance(v, list) and len(v) == HK_SESSION_MINUTES + 1
        }
        if clean:
            out[str(code)] = clean
    return out


def _save_curve_history(history: dict[str, dict[str, list[float]]]) -> None:
    path = _curve_history_path()
    if path is None:
        return
    try:
        if not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps({"ts": time.time(), "days": history}, ensure_ascii=False),
            encoding="utf-8",
        )
        tmp.replace(path)
    except OSError as exc:
        logger.warning("hk_market: 分时曲线历史写入失败: %s", exc)


def _fetch_curve_days(code: str) -> dict[str, list[float]]:
    last: BaseException | None = None
    for attempt in range(2):
        try:
            payload = _http_json(
                _EM_TRENDS2,
                {
                    "secid": _CURVE_SECIDS[code],
                    "fields1": "f1,f2,f3,f4,f5,f6,f7,f8",
                    "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
                    "iscr": 0,
                    "ndays": 5,
                },
                timeout=10.0,
            )
            break
        except Exception as exc:  # noqa: BLE001 - 失败重试一次
            last = exc
            if attempt == 0:
                time.sleep(0.2)
    else:
        raise last if last else HkMarketError(f"{code}: trends2 不可用")
    data = payload.get("data")
    if not isinstance(data, dict):
        raise HkMarketError(f"{code}: trends2 data is null")
    trends = data.get("trends")
    if not isinstance(trends, list):
        raise HkMarketError(f"{code}: trends2 无 trends 数组")
    return _parse_curve_days(trends)


def _curve_db_load(limit_days: int) -> dict[str, dict[str, list[float]]]:
    """从 MySQL 账本读历史曲线样本; 失败/未配置返回 {} (本地 JSON 兜底)。"""
    try:
        from app.services import hk_curve_store

        return hk_curve_store.load_curve_days(limit_days)
    except Exception as exc:  # noqa: BLE001 - 落库是增强, 失败不影响看盘
        logger.debug("hk_market: 读取曲线库失败 (%s)", exc)
        return {}


def _curve_db_save(days: dict[str, dict[str, list[float]]]) -> bool:
    """把新样本幂等写入 MySQL 账本 (全部历史保留, 不受本地 20 日窗口裁剪)。"""
    try:
        from app.services import hk_curve_store

        ok = hk_curve_store.save_curve_days(days)
        if not ok:
            logger.debug("hk_market: 曲线样本落库未成功, 下次刷新重试")
        return ok
    except Exception as exc:  # noqa: BLE001
        logger.debug("hk_market: 曲线样本落库异常 (%s)", exc)
        return False


def _fetch_curves_all() -> tuple[dict[str, dict[str, list[float]]], dict[str, str]]:
    """并发拉三个指数的 trends2; 单个失败只记错误, 用已有历史继续。"""
    fetched: dict[str, dict[str, list[float]]] = {}
    errors: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=len(_CURVE_SECIDS)) as pool:
        futures = {code: pool.submit(_fetch_curve_days, code) for code in _CURVE_SECIDS}
        for code, fut in futures.items():
            try:
                fetched[code] = fut.result()
            except Exception as exc:  # noqa: BLE001 - 单个指数失败用历史样本
                errors[code] = str(exc)
    return fetched, errors


def _refresh_curves(force: bool = False) -> dict[str, Any]:
    """拉取/合并/汇总日内曲线; 30 分钟 TTL, 失败保留上次或历史。

    数据流: 本地 JSON (20 日窗口缓存) + MySQL 账本 (全量历史) 取并集 →
    东财 trends2 补最近 5 日增量 → 新日期同时写回两处。
    """
    state = _curve_state
    ttl = _CURVE_TTL if state["curves"] else _CURVE_RETRY
    if not force and state["ts"] and time.time() - state["ts"] < ttl:
        return state
    with _curve_lock:
        ttl = _CURVE_TTL if state["curves"] else _CURVE_RETRY
        if not force and state["ts"] and time.time() - state["ts"] < ttl:
            return state
        local = _load_curve_history()
        history: dict[str, dict[str, list[float]]] = {c: dict(d) for c, d in local.items()}
        changed = False

        # 1) 并入 MySQL 账本 (比本地 JSON 全, 重启/清缓存后靠它恢复)
        db_hist = _curve_db_load(_CURVE_MAX_DAYS)
        db_keys = {(c, d) for c, per_day in db_hist.items() for d in per_day}
        for code, per_day in db_hist.items():
            bucket = history.setdefault(code, {})
            for date, curve in per_day.items():
                if date not in bucket:
                    bucket[date] = curve
                    changed = True

        # 2) 东财 trends2 补最近 5 日 (本地缺的才加)
        fetched_all, errors = _fetch_curves_all()
        for code, fetched in fetched_all.items():
            bucket = history.setdefault(code, {})
            for date, curve in fetched.items():
                if date not in bucket:
                    bucket[date] = curve
                    changed = True

        # 3) 裁到 20 日窗口 (只裁本地/内存; MySQL 账本保留全部历史)
        for code in list(history):
            bucket = history[code]
            keep = sorted(bucket)[-_CURVE_MAX_DAYS:]
            if len(bucket) > len(keep):
                history[code] = {d: bucket[d] for d in keep}
                changed = True

        if changed:
            _save_curve_history(history)
        # 4) 补写账本: 本地/内存里有、MySQL 里还没有的日期 (含首次上线时的存量回填)
        pending: dict[str, dict[str, list[float]]] = {}
        for code, per_day in history.items():
            for date, curve in per_day.items():
                if (code, date) not in db_keys:
                    pending.setdefault(code, {})[date] = curve
        if pending:
            _curve_db_save(pending)

        curves: dict[str, list[float]] = {}
        days: dict[str, int] = {}
        latest: dict[str, str] = {}
        dates: list[str] = []
        for code, bucket in history.items():
            keys = sorted(bucket)[-_CURVE_MAX_DAYS:]
            days[code] = len(keys)
            if keys:
                latest[code] = keys[-1]
            if len(keys) < _CURVE_MIN_DAYS:
                continue
            arrays = [bucket[d] for d in keys]
            curves[code] = [
                round(float(median(a[i] for a in arrays)), 5)
                for i in range(HK_SESSION_MINUTES + 1)
            ]
            dates.extend(keys)
        state.update(
            curves=curves,
            days=days,
            latest=latest,
            **{"from": min(dates) if dates else "", "to": max(dates) if dates else ""},
            errors=errors,
            ts=time.time(),
        )
        return state


# ===== 每日自动采集: 进程常驻即可自动积累曲线样本并落库 =====
_COLLECTOR_INTERVAL = 300.0
_collector_started = False
_collector_lock = threading.Lock()


def _curve_collector_loop() -> None:
    """港股收盘后 (16:00 起) 每 5 分钟检查一次当日样本是否已入库, 齐了当天就收工。

    东财 trends2 每次返回最近 5 日, 所以偶尔漏一天次日也能补回来; 这里只负责
    「服务开着就当天落库」, 不依赖有人打开看盘页面。
    """
    last_ok = ""
    while True:
        time.sleep(_COLLECTOR_INTERVAL)
        try:
            now = datetime.now(HK_TZ)
            if now.weekday() >= 5 or now.hour < 16:
                continue
            today = now.strftime("%Y-%m-%d")
            if last_ok == today:
                continue
            state = _refresh_curves(force=True)
            if all(state["latest"].get(code) == today for code in _CURVE_SECIDS):
                last_ok = today
                logger.info("hk_market: 曲线样本 %s 已入库 (账本 %s 日)", today, state["days"])
        except Exception as exc:  # noqa: BLE001 - 采集线程绝不能退出
            logger.debug("hk_market: 曲线采集循环异常 (%s)", exc)


def start_curve_collector() -> None:
    """启动每日曲线采集后台线程 (幂等)。"""
    global _collector_started
    with _collector_lock:
        if _collector_started:
            return
        _collector_started = True
    threading.Thread(target=_curve_collector_loop, name="hk-curve-collector", daemon=True).start()


def _curve_meta(state: dict[str, Any] | None = None) -> dict:
    state = state or _refresh_curves()
    return {
        "n_days": max(state["days"].values() or [0]),
        "window_days": _CURVE_MAX_DAYS,
        "min_days": _CURVE_MIN_DAYS,
        "window_start": state["from"],
        "window_end": state["to"],
        "points": HK_SESSION_MINUTES + 1,
        "days_by_index": dict(state["days"]),
        "available": bool(state["curves"]),
        "source": "eastmoney_trends2",
        "storage": "mysql+json",  # MySQL 账本全量历史 + 本地 JSON 20 日缓存
        "errors": dict(state["errors"]),
    }


def _curve_seq_now(now: datetime | None = None) -> float:
    """当前时刻的港股交易分钟序号 (连续值 0~330, 午间休市停在 150)。"""
    if now is None:
        now = datetime.now(HK_TZ)
    minutes = now.hour * 60 + now.minute + now.second / 60.0
    if minutes < 9 * 60 + 30:
        return 0.0
    if minutes <= 12 * 60:
        return min(float(_HK_MORNING_MINUTES), minutes - (9 * 60 + 30))
    if minutes < 13 * 60:
        return float(_HK_MORNING_MINUTES)
    if minutes <= 16 * 60:
        return min(
            float(HK_SESSION_MINUTES),
            _HK_MORNING_MINUTES + (minutes - 13 * 60),
        )
    return float(HK_SESSION_MINUTES)


def _curve_share(seq: float, code: str | None = None) -> float | None:
    state = _refresh_curves()
    curves = state["curves"]
    curve = curves.get(code or "") or curves.get("HSI")
    if not curve:
        return None
    if seq <= 0:
        return 0.0
    if seq >= HK_SESSION_MINUTES:
        return 1.0
    lo = min(int(seq), len(curve) - 1)
    hi = min(lo + 1, len(curve) - 1)
    frac = seq - int(seq)
    if frac <= 0 or hi == lo:
        return curve[lo]
    return curve[lo] + (curve[hi] - curve[lo]) * frac


def _curve_pace(ratio: float, seq: float, code: str | None = None) -> dict[str, Any]:
    share = _curve_share(seq, code)
    if share is None:
        return {"pace": None, "share": None, "reliable": False, "reason": "no_curve"}
    if seq < _CURVE_MIN_SEQ:
        return {"pace": None, "share": share, "reliable": False, "reason": "too_early"}
    if share < _CURVE_MIN_SHARE:
        return {"pace": None, "share": share, "reliable": False, "reason": "low_share"}
    return {"pace": round(ratio / share, 3), "share": share, "reliable": True, "reason": "ok"}


def volume_stats() -> dict:
    cached = _cache_get("volume_stats", _scan_ttl(_VOLUME_TTL, 300.0))
    if cached is not None:
        return cached
    state = market_state()
    pct = _session_progress(state)
    errors: dict[str, str] = {}
    items: list[dict] = []
    curve_state = _refresh_curves()
    curve_ok = bool(curve_state["curves"])
    eff_seq = _curve_seq_now()
    for code, full in _TX_INDEX_CODES.items():
        name = next((t["name"] for t in _INDEX_TILES if t["code"] == code), code)
        try:
            rows = _tencent_index_amounts(full)
        except Exception as exc:  # noqa: BLE001 - 单个指数失败不影响其余
            errors[code] = str(exc)
            continue
        if len(rows) < 20:
            errors[code] = f"历史样本不足 ({len(rows)})"
            continue
        bar_date, amount = rows[-1]
        hist = [v for _, v in rows[:-1]][-_VOLUME_BASELINE_DAYS:]
        baseline = median(hist)
        if baseline <= 0 or amount <= 0:
            continue
        is_today = bar_date == state["hk_date"]
        ratio = amount / baseline
        if is_today and curve_ok:
            p = _curve_pace(ratio, eff_seq, code)
            pace_val, share_val = p["pace"], p["share"]
        elif is_today and pct < 99.5:
            pace_val, share_val = None, None
        else:
            # 已收盘: 全天额 ÷ 中位额 就是节奏本身
            pace_val, share_val = round(ratio, 3), 1.0
        items.append({
            "code": code,
            "name": name,
            "date": bar_date,
            "is_today": is_today,
            "volume": round(amount, 2),
            "baseline": round(baseline, 2),
            "days": len(hist),
            "ratio": round(ratio, 3),
            "pace_ratio": pace_val,
            "typical_share": None if share_val is None else round(share_val * 100, 1),
        })
    ratios = sorted(i["pace_ratio"] if i["pace_ratio"] is not None else i["ratio"] for i in items)
    mid_ratio = ratios[len(ratios) // 2] if ratios else None
    used_curve = curve_ok and any(
        i["pace_ratio"] is not None and i["is_today"] for i in items
    )
    out = {
        "as_of": datetime.now(HK_TZ).isoformat(timespec="seconds"),
        "state": state["state"],
        "session_pct": pct,
        "session_minutes": None,
        "half_day": False,
        "baseline_days": _VOLUME_BASELINE_DAYS,
        "basis": "指数成交额合计 (HKD)",
        "items": items,
        "avg_ratio": None if mid_ratio is None else round(mid_ratio, 3),
        "pace_basis": "curve" if used_curve else None,
        "curve": _curve_meta(curve_state),
        "errors": errors,
    }
    _cache_put("volume_stats", out)
    return out


# ===== 波动率 (VHSI) =====
_VOL_TTL = 120.0


def volatility_stats() -> dict:
    cached = _cache_get("volatility", _VOL_TTL)
    if cached is not None:
        return cached
    errors: dict[str, str] = {}
    quote = tencent_quote("VHSI")
    if not quote or not quote.get("price"):
        raise HkMarketError("VHSI 报价不可用")
    last = quote["price"]
    prev = quote.get("prev_close")
    bars: list[tuple[str, float]] = []
    try:
        for b in _daily_from_tencent("VHSI", 280):
            if b.get("close"):
                bars.append((str(b["date"]), float(b["close"])))
    except Exception as exc:  # noqa: BLE001 - 历史缺失只影响分位与均线
        errors["history"] = str(exc)
    quote_date = str(quote.get("quote_time") or "")[:10].replace("/", "-")
    history: list[float] = []
    if bars:
        same_day = bool(quote_date) and quote_date == bars[-1][0]
        if prev is None:
            prev = bars[-2][1] if same_day and len(bars) >= 2 else bars[-1][1]
        history = [c for _, c in (bars[:-1] if same_day else bars)]
    change = None if prev is None else last - prev
    change_pct = None if not prev else (last / prev - 1) * 100
    ma20 = sum(history[-20:]) / 20 if len(history) >= 20 else None
    year = history[-252:]
    pct_1y = sum(1 for v in year if v < last) / len(year) * 100 if year else None
    out = {
        "as_of": datetime.now(HK_TZ).isoformat(timespec="seconds"),
        "source": "tencent",
        "vix": {
            "last": round(last, 2),
            "prev": None if prev is None else round(prev, 2),
            "change": None if change is None else round(change, 2),
            "change_pct": None if change_pct is None else round(change_pct, 2),
            "high": quote.get("high"),
            "low": quote.get("low"),
            "ma20": None if ma20 is None else round(ma20, 2),
            "pct_1y": None if pct_1y is None else round(pct_1y, 1),
            "high_1y": None if not year else round(max(year), 2),
            "low_1y": None if not year else round(min(year), 2),
            "quote_time": quote.get("quote_time"),
        },
        "term": {
            "vix": round(last, 2),
            "vix9d": None,
            "vix3m": None,
            "ratio": None,
            "state": None,
            "label": "无期限数据",
        },
        "vvix": None,
        "history_days": len(history),
        "prev_source": "tencent_history" if bars else "tencent_quote",
        "errors": errors,
    }
    _cache_put("volatility", out)
    _cache_put("volatility_stale", out)
    return out


# ===== 指数自身均线 =====
_MA_TTL = 45.0
_MA_SYMBOLS: tuple[tuple[str, str], ...] = (
    ("HSI", "恒生指数"),
    ("HSTECH", "恒生科技"),
    ("HSCEI", "国企指数"),
)
_MA_WINDOWS = (20, 50)


def index_ma_stats() -> list[dict]:
    cached = _cache_get("index_ma", _MA_TTL)
    if cached is not None:
        return cached

    def one(symbol: str, label: str) -> dict:
        bars = _daily_from_tencent(symbol, 80)
        closes = [b["close"] for b in bars if b.get("close")]
        if len(closes) < 21:
            raise HkMarketError(f"{symbol} 日K不足 21 根")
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
            except Exception as exc:  # noqa: BLE001 - 单只失败不影响其余
                logger.warning("hk index ma failed: %s", exc)
    if not rows:
        raise HkMarketError("港股指数均线不可用")
    _cache_put("index_ma", rows)
    return rows


# ===== 52 周位置 + 大盘均线广度 (市值前 300 只逐只日K) =====
_POSITION_TTL = 3600.0
_POSITION_UNIVERSE = 300
_POSITION_WINDOW = 250
_POSITION_BUCKETS: tuple[tuple[float, float], ...] = (
    (0.0, 20.0), (20.0, 40.0), (40.0, 60.0), (60.0, 80.0), (80.0, 101.0),
)
_position_state: dict[str, Any] = {
    "pending": False, "ts": 0.0, "value": None, "error": None, "progress": (0, 0),
}
_const_state: dict[str, Any] = {
    "pending": False, "ts": 0.0, "value": None, "error": None, "progress": (0, 0),
}


def _scan_position(symbol: str) -> dict | None:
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

    # 60 日涨幅: 现价 / 60 交易日前收盘 − 1 (与 A 股/美股趋势强度同口径)
    chg60 = None
    if len(bars) >= 61:
        base = bars[-61].get("close") or 0.0
        if base > 0:
            chg60 = (last / base - 1.0) * 100.0
    # 年初至今: 现价 / 上一年最后一个交易日收盘 − 1 (当年上市的新股无样本)
    ytd = None
    last_year = str(bars[-1]["date"])[:4]
    prev_year_close = None
    for b in bars:
        if str(b.get("date") or "")[:4] < last_year and (b.get("close") or 0) > 0:
            prev_year_close = b["close"]
    if prev_year_close:
        ytd = (last / prev_year_close - 1.0) * 100.0

    return {
        "symbol": symbol,
        "pos": pos,
        "dd": dd,
        "ma20": above(20),
        "ma50": above(50),
        "ma200": above(200),
        "chg60": chg60,
        "ytd": ytd,
        "bars": len(bars),
        "last_date": bars[-1]["date"],
    }


def _pct(vals: list[float], ok) -> float | None:
    return round(sum(1 for v in vals if ok(v)) / len(vals) * 100, 1) if vals else None


def _summarize_constituent(samples: list[dict]) -> dict:
    """把市值前 300 的均线站位汇总成一组广度 (供 MaCard 的恒指行使用)。"""
    rows = [s for s in samples if s.get("ma20") is not None]
    out: dict[str, Any] = {
        "symbol": "HSI",
        "name": f"港股大盘（市值前{_POSITION_UNIVERSE}）",
        "total": len(samples),
        "scanned": len(rows),
    }
    for n in (20, 50):
        vals = [s[f"ma{n}"] for s in samples if s.get(f"ma{n}") is not None]
        up = sum(1 for v in vals if v)
        out[f"ma{n}_up"] = up
        out[f"ma{n}_base"] = len(vals)
        out[f"ma{n}_pct"] = round(up / len(vals) * 100, 1) if vals else None
    return out


def _sample_trend() -> dict | None:
    """趋势强度样本兜底: 东财全市场列表无 60 日涨跌幅 (f24/f25) 时,
    复用 52 周位置后台扫描 (市值前 300 只腾讯日K) 的 60 日/年初至今涨幅。"""
    value = _position_state.get("value")
    if not isinstance(value, dict):
        return None
    trend = value.get("trend")
    return trend if isinstance(trend, dict) and trend.get("n") else None


def position_stats() -> dict:
    age = time.time() - float(_position_state["ts"] or 0)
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


def constituent_breadth() -> dict:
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


def _refresh_position_async() -> None:
    if _position_state["pending"]:
        return
    _position_state["pending"] = True
    _const_state["pending"] = True

    def worker() -> None:
        try:
            rows = _traded_rows(_all_market_rows())
            capped = [r for r in rows if (_num(r.get("f20")) or 0) > 0]
            if capped:
                capped.sort(key=lambda r: -(_num(r.get("f20")) or 0))
                rows = capped
            else:  # 备用源无市值字段时按成交额取前 300
                rows.sort(key=lambda r: -(_num(r.get("f6")) or 0))
            universe = [str(r.get("f12") or "") for r in rows[:_POSITION_UNIVERSE] if r.get("f12")]
            total = len(universe)
            _position_state["progress"] = (0, total)
            _const_state["progress"] = (0, total)
            done = 0
            samples: list[dict] = []
            lock = threading.Lock()

            def scan(sym: str) -> None:
                nonlocal done
                try:
                    item = _scan_position(sym)
                except Exception:  # noqa: BLE001 - 单只失败跳过
                    item = None
                with lock:
                    done += 1
                    _position_state["progress"] = (done, total)
                    _const_state["progress"] = (done, total)
                    if item:
                        samples.append(item)

            with ThreadPoolExecutor(max_workers=10) as pool:
                list(pool.map(scan, universe))

            if not samples:
                raise HkMarketError("52周分位: 无有效样本")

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
            last_date = max((s["last_date"] for s in samples), default=None)
            chg60 = [s["chg60"] for s in samples if s.get("chg60") is not None]
            ytd = [s["ytd"] for s in samples if s.get("ytd") is not None]
            trend_buckets = []
            for lo, hi in _TREND_BUCKETS:
                cnt = sum(1 for v in chg60 if lo <= v < hi)
                trend_buckets.append({
                    "lo": None if lo <= -1e9 else lo,
                    "hi": None if hi >= 1e9 else hi,
                    "count": cnt,
                    "pct": round(cnt / len(chg60) * 100, 1) if chg60 else None,
                })
            trend = {
                "up60_pct": _pct(chg60, lambda v: v > 0),
                "strong60_pct": _pct(chg60, lambda v: v >= _TREND_STRONG),
                "deep60_pct": _pct(chg60, lambda v: v <= _TREND_DEEP),
                "ytd_up_pct": _pct(ytd, lambda v: v > 0),
                "median60": None if _median(chg60) is None else round(_median(chg60), 2),
                "buckets": trend_buckets,
                "n": len(chg60),
                "ytd_n": len(ytd),
                "source": "sample",
                "universe": _POSITION_UNIVERSE,
            }
            _position_state["value"] = {
                "pending": False,
                "as_of": datetime.now(HK_TZ).isoformat(timespec="seconds"),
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
                "date": last_date,
                "trend": trend,
            }
            _position_state["ts"] = time.time()
            _position_state["error"] = None
            _const_state["value"] = {
                "pending": False,
                "as_of": datetime.now(HK_TZ).isoformat(timespec="seconds"),
                "date": last_date,
                "window": _POSITION_WINDOW + 15,
                "source": "cap_proxy",
                "scanned": len(samples),
                "groups": [_summarize_constituent(samples)],
            }
            _const_state["ts"] = time.time()
            _const_state["error"] = None
        except Exception as exc:  # noqa: BLE001 - 后台任务只记录
            _position_state["error"] = str(exc)
            _position_state["ts"] = time.time()
            _const_state["error"] = str(exc)
            _const_state["ts"] = time.time()
            logger.warning("hk position stats failed: %s", exc)
        finally:
            _position_state["pending"] = False
            _const_state["pending"] = False

    threading.Thread(target=worker, name="hk-position", daemon=True).start()


# ===== 港股情绪指数 (本地合成, 对应美股的 CNN 恐慌贪婪) =====
_FG_TTL = 60.0
_FG_HISTORY_REL = "hk_cache/fear_greed_history.json"
_FG_RATING_CN = {
    "extreme fear": "极度恐慌",
    "fear": "恐慌",
    "neutral": "中性",
    "greed": "贪婪",
    "extreme greed": "极度贪婪",
}


def _fg_history_path():
    try:
        from app.config import settings

        return settings.data_dir / _FG_HISTORY_REL
    except Exception:  # noqa: BLE001 - 测试/无配置环境降级为纯内存
        return None


def _load_fg_history() -> list[dict]:
    path = _fg_history_path()
    if path is None:
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return []
    if not isinstance(raw, list):
        return []
    out: list[dict] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        date, score = item.get("date"), _to_float(item.get("score"))
        if date and score is not None:
            out.append({"date": str(date), "score": round(score, 1)})
    return out[-320:]


def _save_fg_history(history: list[dict]) -> None:
    path = _fg_history_path()
    if path is None:
        return
    try:
        if not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(history[-320:]), encoding="utf-8")
        tmp.replace(path)
    except OSError as exc:
        logger.debug("hk fear&greed history save skipped: %s", exc)


def _scale(value: float | None, low: float, high: float) -> float:
    if value is None:
        return 50.0
    if high <= low:
        return 50.0
    return max(0.0, min(100.0, (value - low) / (high - low) * 100.0))


def _fg_rating(score: float) -> tuple[str, str]:
    if score < 25:
        return "extreme fear", _FG_RATING_CN["extreme fear"]
    if score < 45:
        return "fear", _FG_RATING_CN["fear"]
    if score <= 55:
        return "neutral", _FG_RATING_CN["neutral"]
    if score <= 75:
        return "greed", _FG_RATING_CN["greed"]
    return "extreme greed", _FG_RATING_CN["extreme greed"]


def _indicator(key: str, label: str, score: float) -> dict:
    rating, cn = _fg_rating(score)
    return {"key": key, "label": label, "score": round(score, 1), "rating": rating, "rating_cn": cn}


def fear_greed_stats(
    indices: list[dict] | None = None,
    breadth_data: dict | None = None,
    activity: dict | None = None,
    volume: dict | None = None,
    volatility: dict | None = None,
    index_ma: list[dict] | None = None,
    position: dict | None = None,
) -> dict:
    """港股情绪指数 (0~100, 越低越恐慌): 由本页已有区块合成 7 项子指标。

    CNN 的 Fear & Greed 只覆盖美股, 港股没有免费同款, 这里用本页实时数据自算:
      指数动能 (恒指相对 MA20 偏离) / 市场宽度 (上涨占比) / 涨跌强度 (平均涨跌幅) /
      量能 (指数成交额 vs 63 日中位) / 波动率 (VHSI 一年分位取反) /
      52 周位置 (中位分位) / 风险偏好 (恒生科技 − 恒生指数)。
    历史按日落盘, 前值 (昨收/一周/一月/一年前) 与一年分位来自这份历史。
    """
    cached = _cache_get("fear_greed", _FG_TTL)
    if cached is not None:
        return cached
    state = market_state()
    by_code = {str(i.get("code")): i for i in (indices or []) if i.get("code")}

    hsi_dev20 = None
    for row in index_ma or []:
        if row.get("symbol") == "HSI":
            hsi_dev20 = row.get("dev20")
            break
    hsi_pct = (by_code.get("HSI") or {}).get("change_pct")
    tech_pct = (by_code.get("HSTECH") or {}).get("change_pct")

    up_pct = (breadth_data or {}).get("up_pct")
    avg_pct = (breadth_data or {}).get("avg_pct")
    vol_ratio = (volume or {}).get("avg_ratio")
    # 量能维度: 后端已用日内成交额占比曲线给出 pace 时 (pace_basis='curve') 直接使用;
    # 曲线不可用时才按已过时段线性折算并截到 3×, 避免盘中贴 0。
    vol_pct = (volume or {}).get("session_pct")
    if (
        vol_ratio is not None
        and (volume or {}).get("pace_basis") != "curve"
        and vol_pct
        and 0 < vol_pct < 99.5
    ):
        vol_ratio = min(3.0, vol_ratio / (vol_pct / 100.0))
    vhsi = (volatility or {}).get("vix") or {}
    vhsi_pct_1y = vhsi.get("pct_1y")
    pos_median = (position or {}).get("pos_median") if not (position or {}).get("pending") else None
    risk_diff = tech_pct - hsi_pct if tech_pct is not None and hsi_pct is not None else None

    indicators = [
        _indicator("momentum", "指数动能", _scale(hsi_dev20, -5.0, 5.0)),
        _indicator("breadth", "市场宽度", _scale(up_pct, 20.0, 80.0)),
        _indicator("strength", "涨跌强度", _scale(avg_pct, -3.0, 3.0)),
        _indicator("volume", "量能", _scale(vol_ratio, 0.5, 1.5)),
        _indicator("volatility", "波动率(VHSI)", 50.0 if vhsi_pct_1y is None else 100.0 - float(vhsi_pct_1y)),
        _indicator("position", "52周位置", _scale(pos_median, 0.0, 100.0)),
        _indicator("risk", "风险偏好", _scale(risk_diff, -2.0, 2.0)),
    ]
    score = round(sum(it["score"] for it in indicators) / len(indicators), 1)
    rating, rating_cn = _fg_rating(score)

    # 按日落盘: 同一天重复请求覆盖当天分数, 不重复追加
    history = _load_fg_history()
    today = state["hk_date"]
    if history and history[-1]["date"] == today:
        history[-1]["score"] = score
    else:
        history.append({"date": today, "score": score})
    _save_fg_history(history)

    prior = history[:-1] if history and history[-1]["date"] == today else history
    scores = [h["score"] for h in history]
    year = scores[-252:]

    def back(n: int) -> float | None:
        idx = len(prior) - n
        return prior[idx]["score"] if idx >= 0 and prior else None

    out = {
        "as_of": datetime.now(HK_TZ).isoformat(timespec="seconds"),
        "source": "hk_composite",
        "score": score,
        "rating": rating,
        "rating_cn": rating_cn,
        "prev_close": back(1),
        "prev_1w": back(5),
        "prev_1m": back(21),
        "prev_1y": back(252),
        "pct_1y": round(sum(1 for v in year if v < score) / len(year) * 100, 1) if len(year) >= 20 else None,
        "high_1y": round(max(year), 1) if len(year) >= 20 else None,
        "low_1y": round(min(year), 1) if len(year) >= 20 else None,
        "indicators": indicators,
    }
    _cache_put("fear_greed", out)
    return out


# ===== 概览组装 =====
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
_OVERVIEW_DEADLINE = 20.0


def overview() -> dict:
    started = _now()
    errors: dict[str, str] = {}
    stale: list[str] = []

    def guarded(name: str, fn):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - 各区块独立降级
            errors[name] = str(exc)
            logger.warning("hk overview %s failed: %s", name, exc)
            key = _STALE_KEY.get(name)
            if key:
                last = _cache_peek(key)
                if last is not None:
                    stale.append(name)
                    return last
            return None

    executor = ThreadPoolExecutor(max_workers=12, thread_name_prefix="hk-overview")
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
            "index_ma": executor.submit(guarded, "index_ma", index_ma_stats),
            "constituent": executor.submit(guarded, "constituent", constituent_breadth),
            "position": executor.submit(guarded, "position", position_stats),
        }
        _, pending = wait(futures.values(), timeout=_OVERVIEW_DEADLINE)
        result: dict[str, Any] = {}
        for name, fut in futures.items():
            if fut in pending:
                errors.setdefault(name, f"超时（>{_OVERVIEW_DEADLINE:.0f}s）")
                logger.warning("hk overview %s timeout (>%.0fs)", name, _OVERVIEW_DEADLINE)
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
        for fut in futures.values():
            fut.cancel()
        executor.shutdown(wait=False, cancel_futures=True)

    # 东财主源缺 60 日涨跌幅时 (降级新浪/腾讯源), 趋势强度用市值前 300 样本日K兜底
    act = result.get("activity")
    if isinstance(act, dict) and not (act.get("trend") or {}).get("n"):
        sample_trend = _sample_trend()
        if sample_trend:
            result["activity"] = {**act, "trend": sample_trend}

    breadth_data = guarded("breadth", breadth)
    if breadth_data is None:
        breadth_data = _cache_peek("breadth")
    fear_greed = guarded(
        "fear_greed",
        lambda: fear_greed_stats(
            indices=result.get("indices"),
            breadth_data=breadth_data,
            activity=result.get("activity"),
            volume=result.get("volume_stats"),
            volatility=result.get("volatility"),
            index_ma=result.get("index_ma"),
            position=result.get("position"),
        ),
    )

    state = market_state()
    body = {
        "as_of": datetime.now(HK_TZ).isoformat(timespec="seconds"),
        "source": "tencent",
        "market": state,
        "indices": result.get("indices") or [],
        "breadth": breadth_data,
        "sentiment": result.get("sentiment"),
        "volume_stats": result.get("volume_stats"),
        "activity": result.get("activity"),
        "dispatch": result.get("dispatch"),
        "volatility": result.get("volatility"),
        "fear_greed": fear_greed,
        "index_ma": result.get("index_ma") or [],
        "constituent": result.get("constituent"),
        "position": result.get("position"),
        "rankings": {k: (result.get(k) or []) for k in ("gainers", "losers", "turnover", "volume")},
        "errors": errors,
        "stale": sorted(set(stale)),
        "degraded": bool(errors),
        "took_ms": int((_now() - started) * 1000),
        "scan_source": _cache_peek("all_rows_src") or None,
    }
    # 情绪雷达: 与 A 股/美股共用 market_emotion 的统一六维骨架 (指数/广度/量能/
    # 风险偏好/抗跌/动量), 按自身历史分位计分, 港美分数从此可横比。
    try:
        from app.services import market_emotion

        metrics, data_date = market_emotion.metrics_from_overview("hk", body)
        body["emotion"] = market_emotion.evaluate("hk", metrics, data_date)
    except Exception as exc:  # noqa: BLE001 - 评分失败不影响看盘其余区块
        logger.warning("hk overview emotion failed: %s", exc)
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
        raise HkMarketError("; ".join(f"{k}: {v}" for k, v in errors.items()) or "行情数据全部不可用")
    return body


def warm_up() -> None:
    """启动预热: 全市场快照 (~1.5s) + 指数 + 曲线账本/当日样本, 失败静默。"""
    try:
        indices()
        _all_market_rows()
    except Exception as exc:  # noqa: BLE001 - 预热失败不影响服务
        logger.debug("hk_market: 预热跳过 (%s)", exc)
    try:
        _refresh_curves()
    except Exception as exc:  # noqa: BLE001 - 曲线预热失败不影响看盘
        logger.debug("hk_market: 曲线预热跳过 (%s)", exc)
