"""美股「速涨」监控：最近 1 分钟内快速拉升的个股（全市场口径）。

与 A 股速涨 (services/fast_rise.py)、港股速涨 (services/hk_fast_rise.py) 同源的部分:
- 1 分钟窗口涨幅 = 现价 / 60 秒前价格 - 1，10 秒桶价格缓冲（轮询 8 秒，
  边界误差 ≤10 秒）；窗口起点历史至少覆盖 42 秒才出信号；
- 单只票 1 分钟涨幅 >= 2%，当日涨跌幅 > -6%（崩盘票的技术性反抽不做），
  只在连续竞价时段评估：09:31-16:00 美东时间（只跳过 09:30-09:31 开盘第 1 分钟，从开盘第 2 分钟起算）；
- 同一只票 1 分钟内不重推；再次拉升要「比上次再高 1 个点」才提前补一条，
  否则 3 分钟提醒一次；单票全天 5 次、全天 40 条、任意 30 分钟 15 条上限
（开盘 5 分钟内—09:31-09:36 / 13:00-13:05—的推送不占 30 分钟滚动配额）。

美股本地化改动:
- **不做板块广度约束**：A 股速涨依赖同花顺概念成分表，美股没有等价的免费
  概念/行业成分源，改为全市场口径 —— 任何一只美股满足窗口涨幅即算候选，
  按窗口涨幅取前 2 只。页面会明确标注这个差异；
- 流动性门槛按美元调为：股价 >= $1、总市值 >= 5 亿美元（`MIN_MARKET_CAP`，
  美国约一半标的市值不足 5 亿，微盘/仙股全滤掉）、当日成交额 >= 500 万美元，
  并且当日累计成交额排全市场 Top 800（`TOP_TURNOVER_N`，美国 6200 只 ≈ 前 13%，
  门槛约 $1.4 亿；若直接套 300 只剩 254 只超大盘，信号会极少）；
- 行情用腾讯美股批量报价（120 只/次 × 6 并发，全市场约 6,200 只 ~2 秒/轮），
  与美股看盘的 tick / 全市场扫描同一数据源；
- 无午间休市；仅按工作日 + 美东时段判定（不含美股节假日/半日市，与
  us_market.market_state 同为粗略口径）。

状态按日落盘 data/us_cache/fast_rise_state.json（当日触发记录 + 去重状态），
后台线程 us-fast-rise 常驻采集，不依赖有人打开页面。
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections import deque
from datetime import datetime
from datetime import time as dtime
from typing import Any
from zoneinfo import ZoneInfo

from app.services import fast_rise_rank, fast_rise_store, us_market

logger = logging.getLogger(__name__)

US_TZ = ZoneInfo("America/New_York")

# ── 判据参数（与 A 股 / 港股 fast_rise 同源，按美股流动性调了成交额门槛）──
WINDOW_MINUTES = 1
WINDOW_SECONDS = WINDOW_MINUTES * 60
WINDOW_FILL_RATIO = 0.7
BUCKET_SECONDS = 10
MIN_RISE = 0.02
MIN_DAY_PCT = -6.0                # 当日涨跌幅（百分点）> -6%，崩盘票的技术性反抽不做
DAY_UP = 0.0
MIN_PRICE = 1.0
MIN_MARKET_CAP = 5e8              # 总市值 >= 5 亿美元 (微盘/仙股不推)
MIN_AMOUNT = 5e6                  # 当日成交额 >= 500 万美元
TOP_TURNOVER_N = 800              # 当日累计成交额全市场排名 Top N (美股 6200 只; 800≈13%, 门槛约 $1.4 亿)
TAG_BIG_AMOUNT = 5e8              # 成交额 >= 5 亿美元标「大票」
REFRESH_SECONDS = 60
REPUSH_INTERVAL = 180
REPUSH_DELTA = 0.01
MAX_PUSH_PER_SYMBOL = 5
MAX_PUSH_PER_DAY = 40
MAX_PUSH_PER_30MIN = 15
OPEN_EXEMPT_SECONDS = 300        # 开盘(每段交易时段开始)后前 5 分钟不占 30 分钟滚动配额
TOP_N = 2
BUFFER_MINUTES = 10
# 美股连续竞价 09:30-16:00 (美东), 只跳过开盘第 1 分钟 (09:30-09:31), 09:31 起算; 无午休
SESSIONS = ((dtime(9, 31), dtime(16, 0)),)
POLL_SECONDS = 8.0

_STATE_REL = "us_cache/fast_rise_state.json"
_MAX_EVENTS = 60


def _session_key(now: datetime) -> str | None:
    """当前属于哪个连续竞价时段: 'YYYY-MM-DD:0'; 非交易时段返回 None。"""
    if now.weekday() >= 5:
        return None
    t = now.time()
    for idx, (start, end) in enumerate(SESSIONS):
        if start <= t <= end:
            return f"{now.date().isoformat()}:{idx}"
    return None


def in_session(now: datetime | None = None) -> bool:
    return _session_key(now or datetime.now(US_TZ)) is not None


def in_open_exempt(now: datetime) -> bool:
    """是否为某段交易时段开盘后的前 5 分钟 (09:31-09:36 / 13:00-13:05)。

    开盘 5 分钟内成交的速涨信号不计入 30 分钟滚动配额 (`state["times"]`),
    否则开盘一波就会把配额吃光、后面整段静默; 全天 40 条与单票 5 次上限仍生效。
    """
    t = now.time()
    for start, end in SESSIONS:
        if start <= t <= end:
            start_min = start.hour * 60 + start.minute
            elapsed = (now.hour * 60 + now.minute - start_min) * 60 + now.second
            return elapsed < OPEN_EXEMPT_SECONDS
    return False


class UsFastRiseMonitor:
    """带 10 秒桶价格缓冲的美股速涨监控器（纯逻辑，不触网，便于单测）。"""

    def __init__(self, state_path=None) -> None:
        self._state_path_override = state_path
        self._lock = threading.Lock()
        self._buf: dict[str, deque[tuple[int, float]]] = {}
        self._buf_day: str | None = None
        self._session_key: str = ""
        self._ready_at: float = 0.0
        self._polled: int = 0
        self._updated_at: str = ""
        self._error: str | None = None
        self._running: bool = False
        self._last_poll_ts: float = 0.0

    # ── 对外入口 ───────────────────────────────────────────
    def mark_running(self) -> None:
        self._running = True

    def evaluate(self, rows: list[dict], *, now: datetime | None = None,
                 poll_error: str | None = None) -> list[dict]:
        """喂一轮全市场报价 (symbol/name/price/change_pct/amount)，返回新触发的速涨事件。"""
        now = now or datetime.now(US_TZ)
        with self._lock:
            self._polled = len(rows)
            self._last_poll_ts = now.timestamp()
            self._updated_at = now.strftime("%Y-%m-%d %H:%M:%S")
            self._error = poll_error
            key = _session_key(now)
            if key is None:
                return []
            if key != self._session_key or self._buf_day != now.date().isoformat():
                self._buf.clear()
                self._session_key = key
                self._buf_day = now.date().isoformat()
                self._ready_at = 0.0
            snap = self._prepare(rows)
            if not snap:
                return []
            # 流动性闸门: 当日累计成交额全市场 Top N (不足 N 只时不过滤)
            cutoff, asc_amounts = fast_rise_rank.cutoff_and_rank(
                (amount for _s, _p, _pct, amount, _n in snap), TOP_TURNOVER_N,
            )
            caps = self._market_caps(rows)
            self._feed(snap, now)
            retw = self._window_returns(snap, now)
            if not retw:
                return []
            if not self._ready_at:
                self._ready_at = now.timestamp()

            cand: list[dict] = []
            for sym, price, pct, amount, name in snap:
                ret = retw.get(sym)
                if ret is None or ret < MIN_RISE:
                    continue
                if price < MIN_PRICE or amount < MIN_AMOUNT:
                    continue
                cap = caps.get(sym, 0.0)
                if 0 < cap < MIN_MARKET_CAP:  # 市值未知 (0) 时不误杀, 由成交额排名把关
                    continue
                if amount < cutoff:
                    continue
                if pct <= MIN_DAY_PCT:
                    continue
                cand.append({
                    "symbol": sym, "name": name, "price": price,
                    "change_pct": pct, "amount": amount,
                    "amount_rank": fast_rise_rank.rank_of(asc_amounts, amount),
                    "window_ret": ret,
                })
            if not cand:
                return []
            cand.sort(key=lambda x: x["window_ret"], reverse=True)
            return self._emit(cand, now)

    def status(self) -> dict[str, Any]:
        now = datetime.now(US_TZ)
        today = now.date().isoformat()
        with self._lock:
            state = self._load_state(today)
            session_active = _session_key(now) is not None
            return {
                "date": today,
                "running": self._running,
                "session_active": session_active,
                "poll_seconds": POLL_SECONDS,
                "window_minutes": WINDOW_MINUTES,
                "min_rise_pct": round(MIN_RISE * 100, 1),
                "min_day_pct": round(MIN_DAY_PCT, 1),
                "min_amount": MIN_AMOUNT,
                "min_price": MIN_PRICE,
                "min_market_cap": MIN_MARKET_CAP,
                "top_turnover_n": TOP_TURNOVER_N,
                "polled": self._polled,
                "tracked": len(self._buf),
                "warming": bool(session_active and not self._ready_at),
                "updated_at": self._updated_at,
                "last_poll_ts": self._last_poll_ts,
                "count": int(state.get("count") or 0),
                "events": list(reversed(state.get("events") or [])),
                "error": self._error,
                "scope": "market",  # 全市场口径 (无板块广度约束)
            }

    # ── 价格缓冲 ───────────────────────────────────────────
    @staticmethod
    def _market_caps(rows: list[dict]) -> dict[str, float]:
        """symbol -> 总市值 (美元); 缺字段或非法值记 0 (视为未知)。"""
        out: dict[str, float] = {}
        for r in rows:
            sym = str(r.get("symbol") or "").strip()
            if not sym:
                continue
            try:
                out[sym] = float(r.get("mkt_cap") or 0.0)
            except (TypeError, ValueError):
                out[sym] = 0.0
        return out

    @staticmethod
    def _prepare(rows: list[dict]) -> list[tuple[str, float, float, float, str]]:
        out: list[tuple[str, float, float, float, str]] = []
        for r in rows:
            sym = str(r.get("symbol") or "").strip()
            if not sym:
                continue
            try:
                price = float(r.get("price") or 0.0)
                pct = float(r.get("change_pct") or 0.0)
                amount = float(r.get("amount") or 0.0)
            except (TypeError, ValueError):
                continue
            if price <= 0:
                continue
            out.append((sym, price, pct, amount, str(r.get("name") or sym)))
        return out

    def _feed(self, snap: list[tuple[str, float, float, float, str]], now: datetime) -> None:
        ts = int(now.timestamp())
        bucket = ts - ts % BUCKET_SECONDS
        cutoff = ts - BUFFER_MINUTES * 60
        maxlen = BUFFER_MINUTES * 60 // BUCKET_SECONDS + 2
        for sym, price, _pct, _amt, _name in snap:
            dq = self._buf.get(sym)
            if dq is None:
                dq = self._buf[sym] = deque(maxlen=maxlen)
            while dq and dq[0][0] < cutoff:
                dq.popleft()
            if dq and dq[-1][0] == bucket:
                dq[-1] = (bucket, price)
            else:
                dq.append((bucket, price))

    def _window_returns(self, snap: list[tuple[str, float, float, float, str]],
                        now: datetime) -> dict[str, float] | None:
        now_ts = int(now.timestamp())
        target = now_ts - WINDOW_SECONDS
        need = max(1, int(WINDOW_SECONDS * WINDOW_FILL_RATIO))
        out: dict[str, float] = {}
        for sym, _price, _pct, _amt, _name in snap:
            dq = self._buf.get(sym)
            if not dq or len(dq) < 2:
                continue
            base = None
            for ts, px in dq:
                if ts <= target:
                    base = px
                else:
                    break
            if base is None:
                oldest_ts, oldest_px = dq[0]
                if now_ts - oldest_ts < need:
                    continue
                base = oldest_px
            if not base or base <= 0:
                continue
            out[sym] = float(dq[-1][1]) / float(base) - 1.0
        return out or None

    # ── 推送/去重 ──────────────────────────────────────────
    def _emit(self, cand: list[dict], now: datetime) -> list[dict]:
        day = now.date().isoformat()
        state = self._load_state(day)
        now_ts = int(now.timestamp())
        recent = [t for t in (state.get("times") or []) if now_ts - int(t) < 1800]
        state["times"] = recent
        if state["count"] >= MAX_PUSH_PER_DAY:
            return []
        # 开盘 5 分钟内推送不写入 times → 不占 30 分钟滚动配额 (全天/单票上限照常)
        exempt = in_open_exempt(now)
        if not exempt and len(recent) >= MAX_PUSH_PER_30MIN:
            return []
        events: list[dict] = []
        for row in cand:
            # 全天上限 / 30 分钟滚动配额都在循环内判, 一轮推多条时不会溢出上限 (7→9)
            if len(events) >= TOP_N or state["count"] >= MAX_PUSH_PER_DAY:
                break
            if not exempt and len(recent) + len(events) >= MAX_PUSH_PER_30MIN:
                break
            sym = row["symbol"]
            rec = state["symbols"].get(sym)
            if rec and int(rec.get("n") or 0) >= MAX_PUSH_PER_SYMBOL:
                continue
            if rec:
                gap = now_ts - int(rec.get("last_ts") or 0)
                if gap < REFRESH_SECONDS:
                    continue
                grew = row["window_ret"] >= float(rec.get("last_ret") or 0) + REPUSH_DELTA
                if not grew and gap < REPUSH_INTERVAL:
                    continue

            day_pct = float(row["change_pct"])
            tags: list[str] = []
            if float(row["amount"]) >= TAG_BIG_AMOUNT:
                tags.append("大票")
            event = {
                "ts": now_ts * 1000 + len(events),
                "time": now.strftime("%H:%M:%S"),
                "symbol": sym,
                "name": row["name"],
                "price": round(float(row["price"]), 3),
                "window_ret": round(float(row["window_ret"]), 4),
                "change_pct": round(day_pct, 2),
                "amount": round(float(row["amount"]), 0),
                "amount_rank": int(row.get("amount_rank") or 0),
                "day_kind": "强势延续" if day_pct >= DAY_UP else "超跌反弹",
                "tags": tags,
                "window_minutes": WINDOW_MINUTES,
            }
            events.append(event)
            state["symbols"][sym] = {
                "n": int((rec or {}).get("n") or 0) + 1,
                "last_ts": now_ts,
                "last_ret": round(float(row["window_ret"]), 4),
            }
            state["count"] = int(state.get("count") or 0) + 1
            if not exempt:
                state["times"].append(now_ts)
            state["events"].append(event)
        if events:
            state["events"] = state["events"][-_MAX_EVENTS:]
            self._save_state(state)
            logger.info(
                "[美股速涨] %s 命中 %s",
                day, [(e["symbol"], e["window_ret"]) for e in events],
            )
        return events

    # ── 当日状态落盘 ───────────────────────────────────────
    def _state_path(self):
        if self._state_path_override is not None:
            return self._state_path_override
        try:
            from app.config import settings

            return settings.data_dir / _STATE_REL
        except Exception:  # noqa: BLE001 - 测试/无配置环境降级为纯内存
            return None

    def _load_state(self, day: str) -> dict[str, Any]:
        blank: dict[str, Any] = {"date": day, "symbols": {}, "count": 0, "times": [], "events": []}
        path = self._state_path()
        if path is None:
            return blank
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return blank
        if not isinstance(raw, dict) or raw.get("date") != day:
            return blank
        return {
            "date": day,
            "symbols": dict(raw.get("symbols") or {}),
            "count": int(raw.get("count") or 0),
            "times": list(raw.get("times") or []),
            "events": list(raw.get("events") or []),
        }

    def _save_state(self, state: dict[str, Any]) -> None:
        path = self._state_path()
        if path is None:
            return
        try:
            if not path.parent.exists():
                path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(state, ensure_ascii=False),
                encoding="utf-8",
            )
            tmp.replace(path)
        except OSError as exc:
            logger.warning("[美股速涨] 状态写入失败: %s", exc)


# ── 行情采集与后台线程 ────────────────────────────────────
def _fetch_quotes() -> list[dict]:
    """全市场美股报价: 直接走 us_market 腾讯全市场批量扫描 (120 只/批 × 6 并发,
    约 6,200 只 ~2 秒), 与美股看盘的 tick / 全市场扫描同一数据源。"""
    rows = us_market._strip_dual_class(us_market._tx_all_rows())
    out: list[dict] = []
    for r in rows:
        price, pct = r.get("f2"), r.get("f3")
        if price is None or pct is None:
            continue
        sym = str(r.get("f12") or "").strip()
        if not sym:
            continue
        try:
            try:
                mkt_cap = float(r.get("f20") or 0.0)
            except (TypeError, ValueError):
                mkt_cap = 0.0  # 缺字段/占位符 "-" 按未知市值放行, 不丢这只票
            out.append({
                "symbol": sym,
                "name": str(r.get("f14") or sym),
                "price": float(price),
                "change_pct": float(pct),
                "amount": float(r.get("f6") or 0.0),
                "mkt_cap": mkt_cap,  # 总市值 = 现价 × 总股本 (美元)
            })
        except (TypeError, ValueError):
            continue
    return out


_monitor: UsFastRiseMonitor | None = None
_monitor_guard = threading.Lock()
_started = False


def get_monitor() -> UsFastRiseMonitor:
    global _monitor
    with _monitor_guard:
        if _monitor is None:
            _monitor = UsFastRiseMonitor()
        return _monitor


def _loop(monitor: UsFastRiseMonitor) -> None:
    while True:
        started = time.time()
        try:
            now = datetime.now(US_TZ)
            if in_session(now):
                rows: list[dict] = []
                err: str | None = None
                try:
                    rows = _fetch_quotes()
                except Exception as exc:  # noqa: BLE001 - 单轮失败不退出, 下轮再试
                    err = str(exc)[:160]
                    logger.debug("[美股速涨] 报价拉取失败: %s", exc)
                events = monitor.evaluate(rows, now=now, poll_error=err)
                if events:
                    # 触发事件同步落库 MySQL (stock.fast_rise_event), 供跨日统计与回测
                    try:
                        fast_rise_store.save_events(
                            "us", now.date().isoformat(), events, currency="USD",
                        )
                    except Exception as exc:  # noqa: BLE001 - 入库失败不能影响监控
                        logger.debug("[美股速涨] 事件入库异常: %s", exc)
        except Exception as exc:  # noqa: BLE001 - 采集线程绝不能退出
            logger.debug("[美股速涨] 循环异常: %s", exc)
        time.sleep(max(0.5, POLL_SECONDS - (time.time() - started)))


def start_monitor() -> None:
    """启动美股速涨后台采集线程 (幂等)。"""
    global _started
    with _monitor_guard:
        if _started:
            return
        _started = True
    monitor = get_monitor()
    monitor.mark_running()
    # 进程重启后把当日 JSON 状态里已触发的事件补写进库 (幂等, 不丢重启前的事件)
    try:
        path = monitor._state_path()
        if path is not None:
            fast_rise_store.backfill_state_file("us", path, "USD")
    except Exception as exc:  # noqa: BLE001
        logger.debug("[美股速涨] 启动补写事件失败: %s", exc)
    threading.Thread(target=_loop, args=(monitor,), name="us-fast-rise", daemon=True).start()


def status() -> dict[str, Any]:
    """给 /api/us/fast_rise 的快照: 当日触发记录 (最新在前) + 监控状态。"""
    out = get_monitor().status()
    out["running"] = bool(_started or out.get("running"))
    return out
