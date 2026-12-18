"""港股「速涨」监控：最近 1 分钟内快速拉升的个股（全市场口径）。

与 A 股速涨 (services/fast_rise.py) 同源的部分:
- 1 分钟窗口涨幅 = 现价 / 60 秒前价格 - 1，10 秒桶价格缓冲（轮询 8 秒，
  边界误差 ≤10 秒）；窗口起点历史至少覆盖 42 秒才出信号；
- 单只票 1 分钟涨幅 >= 2%，当日涨跌幅 > -6%（崩盘票的技术性反抽不做），
  只在连续竞价时段评估：09:35-12:00 / 13:00-16:00（跳过 09:30-09:35 开盘脉冲，
  午间休市清空缓冲，避免拿上午收盘价当基准）；
- 同一只票 1 分钟内不重推；再次拉升要「比上次再高 1 个点」才提前补一条，
  否则 3 分钟提醒一次；单票全天 5 次、全天 40 条、任意 30 分钟 8 条上限。

港股本地化改动:
- **不做板块广度约束**：A 股速涨依赖同花顺概念成分表（ext_gn_ths），港股没有
  等价的免费概念/行业成分源，硬凑会引入错误分类；改为全市场口径 —— 任何一只
  港股满足窗口涨幅即算候选，按窗口涨幅取前 2 只。页面会明确标注这个差异；
- 流动性门槛按港元动态设定：股价 >= HK$1、当日累计成交额 >= 8000 万港元 ×
  日内成交额进度（早盘保底 2,000 万，收盘即 8000 万；港股成交额高度前置，硬卡
  全天 8000 万会让上午几乎无信号），并且当日累计成交额排全市场 Top 300
  （`TOP_TURNOVER_N`），滤掉小票几笔单拉出来的伪异动；
- 行情用腾讯批量报价（60 只/次，8 并发，约 2,900 只 ~1.3 秒/轮）；
  标的列表复用 hk_market 的全市场快照（东财/新浪/磁盘三级兜底）。

状态按日落盘 data/hk_cache/fast_rise_state.json（当日触发记录 + 去重状态），
后台线程 hk-fast-rise 常驻采集，不依赖有人打开页面。
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections import deque
from datetime import datetime
from datetime import time as dtime
from itertools import pairwise
from typing import Any
from zoneinfo import ZoneInfo

from app.services import fast_rise_rank, fast_rise_store, hk_market

logger = logging.getLogger(__name__)

HK_TZ = ZoneInfo("Asia/Hong_Kong")

# ── 判据参数（与 A 股 fast_rise.py 同源，按港股流动性调了成交额门槛）──
WINDOW_MINUTES = 1
WINDOW_SECONDS = WINDOW_MINUTES * 60
WINDOW_FILL_RATIO = 0.7
BUCKET_SECONDS = 10
MIN_RISE = 0.02
MIN_DAY_PCT = -6.0                # 当日涨跌幅（百分点）> -6%，崩盘票的技术性反抽不做
DAY_UP = 0.0
MIN_PRICE = 1.0
MIN_AMOUNT = 2e7                  # 早盘保底门槛 (折算后低于此值时按 2,000 万港元)
MIN_AMOUNT_FULL_DAY = 8e7         # 收盘水位: 当日成交额 >= 8,000 万港元 (按日内进度折算)
TOP_TURNOVER_N = 300              # 当日累计成交额全市场排名 Top N (流动性闸门, 滤掉小票异动)
TAG_BIG_AMOUNT = 1e9              # 成交额 >= 10 亿港元标「大票」
REFRESH_SECONDS = 60
REPUSH_INTERVAL = 180
REPUSH_DELTA = 0.01
MAX_PUSH_PER_SYMBOL = 5
MAX_PUSH_PER_DAY = 40
MAX_PUSH_PER_30MIN = 8
TOP_N = 2
BUFFER_MINUTES = 10
SESSIONS = ((dtime(9, 35), dtime(12, 0)), (dtime(13, 0), dtime(16, 0)))
POLL_SECONDS = 8.0

_STATE_REL = "hk_cache/fast_rise_state.json"
_MAX_EVENTS = 60


def _session_key(now: datetime) -> str | None:
    """当前属于哪个连续竞价时段: 'YYYY-MM-DD:0/1'; 非交易时段返回 None。"""
    if now.weekday() >= 5:
        return None
    t = now.time()
    for idx, (start, end) in enumerate(SESSIONS):
        if start <= t <= end:
            return f"{now.date().isoformat()}:{idx}"
    return None


def in_session(now: datetime | None = None) -> bool:
    return _session_key(now or datetime.now(HK_TZ)) is not None


# ── 日内成交额进度 (时间折算门槛用) ──────────────────────
# 港股成交额高度前置: 开盘 5 分钟就做了全天的 ~9%, 10:00 已做 ~23%, 午收 ~50%。
# 若全时段硬卡 8000 万, 早上 10 点前只有极少数大票能达标, 上午信号几乎清零。
# 门槛 = 收盘水位 8000 万 × 当前累计成交额进度 (线性插值), 且不低于早盘保底
# 2000 万 —— 等价于「按当前进度折算到全天的成交额 >= 8000 万」: 早盘只要求
# 到当时为止该有的成交额, 越接近收盘越接近 8000 万 (16:00 正好 8000 万)。
# 进度标定: stock.hk_intraday_curve 里 12-14~12-17 四个交易日 HSCEI 曲线累计
# 占比的中位数; 分钟序号定义同 hk_curve_store: 09:30=0, 12:00=150, 13:01=151, 16:00=330。
_PROGRESS_POINTS = (
    (0, 0.0), (5, 0.094), (15, 0.159), (30, 0.231), (60, 0.344), (90, 0.426),
    (120, 0.499), (150, 0.499), (151, 0.499), (181, 0.626), (211, 0.693),
    (241, 0.765), (271, 0.831), (304, 0.913), (330, 1.0),
)


def _minute_seq(t: dtime) -> int:
    """当日交易分钟序号: 09:30=0, 12:00=150, 13:01=151, 16:00=330。"""
    m = t.hour * 60 + t.minute
    if m <= 12 * 60:
        return max(0, min(150, m - (9 * 60 + 30)))
    return max(150, min(330, 150 + (m - 13 * 60)))


def intraday_progress(now: datetime) -> float:
    """当日累计成交额进度 0..1 (按标定节点线性插值; 午休/盘外夹到最近边界)。"""
    seq = _minute_seq(now.time())
    for (s0, p0), (s1, p1) in pairwise(_PROGRESS_POINTS):
        if s0 <= seq <= s1:
            if s1 == s0:
                return p1
            return p0 + (p1 - p0) * (seq - s0) / (s1 - s0)
    return 1.0


def amount_floor(now: datetime) -> float:
    """当日成交额门槛: 8000 万 × 日内进度, 早盘保底 2000 万 (16:00 即 8000 万)。"""
    return max(MIN_AMOUNT, MIN_AMOUNT_FULL_DAY * intraday_progress(now))


class HkFastRiseMonitor:
    """带 10 秒桶价格缓冲的港股速涨监控器（纯逻辑，不触网，便于单测）。"""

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
        now = now or datetime.now(HK_TZ)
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
            self._feed(snap, now)
            retw = self._window_returns(snap, now)
            if not retw:
                return []
            if not self._ready_at:
                self._ready_at = now.timestamp()

            floor = amount_floor(now)
            cand: list[dict] = []
            for sym, price, pct, amount, name in snap:
                ret = retw.get(sym)
                if ret is None or ret < MIN_RISE:
                    continue
                if price < MIN_PRICE or amount < floor:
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
        now = datetime.now(HK_TZ)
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
                "min_amount": round(amount_floor(now)),
                "min_amount_full_day": MIN_AMOUNT_FULL_DAY,
                "min_amount_base": MIN_AMOUNT,
                "min_price": MIN_PRICE,
                "top_turnover_n": TOP_TURNOVER_N,
                "amount_progress": round(intraday_progress(now), 4),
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
        if len(recent) >= MAX_PUSH_PER_30MIN or state["count"] >= MAX_PUSH_PER_DAY:
            return []
        events: list[dict] = []
        for row in cand:
            if len(events) >= TOP_N or state["count"] >= MAX_PUSH_PER_DAY:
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
            state["times"].append(now_ts)
            state["events"].append(event)
        if events:
            state["events"] = state["events"][-_MAX_EVENTS:]
            self._save_state(state)
            logger.info(
                "[港股速涨] %s 命中 %s",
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
            logger.warning("[港股速涨] 状态写入失败: %s", exc)


# ── 行情采集与后台线程 ────────────────────────────────────
def _fetch_quotes() -> list[dict]:
    """全市场港股报价: 标的列表复用 hk_market 快照 (三级兜底), 价格用新浪 rt_hk 实时报价
    (腾讯 qt.gtimg.cn 的港股报价实测滞后 ~15 分钟, 只能作兜底)。"""
    rows = hk_market._all_market_rows()
    codes = list(dict.fromkeys(
        str(r.get("f12") or "").strip() for r in rows if r.get("f12")
    ))
    if not codes:
        return []
    quotes = hk_market.realtime_quote_map(codes)
    out: list[dict] = []
    for code, q in quotes.items():
        price, pct = q.get("f2"), q.get("f3")
        if price is None or pct is None:
            continue
        try:
            out.append({
                "symbol": code,
                "name": q.get("f14") or code,
                "price": float(price),
                "change_pct": float(pct),
                "amount": float(q.get("f6") or 0.0),
            })
        except (TypeError, ValueError):
            continue
    return out


_monitor: HkFastRiseMonitor | None = None
_monitor_guard = threading.Lock()
_started = False


def get_monitor() -> HkFastRiseMonitor:
    global _monitor
    with _monitor_guard:
        if _monitor is None:
            _monitor = HkFastRiseMonitor()
        return _monitor


def _loop(monitor: HkFastRiseMonitor) -> None:
    while True:
        started = time.time()
        try:
            now = datetime.now(HK_TZ)
            if in_session(now):
                rows: list[dict] = []
                err: str | None = None
                try:
                    rows = _fetch_quotes()
                except Exception as exc:  # noqa: BLE001 - 单轮失败不退出, 下轮再试
                    err = str(exc)[:160]
                    logger.debug("[港股速涨] 报价拉取失败: %s", exc)
                events = monitor.evaluate(rows, now=now, poll_error=err)
                if events:
                    # 触发事件同步落库 MySQL (stock.fast_rise_event), 供跨日统计与回测
                    try:
                        fast_rise_store.save_events(
                            "hk", now.date().isoformat(), events, currency="HKD",
                        )
                    except Exception as exc:  # noqa: BLE001 - 入库失败不能影响监控
                        logger.debug("[港股速涨] 事件入库异常: %s", exc)
        except Exception as exc:  # noqa: BLE001 - 采集线程绝不能退出
            logger.debug("[港股速涨] 循环异常: %s", exc)
        time.sleep(max(0.5, POLL_SECONDS - (time.time() - started)))


def start_monitor() -> None:
    """启动港股速涨后台采集线程 (幂等)。"""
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
            fast_rise_store.backfill_state_file("hk", path, "HKD")
    except Exception as exc:  # noqa: BLE001
        logger.debug("[港股速涨] 启动补写事件失败: %s", exc)
    threading.Thread(target=_loop, args=(monitor,), name="hk-fast-rise", daemon=True).start()


def status() -> dict[str, Any]:
    """给 /api/hk/fast_rise 的快照: 当日触发记录 (最新在前) + 监控状态。"""
    out = get_monitor().status()
    out["running"] = bool(_started or out.get("running"))
    return out
