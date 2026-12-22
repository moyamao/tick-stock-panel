"""港股「速涨」监控：最近 1 分钟内快速拉升的个股（全市场口径）。

与 A 股速涨 (services/fast_rise.py) 同源的部分:
- 1 分钟窗口涨幅 = 现价 / 60 秒前价格 - 1，10 秒桶价格缓冲（轮询 3 秒，
  边界误差 ≤10 秒）；窗口起点历史至少覆盖 42 秒才出信号；
- 单只票 1 分钟涨幅 >= 2%，当日涨跌幅 > -6%（崩盘票的技术性反抽不做），
  只在连续竞价时段评估：09:31-12:00 / 13:00-16:00（只跳过 09:30-09:31 开盘第 1
  分钟，从开盘第 2 分钟起算；午间休市清空缓冲，避免拿上午收盘价当基准）；
- 同一只票 1 分钟内不重推；再次拉升要「比上次再高 1 个点」才提前补一条，
  否则 3 分钟提醒一次；单票全天 5 次、全天 80 条、任意 30 分钟 15 条上限
  （2026-12-21 午后：全天上限 40 → 80，上午 40 条配额用尽后下午继续监控）
（开盘 5 分钟内—09:31-09:36 / 13:00-13:05—的推送不占 30 分钟滚动配额）。

港股本地化改动:
- **不做板块广度约束**：A 股速涨依赖同花顺概念成分表（ext_gn_ths），港股没有
  等价的免费概念/行业成分源，硬凑会引入错误分类；改为全市场口径 —— 任何一只
  港股满足窗口涨幅即算候选，按窗口涨幅取前 2 只。页面会明确标注这个差异；
- 流动性门槛按「实时成交额排名」设定：股价 >= HK$1，总市值 >= 20 亿港元
  （`MIN_MARKET_CAP`，滤掉细价小市值票），且触发时点当日累计成交额排全市场
  Top 220（`TOP_TURNOVER_N`）；实测 8000 万港元大致对应第 212~217 名
  （12-15~12-18 四个交易日全市场日成交额，排名稳定），按名次取而不是按金额取，
  早盘成交额少时门槛自动降低、放量日自动抬高，不会出现上午一刀切没信号；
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
MIN_MARKET_CAP = 2e9              # 总市值 >= 20 亿港元 (细价小市值妖股/仙股不推)
MIN_AMOUNT = 1e7                  # 极低保底 (仅防快照不全时排名失真; 正常时段 Top N 门槛远高于此)
TOP_TURNOVER_N = 220              # 当日累计成交额全市场排名 Top N (≈ 8,000 万港元, 12-15~12-18 实测 212~217 名)
TAG_BIG_AMOUNT = 1e9              # 成交额 >= 10 亿港元标「大票」
REFRESH_SECONDS = 60
REPUSH_INTERVAL = 180
REPUSH_DELTA = 0.01
MAX_PUSH_PER_SYMBOL = 5
MAX_PUSH_PER_DAY = 80
MAX_PUSH_PER_30MIN = 15
OPEN_EXEMPT_SECONDS = 300        # 开盘(每段交易时段开始)后前 5 分钟不占 30 分钟滚动配额
TOP_N = 2
BUFFER_MINUTES = 10
SESSIONS = ((dtime(9, 31), dtime(12, 0)), (dtime(13, 0), dtime(16, 0)))
POLL_SECONDS = 3.0  # 轮询 3s（2026-12-21 由 8s 下调，压缩信号发现延迟）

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


def in_open_exempt(now: datetime) -> bool:
    """是否为某段交易时段开盘后的前 5 分钟 (09:31-09:36 / 13:00-13:05)。

    开盘 5 分钟内成交的速涨信号不计入 30 分钟滚动配额 (`state["times"]`),
    否则开盘一波就会把配额吃光、后面整段静默; 全天 80 条与单票 5 次上限仍生效。
    """
    t = now.time()
    for start, end in SESSIONS:
        if start <= t <= end:
            start_min = start.hour * 60 + start.minute
            elapsed = (now.hour * 60 + now.minute - start_min) * 60 + now.second
            return elapsed < OPEN_EXEMPT_SECONDS
    return False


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
        self._cutoff_amount: float = 0.0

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
            self._cutoff_amount = cutoff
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
                "min_amount": MIN_AMOUNT,
                "min_price": MIN_PRICE,
                "min_market_cap": MIN_MARKET_CAP,
                "top_turnover_n": TOP_TURNOVER_N,
                "turnover_cutoff": round(self._cutoff_amount),  # 上一轮 Top N 的实际成交额门槛 (港元)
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
        """symbol -> 总市值 (港元); 缺字段或非法值记 0 (视为未知)。"""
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
    # 总市值取自全市场快照的 f20 (东财/腾讯, 单位港元), 新浪实时报价没有市值字段
    caps: dict[str, float] = {}
    for r in rows:
        sym = str(r.get("f12") or "").strip()
        if not sym:
            continue
        # 停牌/无报价行东财返回 "-" 之类非数值, 不能让整个快照转换崩掉整轮轮询
        try:
            caps[sym] = float(r.get("f20") or 0.0)
        except (TypeError, ValueError):
            caps[sym] = 0.0
    codes = list(caps.keys())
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
                "mkt_cap": caps.get(code, 0.0),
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
