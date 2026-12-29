"""港股「速涨」监控：最近 1 分钟内快速拉升的个股（全市场口径）。

与 A 股速涨 (services/fast_rise.py) 同源的部分:
- 1 分钟窗口涨幅 = 现价 / 60 秒前价格 - 1，2 秒桶价格缓冲（轮询 2 秒，
  边界误差 ≤2 秒）；窗口起点历史至少覆盖 42 秒才出信号；
- **两层口径（2026-12-29）**：
  - 观察层 `OBSERVE_MIN_RISE = 1%`：只记录（records → fast_rise_event 入库 +
    前向结果 signal_outcomes），不展示在速涨面板、不推送、不进执行桥；
  - 交易层 `MIN_RISE = 2%`：达到交易条件才进 events（面板展示 + 推送执行桥），
    同样入库（layer=trade）；每轮推送保留 TOP_N=2，其余交易层候选只入库不推；
- 当日涨跌幅 > -6%（崩盘票的技术性反抽不做），只在连续竞价时段评估：
  09:31-12:00 / 13:00-16:00（只跳过 09:30-09:31 开盘第 1 分钟，从开盘第 2 分钟
  起算；午间休市清空缓冲，避免拿上午收盘价当基准）；
- 同一只票 1 分钟内不重推；再次拉升要「比上次再高 1 个点」才提前补一条，
  否则 3 分钟提醒一次；
- **2026-12-28 取消数量配额**（`PUSH_QUOTA_ENABLED=False`）：单票全天次数、
  全天总条数、任意 30 分钟条数不再生效；仍保留同票 60 秒冷却 + 3 分钟/再涨 1 个点
  的防重复节流。历史口径（已取消）：单票 5 次、全天 80 条、30 分钟 15 条。

港股本地化改动:
- **不做板块广度约束**：A 股速涨依赖同花顺概念成分表（ext_gn_ths），港股没有
  等价的免费概念/行业成分源，硬凑会引入错误分类；改为全市场口径 —— 任何一只
  港股满足窗口涨幅即算候选，按窗口涨幅排序取前 2 只推送，其余只进全量记录（数量配额已取消）。页面会明确标注这个差异；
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

from app.services import fast_rise_rank, fast_rise_shadow, fast_rise_store, hk_market

logger = logging.getLogger(__name__)

HK_TZ = ZoneInfo("Asia/Hong_Kong")

# ── 判据参数（与 A 股 fast_rise.py 同源，按港股流动性调了成交额门槛）──
WINDOW_MINUTES = 1
WINDOW_SECONDS = WINDOW_MINUTES * 60
WINDOW_FILL_RATIO = 0.7
BUCKET_SECONDS = 2
OBSERVE_MIN_RISE = 0.01          # 观察层: 1 分钟 >=1% 只记录（入库+前向结果），不展示/不推送/不交易
MIN_RISE = 0.02                  # 交易层: 1 分钟 >=2%，达到交易条件才进 events（面板展示 + 推送执行桥）
MIN_DAY_PCT = -6.0                # 当日涨跌幅（百分点）> -6%，崩盘票的技术性反抽不做
DAY_UP = 0.0
MIN_PRICE = 1.0
MIN_MARKET_CAP = 2e9              # 总市值 >= 20 亿港元 (细价小市值妖股/仙股不推)
MIN_AMOUNT = 1e7                  # 极低保底 (仅防快照不全时排名失真; 正常时段 Top N 门槛远高于此)
TOP_TURNOVER_N = 220              # 当日累计成交额全市场排名 Top N (≈ 8,000 万港元, 12-15~12-18 实测 212~217 名)
TAG_BIG_AMOUNT = 1e9              # 成交额 >= 10 亿港元标「大票」
REFRESH_SECONDS = 60
RECORD_COOLDOWN_SECONDS = 60       # 全量记录: 同一只票同一分钟最多记 1 条（不占推送配额）
REPUSH_INTERVAL = 180
REPUSH_DELTA = 0.01
PUSH_QUOTA_ENABLED = False        # 2026-12-28 取消数量配额（置 True 可恢复下面的上限）；每轮 TOP_N=2 始终生效
MAX_PUSH_PER_SYMBOL = 5           # 配额开启时生效：单票全天次数
MAX_PUSH_PER_DAY = 80             # 配额开启时生效：全天总条数
MAX_PUSH_PER_30MIN = 15           # 配额开启时生效：任意 30 分钟条数
OPEN_EXEMPT_SECONDS = 300        # 开盘(每段交易时段开始)后前 5 分钟不占 30 分钟滚动配额
TOP_N = 2                         # 每轮推送上限（保留；其余候选只记录不推）
BUFFER_MINUTES = 3                # 1 分钟窗口 + 2 分钟冗余；2s 桶下约 92 个样本/票，控内存
SESSIONS = ((dtime(9, 31), dtime(12, 0)), (dtime(13, 0), dtime(16, 0)))
POLL_SECONDS = 2.0  # 轮询 2s（2026-12-25 由 3s 下调；新浪 rt_hk 实测单轮 0.8~1.4s）
SHADOW_WINDOW_SECONDS = fast_rise_shadow.SHADOW_WINDOW_SECONDS  # 36 秒窗口影子监控（只记录不推送）
SHADOW_MIN_RISE = fast_rise_shadow.SHADOW_MIN_RISE  # 影子口径个股涨幅门槛 1.2%（实盘已下调到 1.0%）
_SHADOW_STATE_NAME = "fast_rise_state_shadow36.json"

_STATE_REL = "hk_cache/fast_rise_state.json"
_MAX_EVENTS = 60
CLOSE_FLUSH_FROM = dtime(15, 59, 30)   # 该时刻起每轮补记 close 结果并清空观测队列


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
    2026-12-28 起 `PUSH_QUOTA_ENABLED=False`，该配额与全部推送配额都已关闭。
    """
    t = now.time()
    for start, end in SESSIONS:
        if start <= t <= end:
            start_min = start.hour * 60 + start.minute
            elapsed = (now.hour * 60 + now.minute - start_min) * 60 + now.second
            return elapsed < OPEN_EXEMPT_SECONDS
    return False


class HkFastRiseMonitor:
    """带 2 秒桶价格缓冲的港股速涨监控器（纯逻辑，不触网，便于单测）。

    `window_seconds` 默认取模块常量 WINDOW_SECONDS=60（实盘）；影子监控传入 50，
    并且 `shadow=True` 时事件额外带 `window_seconds` / `window_ret_ref`（60 秒对照）。
    """

    def __init__(self, state_path=None, *, window_seconds: int | None = None,
                 shadow: bool = False, min_rise: float | None = None) -> None:
        self._state_path_override = state_path
        self.window_seconds = int(window_seconds or WINDOW_SECONDS)
        self.shadow = bool(shadow)
        # 观察/记录门槛：实盘 1.0%（OBSERVE_MIN_RISE）；影子 36 秒口径传 1.2%
        self.min_rise = float(min_rise) if min_rise is not None else OBSERVE_MIN_RISE
        # 交易层门槛（events/面板/执行桥）：实盘固定 2.0%（MIN_RISE）；
        # 影子实例沿用自身阈值（只写 JSONL，不接桥、不上面板）
        self.trade_min_rise = self.min_rise if self.shadow else MIN_RISE
        self._lock = threading.Lock()
        self._buf: dict[str, deque[tuple[int, float, float]]] = {}
        self._buf_day: str | None = None
        self._session_key: str = ""
        self._ready_at: float = 0.0
        self._polled: int = 0
        self._updated_at: str = ""
        self._error: str | None = None
        self._running: bool = False
        self._last_poll_ts: float = 0.0
        self._record_last: dict[str, int] = {}
        self._pending_records: list[dict] = []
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
            self._pending_records = []
            if key != self._session_key or self._buf_day != now.date().isoformat():
                self._buf.clear()
                self._record_last.clear()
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
            # 与涨幅同一窗口的成交额增量 (落库分析「窗口成交额/总市值」用)
            wamt = self._window_amounts(snap, now)
            if not self._ready_at:
                self._ready_at = now.timestamp()
            # 影子监控额外算一份 60 秒实盘窗口作对照（同一时刻同一份价格）
            ref_ret = (
                self._window_returns(snap, now, window_seconds=WINDOW_SECONDS)
                if self.shadow else None
            )

            cand: list[dict] = []
            for sym, price, pct, amount, name in snap:
                ret = retw.get(sym)
                if ret is None or ret < self.min_rise:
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
                w_amt = wamt.get(sym)
                cand.append({
                    "symbol": sym, "name": name, "price": price,
                    "change_pct": pct, "amount": amount,
                    "amount_rank": fast_rise_rank.rank_of(asc_amounts, amount),
                    "window_ret": ret,
                    "window_ret_ref": (ref_ret or {}).get(sym) if self.shadow else None,
                    "mkt_cap": cap if cap > 0 else None,
                    "window_amount": round(w_amt, 2) if w_amt is not None else None,
                    "amount_to_cap": round(w_amt / cap, 8) if (w_amt is not None and cap > 0) else None,
                })
            if not cand:
                return []
            cand.sort(key=lambda x: x["window_ret"], reverse=True)
            records = self._build_records(cand, now)
            self._pending_records = records
            return self._emit(cand, now, records=records)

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
                "min_rise_pct": round(self.trade_min_rise * 100, 1),
                "observe_min_rise_pct": round(self.min_rise * 100, 1),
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
        for sym, price, _pct, amt, _name in snap:
            dq = self._buf.get(sym)
            if dq is None:
                dq = self._buf[sym] = deque(maxlen=maxlen)
            while dq and dq[0][0] < cutoff:
                dq.popleft()
            val = (bucket, price, float(amt or 0.0))
            if dq and dq[-1][0] == bucket:
                dq[-1] = val
            else:
                dq.append(val)

    def _window_returns(self, snap: list[tuple[str, float, float, float, str]],
                        now: datetime, *, window_seconds: int | None = None) -> dict[str, float] | None:
        window = int(window_seconds or self.window_seconds)
        now_ts = int(now.timestamp())
        target = now_ts - window
        need = max(1, int(window * WINDOW_FILL_RATIO))
        out: dict[str, float] = {}
        for sym, _price, _pct, _amt, _name in snap:
            dq = self._buf.get(sym)
            if not dq or len(dq) < 2:
                continue
            base = None
            for ts, px, _amt in dq:
                if ts <= target:
                    base = px
                else:
                    break
            if base is None:
                oldest_ts, oldest_px, _oldest_amt = dq[0]
                if now_ts - oldest_ts < need:
                    continue
                base = oldest_px
            if not base or base <= 0:
                continue
            out[sym] = float(dq[-1][1]) / float(base) - 1.0
        return out or None

    def _window_amounts(self, snap: list[tuple[str, float, float, float, str]],
                        now: datetime, *, window_seconds: int | None = None) -> dict[str, float]:
        """窗口内成交额 = 现累计成交额 - 窗口起点桶累计成交额（与涨幅同窗口）。"""
        window = int(window_seconds or self.window_seconds)
        now_ts = int(now.timestamp())
        target = now_ts - window
        need = max(1, int(window * WINDOW_FILL_RATIO))
        out: dict[str, float] = {}
        for sym, _price, _pct, _amt, _name in snap:
            dq = self._buf.get(sym)
            if not dq or len(dq) < 2:
                continue
            base_amt = None
            for ts, _px, amt in dq:
                if ts <= target:
                    base_amt = amt
                else:
                    break
            if base_amt is None:
                oldest_ts, _oldest_px, oldest_amt = dq[0]
                if now_ts - oldest_ts < need:
                    continue
                base_amt = oldest_amt
            delta = float(dq[-1][2] or 0.0) - float(base_amt or 0.0)
            if delta > 0:
                out[sym] = delta
        return out

    # ── 全量记录（不占推送配额，用于 1 分钟 1% 样本库）──────────
    def pop_records(self) -> list[dict]:
        """取走本轮全量候选记录（主监控每条 ≥1% 的票至多每分钟一条）。"""
        with self._lock:
            out = self._pending_records
            self._pending_records = []
            return out

    def _make_event(self, row: dict, now: datetime, seq: int, *,
                    layer: str = "trade") -> dict:
        day_pct = float(row["change_pct"])
        tags: list[str] = []
        if float(row["amount"]) >= TAG_BIG_AMOUNT:
            tags.append("大票")
        return {
            "layer": layer,
            "ts": int(now.timestamp()) * 1000 + seq,
            "time": now.strftime("%H:%M:%S"),
            "symbol": row["symbol"],
            "name": row["name"],
            "price": round(float(row["price"]), 3),
            "window_ret": round(float(row["window_ret"]), 4),
            "change_pct": round(day_pct, 2),
            "amount": round(float(row["amount"]), 0),
            "amount_rank": int(row.get("amount_rank") or 0),
            "day_kind": "强势延续" if day_pct >= DAY_UP else "超跌反弹",
            "tags": tags,
            "window_minutes": WINDOW_MINUTES,
            "window_seconds": self.window_seconds,
            "mkt_cap": row.get("mkt_cap"),
            "window_amount": row.get("window_amount"),
            "amount_to_cap": row.get("amount_to_cap"),
        }

    def _build_records(self, cand: list[dict], now: datetime) -> list[dict]:
        """把本轮全部候选（观察层 ≥1% + 交易层 ≥2%）转成待入库事件。

        同一票同一层 60s 内只记一条（避免 2s 轮询刷屏）；观察层与交易层分别计时，
        这样一只票从 1% 冲到 2% 时一定会补一条 layer=trade 的记录，便于回测分层。
        """
        if self.shadow:
            return []
        now_ts = int(now.timestamp())
        out: list[dict] = []
        for idx, row in enumerate(cand):
            sym = row["symbol"]
            layer = "trade" if float(row["window_ret"]) >= self.trade_min_rise else "observe"
            key = f"{layer}:{sym}"
            last = self._record_last.get(key)
            if last is not None and now_ts - last < RECORD_COOLDOWN_SECONDS:
                continue
            self._record_last[key] = now_ts
            out.append(self._make_event(row, now, idx, layer=layer))
        return out

    # ── 推送/去重 ──────────────────────────────────────────
    def _emit(self, cand: list[dict], now: datetime,
              records: list[dict] | None = None) -> list[dict]:
        day = now.date().isoformat()
        state = self._load_state(day)
        now_ts = int(now.timestamp())
        recent = [t for t in (state.get("times") or []) if now_ts - int(t) < 1800]
        state["times"] = recent
        if PUSH_QUOTA_ENABLED and state["count"] >= MAX_PUSH_PER_DAY:
            return []
        # 开盘 5 分钟内推送不写入 times → 不占 30 分钟滚动配额（配额总开关关闭时该判断仅影响 times 记录）
        exempt = in_open_exempt(now)
        if PUSH_QUOTA_ENABLED and not exempt and len(recent) >= MAX_PUSH_PER_30MIN:
            return []
        events: list[dict] = []
        record_map = {e["symbol"]: e for e in (records or [])}
        for row in cand:
            # 只有达到交易层（实盘 ≥2%）的候选才进 events（面板/执行桥）；
            # 观察层（1%~2%）只在上面的 records 里入库，不展示不推送。
            # cand 按 window_ret 降序，低于交易门槛的后面全是观察层，直接停。
            if float(row["window_ret"]) < self.trade_min_rise:
                break
            # 每轮推送仍只取涨幅前 TOP_N（保留）；数量配额（全天/30分钟/单票次数）已取消，
            # 其余候选照常走全量记录入库（records），不推但可统计
            if len(events) >= TOP_N:
                break
            if PUSH_QUOTA_ENABLED and state["count"] >= MAX_PUSH_PER_DAY:
                break
            if PUSH_QUOTA_ENABLED and not exempt and len(recent) + len(events) >= MAX_PUSH_PER_30MIN:
                break
            sym = row["symbol"]
            rec = state["symbols"].get(sym)
            if PUSH_QUOTA_ENABLED and rec and int(rec.get("n") or 0) >= MAX_PUSH_PER_SYMBOL:
                continue
            if rec:
                gap = now_ts - int(rec.get("last_ts") or 0)
                if gap < REFRESH_SECONDS:
                    continue
                grew = row["window_ret"] >= float(rec.get("last_ret") or 0) + REPUSH_DELTA
                if not grew and gap < REPUSH_INTERVAL:
                    continue

            event = record_map.get(sym)
            if event is None:
                event = self._make_event(row, now, len(events), layer="trade")
            if self.shadow:
                # 影子事件: 标明窗口长度/阈值, 并带上同一时刻 60 秒实盘窗口的涨幅作对照
                event["window_seconds"] = self.window_seconds
                event["min_rise"] = self.min_rise
                ref = row.get("window_ret_ref")
                if ref is not None:
                    event["window_ret_ref"] = round(float(ref), 4)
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
            tag = f"[港股速涨影子{self.window_seconds}s]" if self.shadow else "[港股速涨]"
            logger.info(
                "%s %s 命中 %s",
                tag, day, [(e["symbol"], e["window_ret"]) for e in events],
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
        state = {
            "date": day,
            "symbols": dict(raw.get("symbols") or {}),
            "count": int(raw.get("count") or 0),
            "times": list(raw.get("times") or []),
            "events": list(raw.get("events") or []),
        }
        if not self.shadow:
            state = self._migrate_state(state)
        return state

    def _migrate_state(self, state: dict[str, Any]) -> dict[str, Any]:
        """清理旧口径落盘的观察层事件（1%~2%）：它们不应在面板展示、也不应被执行桥消费。

        2026-12-29 之前实盘 events 混入了 1% 观察事件；读取时过滤并立即写回状态文件，
        同时清空 symbols 去重表（无法区分哪些是观察票，避免挡住后续真正的交易层信号）。
        """
        events = state.get("events") or []
        has_legacy = any(
            isinstance(e, dict)
            and float(e.get("window_ret") or 0.0) < self.trade_min_rise
            for e in events
        )
        changed = False
        if has_legacy:
            kept = [
                e for e in events
                if isinstance(e, dict)
                and float(e.get("window_ret") or 0.0) >= self.trade_min_rise
            ]
            state["events"] = kept
            state["symbols"] = {}
            state["count"] = len(kept)
            changed = True
        for e in state.get("events") or []:
            if isinstance(e, dict) and not e.get("layer"):
                e["layer"] = "trade"   # 旧事件均为交易层 (旧口径只推 >=2%)
                changed = True
        if changed:
            try:
                self._save_state(state)
            except Exception:  # noqa: BLE001 - 迁移写回失败不影响读取
                pass
        return state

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
_UNIVERSE_TTL_S = 30.0
_universe_lock = threading.Lock()
_universe_cache: dict[str, Any] = {"ts": 0.0, "rows": []}


def _universe_rows() -> list[dict]:
    """全市场标的列表/市值快照。

    30s 本地缓存: 名单(及 f20 市值)变化很慢, 但 hk_market._all_market_rows() 在
    东财失败时会走新浪全量 + 磁盘兜底, 单次可拖到 3s+; 每轮报价都同步等它会把
    2s 轮询节奏拖垮。失败时沿用上一份名单, 只有完全没有历史时才抛出。
    """
    now = time.time()
    with _universe_lock:
        rows = _universe_cache.get("rows") or []
        ts = float(_universe_cache.get("ts") or 0.0)
    if rows and now - ts < _UNIVERSE_TTL_S:
        return rows
    try:
        fresh = hk_market._all_market_rows()
    except Exception:
        if rows:
            logger.debug("[港股速涨] 全市场列表刷新失败, 沿用上一份名单 (%d 只)", len(rows))
            return rows
        raise
    with _universe_lock:
        _universe_cache["rows"] = fresh
        _universe_cache["ts"] = now
    return fresh


def _fetch_quotes() -> list[dict]:
    """全市场港股报价: 标的列表复用 hk_market 快照 (带本地 30s 缓存), 价格用新浪 rt_hk 实时报价
    (腾讯 qt.gtimg.cn 的港股报价实测滞后 ~15 分钟, 只能作兜底)。"""
    rows = _universe_rows()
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

# ── 36 秒窗口影子监控（只记录不推送, 见 services/fast_rise_shadow.py） ──
_shadow_monitor: HkFastRiseMonitor | None = None
_shadow_tracker: fast_rise_shadow.ShadowTracker | None = None

# ── 实盘信号前向结果记录（+5/+10/+30 分钟 + 收盘，只写 signal_outcomes/*.jsonl） ──
_outcome_tracker: fast_rise_shadow.ShadowTracker | None = None


def _get_outcome_tracker() -> fast_rise_shadow.ShadowTracker | None:
    global _outcome_tracker
    if _outcome_tracker is not None:
        return _outcome_tracker
    try:
        from app.config import settings

        data_dir = settings.data_dir
    except Exception:  # noqa: BLE001 - 无配置环境(测试)不记录
        return None
    _outcome_tracker = fast_rise_shadow.signal_tracker(
        data_dir, "hk",
        horizons=fast_rise_shadow.MAIN_OUTCOME_HORIZONS,
        include_close=True,
    )
    return _outcome_tracker


def _run_outcomes(events: list[dict], rows: list[dict], now: datetime) -> None:
    """记录实盘信号并喂最新价补记 +5/+10/+30 分钟与收盘结果；异常由调用方兜底。"""
    tracker = _get_outcome_tracker()
    if tracker is None:
        return
    for ev in events:
        tracker.record_signal(ev, now)
    prices: dict[str, float] = {}
    for r in rows:
        try:
            prices[str(r.get("symbol") or "")] = float(r.get("price") or 0.0)
        except (TypeError, ValueError):
            continue
    tracker.observe(prices, now)
    if now.time() >= CLOSE_FLUSH_FROM:
        tracker.finalize_close(prices, now)


# ── 全量记录入库缓冲（每 15 秒或满 200 条批量写 MySQL，避免 2s 轮询频繁建连）──
_record_buf: list[dict] = []
_record_buf_day: str = ""
_record_buf_at: float = 0.0
_RECORD_FLUSH_SECONDS = 15.0
_RECORD_FLUSH_MAX = 200
_RECORD_BUF_CAP = 5000


def _flush_records(force: bool = False) -> bool:
    """把缓冲的全量记录写入 stock.fast_rise_event；失败时保留（最多 5000 条）下次重试。"""
    global _record_buf, _record_buf_at
    if not _record_buf:
        _record_buf_at = time.time()
        return True
    if (not force and len(_record_buf) < _RECORD_FLUSH_MAX
            and time.time() - _record_buf_at < _RECORD_FLUSH_SECONDS):
        return True
    batch = _record_buf
    try:
        ok = fast_rise_store.save_events("hk", _record_buf_day, batch, currency="HKD")
    except Exception as exc:  # noqa: BLE001
        logger.debug("[港股速涨] 全量记录入库异常: %s", exc)
        ok = False
    if ok:
        _record_buf = []
        _record_buf_at = time.time()
        return True
    if len(batch) > _RECORD_BUF_CAP:
        _record_buf = batch[-_RECORD_BUF_CAP:]
    _record_buf_at = time.time()
    return False


def _queue_records(records: list[dict], now: datetime) -> None:
    """把本轮全量记录加入入库缓冲；跨日先落旧日，满足阈值立即 flush。"""
    global _record_buf, _record_buf_day
    if not records:
        return
    day = now.date().isoformat()
    if _record_buf and _record_buf_day != day:
        _flush_records(force=True)
    _record_buf_day = day
    _record_buf.extend(records)
    _flush_records()


def _shadow_pair() -> tuple[HkFastRiseMonitor | None, fast_rise_shadow.ShadowTracker | None]:
    """懒建影子监控器 + 结果追踪器（独立状态文件, 不污染实盘）。"""
    global _shadow_monitor, _shadow_tracker
    if _shadow_monitor is not None:
        return _shadow_monitor, _shadow_tracker
    try:
        from app.config import settings

        data_dir = settings.data_dir
        base_state = data_dir / _STATE_REL
    except Exception:  # noqa: BLE001 - 无配置环境(测试)不跑影子
        return None, None
    if not base_state.parent.exists():
        base_state.parent.mkdir(parents=True, exist_ok=True)
    _shadow_monitor = HkFastRiseMonitor(
        state_path=base_state.with_name(_SHADOW_STATE_NAME),
        window_seconds=SHADOW_WINDOW_SECONDS,
        shadow=True,
        min_rise=SHADOW_MIN_RISE,
    )
    _shadow_tracker = fast_rise_shadow.ShadowTracker(
        data_dir, "hk", window_seconds=SHADOW_WINDOW_SECONDS,
    )
    return _shadow_monitor, _shadow_tracker


def _run_shadow(rows: list[dict], now: datetime) -> list[dict]:
    """并行评估 36 秒窗口: 只写 data/shadow/*.jsonl, 不进告警链路。"""
    monitor, tracker = _shadow_pair()
    if monitor is None or tracker is None:
        return []
    events = monitor.evaluate(rows, now=now)
    for ev in events:
        tracker.record_signal(ev, now)
    prices: dict[str, float] = {}
    for r in rows:
        try:
            prices[str(r.get("symbol") or "")] = float(r.get("price") or 0.0)
        except (TypeError, ValueError):
            continue
    tracker.observe(prices, now)
    return events


def _shadow_status() -> dict[str, Any]:
    monitor = _shadow_monitor
    if monitor is None:
        return {"enabled": False}
    st = monitor.status()
    return {
        "enabled": True,
        "window_seconds": SHADOW_WINDOW_SECONDS,
        "min_rise_pct": st.get("min_rise_pct"),
        "count": st.get("count"),
        "events": st.get("events"),
        "updated_at": st.get("updated_at"),
    }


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
                records = monitor.pop_records()
                # 全部 ≥1% 候选（不只推送的 Top2）都写入缓冲，批量落库 MySQL；
                # 推送事件若因同一票 60s 记录冷却未进 records，不重复补写（避免同票刷行）
                if records:
                    try:
                        _queue_records(records, now)
                    except Exception as exc:  # noqa: BLE001 - 入库失败不能影响监控
                        logger.debug("[港股速涨] 记录入缓冲异常: %s", exc)
                else:
                    try:
                        _flush_records()
                    except Exception as exc:  # noqa: BLE001
                        logger.debug("[港股速涨] 缓冲落库异常: %s", exc)
                try:
                    _run_outcomes(records, rows, now)
                except Exception as exc:  # noqa: BLE001 - 结果记录异常不影响实盘
                    logger.debug("[港股速涨] 结果记录异常: %s", exc)
                try:
                    _run_shadow(rows, now)
                except Exception as exc:  # noqa: BLE001 - 影子异常绝不能影响实盘
                    logger.debug("[港股速涨] 影子36s异常: %s", exc)
        except Exception as exc:  # noqa: BLE001 - 采集线程绝不能退出
            logger.debug("[港股速涨] 循环异常: %s", exc)
        time.sleep(max(0.1, POLL_SECONDS - (time.time() - started)))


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
    # 影子 36 秒监控提前建好，status 里 shadow 开机即 enabled
    try:
        _shadow_pair()
    except Exception as exc:  # noqa: BLE001
        logger.debug("[港股速涨] 影子监控初始化失败: %s", exc)
    try:
        _get_outcome_tracker()
    except Exception as exc:  # noqa: BLE001
        logger.debug("[港股速涨] 结果记录初始化失败: %s", exc)
    threading.Thread(target=_loop, args=(monitor,), name="hk-fast-rise", daemon=True).start()


def status() -> dict[str, Any]:
    """给 /api/hk/fast_rise 的快照: 当日触发记录 (最新在前) + 监控状态。"""
    out = get_monitor().status()
    out["running"] = bool(_started or out.get("running"))
    out["shadow"] = _shadow_status()
    return out
