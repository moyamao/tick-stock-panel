"""速涨「36 秒窗口」影子监控：与实盘 60 秒口径并行评估，只落盘不推送。

为什么做影子而不是直接改窗口（2026-12-25）：
- 实盘窗口是 `WINDOW_SECONDS = 60`，阈值 2%、板块中位数 0.18% 等全套参数都是按
  60 秒标定的；直接缩窗口，波动幅度会按 √(窗口比) 衰减，信号会明显变少、密度不可控；
- 归档里只有 1 分钟 K 线，没有 3~10 秒快照历史，无法离线回放短窗口；
- 桶宽当天已降到 2~3 秒（港股 2s / 美股 3s / A 股 3s），窗口边界精度足够用其实时
  算一份短窗口判定，与实盘 60 秒并行跑 3~5 个交易日，用真实数据对比：
  信号数量、触发时点提前量、以及与实盘信号的重合关系。

口径约定（保证可比）：
- 影子是**同一市场监控类的第二个实例**：同一份行情快照、同一套过滤/配额
  （单票 5 次、全天/30 分钟滚动限流、刷新间隔、板块中位数等全都照旧），只有
  `window_seconds` 换成 36、个股涨幅门槛 `min_rise` 换成 1.2%（`SHADOW_MIN_RISE`，
  2026-12-25 先 50 秒/1.6% 再调到 36 秒/1.2%，实盘 60 秒/2.0% 口径不变），去重状态写
  `<market>_cache/fast_rise_state_shadow36.json`（独立文件，不污染实盘状态）；
- 影子事件不返回给告警链路、不入 stock.fast_rise_event、不推送、不写 SSE；
- 事件逐行追加到 `data/shadow/fast_rise_36s_<market>_<date>.jsonl`：
    - `type=signal`：影子信号本身（含 `window_ret` 与同轮同价算出的 60 秒窗口
      `window_ret_ref`，用来直接看「提前量 / 差距」）；
    - `type=outcome`：信号后 +5 分钟 / +30 分钟（按 wall-clock，用实时报价观测）
      补记收益、期间最大浮盈 `max_up` 与最大浮亏 `max_dd`；
    进程重启会丢失未成熟的 outcome（signal 行仍在文件里，可用分钟线离线补）；
    临近收盘的信号其 30 分钟 horizon 落在盘后，不会补记（不跨日补）。

实盘信号复用同一追踪器补记前向结果：A 股 60 秒 / 2.0%；港股、美股 60 秒分两层
（2026-12-29 起：观察层 1% 只记录不展示/不推送，交易层 2% 才进面板与执行桥），
两层都写 signal_outcomes 并以 `layer` 字段区分。`signal_tracker()` 写到
`data/signal_outcomes/fast_rise_60s_<market>_<date>.jsonl`
（`subdir=signal_outcomes`、`label=速涨信号`），与 shadow/ 目录完全隔离，
只写落盘、不进告警链路；港美股实盘信号记 +5 / +10 / +30 分钟，并在收盘前
（`finalize_close`）补记 horizon=close 的结果，这样 MySQL 里的实盘事件字段
也能直接关联各档前向收益做分层统计。
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

SHADOW_WINDOW_SECONDS = 36          # 影子窗口长度（2026-12-25 由 50 秒下调到 36 秒）
SHADOW_MIN_RISE = 0.012             # 影子口径的个股涨幅门槛（2026-12-25 由 1.6% 下调到 1.2%，
                                    # 用来抵消窗口缩短带来的波动衰减；A股实盘仍 2.0%，港美股已 1.0%）
OUTCOME_HORIZONS = (300, 1800)      # 影子/默认观测时点：+5 分钟、+30 分钟（秒）
# 实盘 60 秒信号的观测时点：+5 / +10 / +30 分钟；并额外在收盘时补记 close 结果
MAIN_OUTCOME_HORIZONS = (300, 600, 1800)
CLOSE_HORIZON = "close"
_SHADOW_SUBDIR = "shadow"
# 实盘(60s)信号的同款前向结果记录：独立目录、独立文件，只写 JSONL，不参与推送/入库
MAIN_OUTCOME_SUBDIR = "signal_outcomes"

# 事件里这些字段不进 JSONL（告警链路专用 / 会被覆盖）
_SKIP_EVENT_KEYS = {
    "type", "source", "rule_id", "rule_name", "signals", "severity",
    "message", "ts", "window_minutes",
}


def shadow_log_path(base_dir: Path, market: str, day: str,
                    window_seconds: int = SHADOW_WINDOW_SECONDS, *,
                    subdir: str = _SHADOW_SUBDIR) -> Path:
    """结果 JSONL 路径：<data_dir>/<subdir>/fast_rise_<window>s_<market>_<date>.jsonl"""
    return (
        Path(base_dir) / subdir
        / f"fast_rise_{int(window_seconds)}s_{market}_{day}.jsonl"
    )


def read_records(base_dir: Path, market: str, day: str,
                 window_seconds: int = SHADOW_WINDOW_SECONDS, *,
                 subdir: str = _SHADOW_SUBDIR) -> list[dict[str, Any]]:
    """读回某日结果 JSONL（解析失败的行跳过）。"""
    path = shadow_log_path(base_dir, market, day, window_seconds, subdir=subdir)
    out: list[dict[str, Any]] = []
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return out
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict):
            out.append(row)
    return out


class ShadowTracker:
    """记录影子信号，并在 +5/+30 分钟用实时报价补记结果（只写 JSONL）。"""

    def __init__(self, base_dir: Path, market: str, *,
                 window_seconds: int = SHADOW_WINDOW_SECONDS,
                 horizons: tuple[int, ...] = OUTCOME_HORIZONS,
                 subdir: str = _SHADOW_SUBDIR,
                 label: str = "速涨影子",
                 include_close: bool = False) -> None:
        self.base_dir = Path(base_dir)
        self.market = str(market)
        self.window_seconds = int(window_seconds)
        self.horizons = tuple(int(h) for h in horizons)
        self.subdir = subdir
        self.label = label
        self.include_close = bool(include_close)
        self._lock = threading.Lock()
        self._day = ""
        self._pending: list[dict[str, Any]] = []

    # ── 对外入口 ───────────────────────────────────────────
    def record_signal(self, event: dict[str, Any], now: datetime) -> None:
        """记一条影子信号：落 signal 行 + 加入 outcome 观测队列。"""
        day = now.date().isoformat()
        row: dict[str, Any] = {
            "type": "signal",
            "market": self.market,
            "date": day,
            "ts": int(round(now.timestamp() * 1000)),
            "time": now.strftime("%H:%M:%S"),
            "window_seconds": self.window_seconds,
        }
        for key, value in event.items():
            if key not in _SKIP_EVENT_KEYS:
                row[key] = value
        try:
            entry_price = float(event.get("price") or 0.0)
        except (TypeError, ValueError):
            entry_price = 0.0
        with self._lock:
            self._roll(day)
            if entry_price > 0:
                self._pending.append({
                    "symbol": str(event.get("symbol") or ""),
                    "entry_ts": now.timestamp(),
                    "entry_time": row["time"],
                    "entry_price": entry_price,
                    "window_ret": event.get("window_ret"),
                    "window_ret_ref": event.get("window_ret_ref"),
                    "max_up": 0.0,
                    "min_ret": 0.0,
                    "last_price": entry_price,
                    "done": set(),
                    "close_done": False,
                })
            self._append(day, row)
        ref = event.get("window_ret_ref")
        logger.info(
            "[%s%ds][%s] %s %s price=%.3f %ds窗口 %+.2f%%（60s 窗口 %s）",
            self.label, self.window_seconds, self.market, row.get("symbol"), row.get("name") or "",
            float(row.get("price") or 0.0), self.window_seconds,
            float(row.get("window_ret") or 0.0) * 100.0,
            f"{float(ref) * 100:+.2f}%" if ref is not None else "n/a",
        )

    def _outcome_row(self, ent: dict[str, Any], horizon: Any, px: float,
                     ts: float, now: datetime, day: str, ret: float) -> dict[str, Any]:
        return {
            "type": "outcome",
            "market": self.market,
            "date": day,
            "ts": int(round(ts * 1000)),
            "time": now.strftime("%H:%M:%S"),
            "window_seconds": self.window_seconds,
            "symbol": ent["symbol"],
            "signal_time": ent["entry_time"],
            "horizon": horizon,
            "entry_price": round(ent["entry_price"], 4),
            "price": round(float(px), 4),
            "ret": round(ret, 4),
            "max_up": round(ent["max_up"], 4),
            "max_dd": round(ent["min_ret"], 4),
            "window_ret": ent["window_ret"],
            "window_ret_ref": ent["window_ret_ref"],
        }

    def observe(self, prices: dict[str, float], now: datetime) -> None:
        """每轮喂最新价：更新观测中信号的最大浮盈/浮亏，到点补记 outcome 行。"""
        if not prices:
            return
        ts = now.timestamp()
        day = now.date().isoformat()
        pending_rows: list[dict[str, Any]] = []
        with self._lock:
            self._roll(day)
            if not self._pending:
                return
            keep: list[dict[str, Any]] = []
            for ent in self._pending:
                px = prices.get(ent["symbol"])
                if px and px > 0:
                    ent["last_price"] = float(px)
                    ret = float(px) / ent["entry_price"] - 1.0
                    if ret > ent["max_up"]:
                        ent["max_up"] = ret
                    if ret < ent["min_ret"]:
                        ent["min_ret"] = ret
                    for h in self.horizons:
                        if h in ent["done"] or ts - ent["entry_ts"] < h:
                            continue
                        ent["done"].add(h)
                        pending_rows.append(self._outcome_row(ent, h, px, ts, now, day, ret))
                if (len(ent["done"]) < len(self.horizons)
                        or (self.include_close and not ent["close_done"])):
                    keep.append(ent)
            self._pending = keep
            for row in pending_rows:
                self._append(day, row)

    def finalize_close(self, prices: dict[str, float], now: datetime) -> int:
        """收盘时给所有尚未补记的观测中信号写一条 horizon="close" 结果并清空队列。

        用最后一次已知报价（`last_price`）兜底，缺报价的标的按入场价记 0。
        返回写入的 close 结果条数。
        """
        ts = now.timestamp()
        day = now.date().isoformat()
        rows: list[dict[str, Any]] = []
        with self._lock:
            self._roll(day)
            if not self._pending:
                return 0
            for ent in self._pending:
                if ent["close_done"]:
                    continue
                px = prices.get(ent["symbol"]) or ent.get("last_price") or ent["entry_price"]
                px = float(px)
                if px > 0:
                    ent["last_price"] = px
                ret = px / ent["entry_price"] - 1.0
                if ret > ent["max_up"]:
                    ent["max_up"] = ret
                if ret < ent["min_ret"]:
                    ent["min_ret"] = ret
                ent["close_done"] = True
                rows.append(self._outcome_row(ent, CLOSE_HORIZON, px, ts, now, day, ret))
            self._pending.clear()
            for row in rows:
                self._append(day, row)
        return len(rows)

    # ── 内部 ───────────────────────────────────────────────
    def _roll(self, day: str) -> None:
        """跨日清空未成熟观测（不跨日补 outcome）。"""
        if day != self._day:
            self._pending.clear()
            self._day = day

    def _append(self, day: str, row: dict[str, Any]) -> None:
        path = shadow_log_path(self.base_dir, self.market, day, self.window_seconds,
                               subdir=self.subdir)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        except OSError as exc:
            logger.warning("[%s%ds] 落盘失败: %s", self.label, self.window_seconds, exc)


def signal_tracker(base_dir: Path, market: str, *, window_seconds: int = 60,
                   horizons: tuple[int, ...] | None = None,
                   include_close: bool = False) -> ShadowTracker:
    """实盘信号的前向结果记录器（只写 data/signal_outcomes/，与影子隔离）。"""
    return ShadowTracker(
        base_dir, market, window_seconds=window_seconds,
        horizons=tuple(horizons or OUTCOME_HORIZONS),
        subdir=MAIN_OUTCOME_SUBDIR, label="速涨信号",
        include_close=include_close,
    )
