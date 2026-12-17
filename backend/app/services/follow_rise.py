"""领涨概念「跟涨策略」监控（早盘 + 尾盘双时段）。

判据（用户口径）：
    早盘 10:00 之前 / 尾盘 14:30–15:00，某个领涨概念内部出现 >=2 只涨幅 >6% 的强势股，
    则在该概念内部找涨幅 <4%、且历史比较活跃的票，推 Top2 到监控中心。
    两个时段各自独立去重，尾盘能看到自己的 Top2（不被早盘已推过的票吃掉）。
    注：原口径为「涨停≥2」，2026-12-03 按用户要求改为「涨幅>6%≥2」（更宽的强势信号）。

实现要点：
    - 概念成员来自 ext_gn_ths.所属概念（同花顺概念），按分号拆分；
    - 领涨概念内「强势股」= 当日涨幅 >6%（ST 股涨幅上限 5%，天然被排除）；
      原涨停口径（consecutive_limit_ups）只保留作历史活跃度参考，不再做触发条件；
    - 「领涨」= 概念等权涨幅 >= 1% 且成员数 >=5、覆盖率 >=80%；
    - 「历史活跃」= 近 20 日成交额中位数 + 近 20 日换手中位数在【当前候选池内】的
      横截面分位，加近 300 日涨停天数（封顶 6 次），加权成 0–1 分；软门槛 score>=0.20；
      分位是候选池内相对排名，不是个股自身时间序列的历史分位；
    - 每个时段每只票最多推一次，每个时段最多 6 条，避免每轮行情轮询重复刷屏；
    - 只在 09:30–10:00（早盘）与 14:30–15:00（尾盘）评估，其余时段静默。

本模块不直接写告警文件：返回标准 rule event 列表，由 quote_service 沿既有
告警链路落盘 + SSE 广播 + 系统通知/扩展格式化，口径与监控规则完全一致。
"""
from __future__ import annotations

import json
import logging
import math
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)

# ── 判据参数（改这里就能调策略口径） ──────────────────────
# 两个独立观察窗口；时段之间各自去重，尾盘可重推早盘已推过的票（口径=观察，非交易）
AM_START, AM_END = time(9, 30), time(10, 0)
PM_START, PM_END = time(14, 30), time(15, 0)
SCAN_START, SCAN_END = AM_START, AM_END  # 兼容旧引用（回测/文档）
MIN_LIMIT_UPS = 2                 # 概念内「涨幅>6%」强势股家数门槛（原涨停家数）
STRONG_PCT = 0.06                 # 强势股涨幅门槛：>6%
MIN_SECTOR_PCT = 0.01             # 概念等权涨幅 >= +1%
MIN_SECTOR_MEMBERS = 5            # 概念成员少于 5 只不参与
MIN_SECTOR_COVERAGE = 0.80        # 当日有行情的成员占比
MAX_CANDIDATE_PCT = 0.04          # 候选涨幅 < 4%
MIN_CANDIDATE_PCT = -0.005        # 允许微跌 0.5%，避免只挑已经涨起来的
MIN_CANDIDATE_AMOUNT = 2e7        # 当日成交额 >= 2000 万，滤掉流动性差的票
TOP_N = 2                         # 每个领涨概念推 2 只
MAX_ALERTS_PER_SESSION = 6        # 每时段上限，防刷屏（早/尾各 6 条）
ACTIVE_MIN_SCORE = 0.20           # 活跃度软门槛（替代原「涨停>=1 或 成交额分位>=60%」硬门槛）
LIMIT_LOOKBACK_DAYS = 300         # 涨停统计窗口（原 60 日）；放宽到 300 日覆盖中期活跃票
# 活跃度权重：放宽后更看重量能与换手，降低对「近期必须涨停过」的依赖
W_AMOUNT = 0.40
W_TURNOVER = 0.35
W_LIMIT_DAYS = 0.25
# 300 日窗口下涨停次数中位数 2、P75=5、P90=12；封顶 6 让满分比例约 20-25%，保留区分度
LIMIT_DAYS_CAP = 6

_CONCEPT_SPLIT = re.compile(r"[;；]")
_STATE_NAME = "follow_rise_state.json"
SESSION_LABEL = {"am": "早盘", "pm": "尾盘"}


def _session_of(t: time) -> str | None:
    """按当前时刻返回所属窗口：早盘 am / 尾盘 pm / 窗口外 None。"""
    if AM_START <= t <= AM_END:
        return "am"
    if PM_START <= t <= PM_END:
        return "pm"
    return None


@dataclass
class _ConceptCache:
    signature: tuple[int, int] | None = None
    members: dict[str, set[str]] | None = None


@dataclass
class _ActivityCache:
    day: date | None = None
    scores: dict[str, tuple[float | None, float | None, int]] | None = None


class FollowRiseMonitor:
    """带日缓存的跟涨监控器；一个 quote_service 实例持有一个。"""

    def __init__(self, data_dir: Path, state_path: Path | None = None) -> None:
        self.data_dir = Path(data_dir)
        self._state_path_override = state_path  # 回测注入临时路径，避免污染线上去重状态
        self._concepts = _ConceptCache()
        self._activity = _ActivityCache()

    # ── 对外入口 ───────────────────────────────────────────
    def evaluate(self, snapshot: pl.DataFrame, *, now: datetime | None = None,
                 as_of: date | None = None, ignore_window: bool = False) -> list[dict]:
        now = now or datetime.now().astimezone()
        as_of = as_of or now.date()
        session = _session_of(now.time())
        # ignore_window 仅供回测/复盘使用：跳过早/尾时段闸，
        # 其余防后视约束（as_of 过滤、快照截止时刻）仍全部生效。
        if not ignore_window and (now.weekday() >= 5 or session is None):
            return []
        session = session or "am"  # ignore_window 回测在窗口外时归到早盘桶，不影响线上
        if snapshot is None or snapshot.is_empty():
            return []

        snap = self._prepare(snapshot)
        if snap.is_empty():
            return []

        concepts = self._get_concepts()
        if not concepts:
            logger.debug("[跟涨策略] 概念成员表为空，跳过")
            return []

        map_df = self._concept_map(concepts)
        joined = snap.join(map_df, on="symbol", how="inner")
        if joined.is_empty():
            return []

        sector_agg = self._sector_aggregates(joined, map_df)
        if sector_agg.is_empty():
            return []
        # 只挑最强的一个领涨概念；其余概念留到下一轮/其他日子，避免一次推一堆
        leader = sector_agg.sort("sector_pct", descending=True).row(0, named=True)

        candidates = self._rank_candidates(joined, leader["concept"], as_of=as_of)
        if not candidates:
            return []

        sent = self._load_state(now.date())
        already = sent[session]
        events: list[dict] = []
        for rank, row in enumerate(candidates[:TOP_N], 1):
            symbol = row["symbol"]
            if symbol in already or len(already) >= MAX_ALERTS_PER_SESSION:
                continue
            score = float(row["activity_score"])
            msg = (
                f"策略「跟涨策略」进入 {row.get('name') or symbol} {symbol} "
                f"{float(row['change_pct']) * 100:+.1f}%"
                f"（{leader['concept']}：涨超6% {int(leader['limit_up_count'])} 只、"
                f"板块 {float(leader['sector_pct']) * 100:+.1f}%；活跃度 {score:.2f}；"
                f"{SESSION_LABEL[session]}）"
            )
            events.append({
                "ts": int(now.timestamp() * 1000) + rank,
                "rule_id": "follow_rise",
                "rule_name": "跟涨策略",
                "source": "strategy",
                "type": "new_entry",
                "session": session,
                "symbol": symbol,
                "name": row.get("name") or symbol,
                "message": msg,
                "price": float(row["close"]),
                "change_pct": float(row["change_pct"]),
                "signals": ["follow_rise"],
                "severity": "warn",
                # 供触发记录/SSE 展示与回溯
                "sector_name": leader["concept"],
                "sector_limit_ups": int(leader["limit_up_count"]),
                "sector_change_pct": float(leader["sector_pct"]),
                "activity_score": round(score, 3),
                "candidate_rank": rank,
            })
            already.append(symbol)

        if events:
            self._save_state(now.date(), sent)
            logger.info("[跟涨策略] %s 命中 %s：%s", now.date(), leader["concept"],
                        [e["symbol"] for e in events])
        return events

    # ── 快照与概念 ─────────────────────────────────────────
    @staticmethod
    def _prepare(df: pl.DataFrame) -> pl.DataFrame:
        needed = {"symbol", "change_pct", "close", "consecutive_limit_ups"}
        if not needed.issubset(df.columns):
            return pl.DataFrame()
        cols = ["symbol", "change_pct", "close", "consecutive_limit_ups"]
        if "name" in df.columns:
            cols.append("name")
        if "amount" in df.columns:
            cols.append("amount")
        out = df.select(cols).filter(
            pl.col("symbol").is_not_null()
            & pl.col("change_pct").is_not_null()
            & pl.col("close").is_not_null()
        )
        if "name" in out.columns:
            out = out.filter(~pl.col("name").fill_null("").str.to_uppercase().str.contains("ST"))
        if "amount" in out.columns:
            out = out.filter(pl.col("amount").fill_null(0) >= MIN_CANDIDATE_AMOUNT)
        else:
            out = out.with_columns(pl.lit(MIN_CANDIDATE_AMOUNT).alias("amount"))
        return out.with_columns([
            pl.col("consecutive_limit_ups").fill_null(0).cast(pl.Int64),
            pl.col("change_pct").cast(pl.Float64),
        ])

    def _get_concepts(self) -> dict[str, set[str]]:
        path = self.data_dir / "ext_data" / "ext_gn_ths" / "part.parquet"
        if not path.exists():
            return {}
        sig = (path.stat().st_mtime_ns, path.stat().st_size)
        if self._concepts.signature == sig and self._concepts.members is not None:
            return self._concepts.members
        try:
            df = pl.read_parquet(path, columns=["symbol", "所属概念"])
        except Exception as e:  # noqa: BLE001
            logger.warning("[跟涨策略] 概念表读取失败: %s", e)
            return self._concepts.members or {}
        members: dict[str, set[str]] = defaultdict(set)
        for symbol, raw in df.iter_rows():
            if not symbol:
                continue
            for concept in _CONCEPT_SPLIT.split(str(raw or "")):
                name = concept.strip()
                if name:
                    members[name].add(str(symbol))
        self._concepts = _ConceptCache(signature=sig, members=dict(members))
        return self._concepts.members

    @staticmethod
    def _concept_map(concepts: dict[str, set[str]]) -> pl.DataFrame:
        pairs = [(sym, concept) for concept, syms in concepts.items() for sym in syms]
        df = pl.DataFrame(pairs, schema={"symbol": pl.String, "concept": pl.String}, orient="row")
        counts = df.group_by("concept").agg(pl.len().alias("member_count"))
        return df.join(counts, on="concept", how="left")

    @staticmethod
    def _sector_aggregates(joined: pl.DataFrame, map_df: pl.DataFrame) -> pl.DataFrame:
        counts = map_df.select("concept", "member_count").unique(subset="concept")
        agg = joined.group_by("concept").agg([
            pl.len().alias("valid_count"),
            # 字段名沿用 limit_up_count 兼容现有告警/SSE 消费，语义改为「涨幅>6% 强势股数」
            (pl.col("change_pct") > STRONG_PCT).sum().alias("limit_up_count"),
            pl.col("change_pct").mean().alias("sector_pct"),
        ]).join(counts, on="concept", how="left")
        return agg.filter(
            (pl.col("member_count") >= MIN_SECTOR_MEMBERS)
            & (pl.col("valid_count") / pl.col("member_count") >= MIN_SECTOR_COVERAGE)
            & (pl.col("limit_up_count") >= MIN_LIMIT_UPS)
            & (pl.col("sector_pct") >= MIN_SECTOR_PCT)
        )

    # ── 历史活跃度 ─────────────────────────────────────────
    def _rank_candidates(self, joined: pl.DataFrame, concept: str, *, as_of: date) -> list[dict]:
        activity = self._get_activity(as_of)
        if not activity:
            return []
        df = joined.filter(
            (pl.col("concept") == concept)
            & (pl.col("consecutive_limit_ups") < 1)
            & (pl.col("change_pct") >= MIN_CANDIDATE_PCT)
            & (pl.col("change_pct") < MAX_CANDIDATE_PCT)
        )
        if df.is_empty():
            return []
        rows = []
        for row in df.iter_rows(named=True):
            amt20, turn20, lu300 = activity.get(row["symbol"], (None, None, 0))
            if amt20 is None or turn20 is None:
                continue
            rows.append({**row, "amt20": amt20, "turn20": turn20, "lu300": lu300})
        if not rows:
            return []
        cand = pl.DataFrame(rows)
        n = cand.height
        cand = cand.with_columns([
            (pl.col("amt20").rank(method="ordinal") / n).alias("amt_pctl"),
            (pl.col("turn20").rank(method="ordinal") / n).alias("turn_pctl"),
        ])
        cand = cand.with_columns(
            (W_AMOUNT * pl.col("amt_pctl")
             + W_TURNOVER * pl.col("turn_pctl")
             + W_LIMIT_DAYS * (pl.col("lu300").clip(0, LIMIT_DAYS_CAP) / LIMIT_DAYS_CAP)
            ).alias("activity_score")
        ).filter(pl.col("activity_score") >= ACTIVE_MIN_SCORE)
        return cand.sort(["activity_score", "change_pct"], descending=[True, False]).to_dicts()

    def _get_activity(self, as_of: date) -> dict[str, tuple[float | None, float | None, int]]:
        """近 20 日成交额/换手中位数 + 近 300 日涨停天数，按 as_of 日缓存。

        涨停窗口比成交额/换手窗口长：用户口径「300 天内出现过涨停即算历史活跃」，
        避免 60 日窗口把中期活跃、近期休整的票一刀切掉。所有数据只看 as_of 之前，
        回测回放不会用到未来数据。
        """
        today = as_of
        if self._activity.day == today and self._activity.scores is not None:
            return self._activity.scores
        base = self.data_dir / "kline_daily_enriched"
        # 多读几天再按 date < as_of 过滤，确保 as_of 前恰好有 300 个交易日
        files = sorted(base.glob("date=*/part.parquet"))[-(LIMIT_LOOKBACK_DAYS + 10):]
        if not files:
            return {}
        try:
            df = pl.concat([
                pl.read_parquet(p, columns=["symbol", "date", "amount", "turnover_rate",
                                            "consecutive_limit_ups"])
                for p in files
            ])
        except Exception as e:  # noqa: BLE001
            logger.warning("[跟涨策略] 历史活跃度读取失败: %s", e)
            return {}
        df = df.filter(pl.col("date") < today)
        dates = sorted(df["date"].unique().to_list())
        if not dates:
            return {}
        last20 = set(dates[-20:])
        last_limit = set(dates[-LIMIT_LOOKBACK_DAYS:])
        a20 = df.filter(pl.col("date").is_in(last20)).group_by("symbol").agg([
            pl.col("amount").median().alias("amt20"),
            pl.col("turnover_rate").median().alias("turn20"),
        ])
        a_limit = df.filter(pl.col("date").is_in(last_limit)).group_by("symbol").agg(
            (pl.col("consecutive_limit_ups") >= 1).sum().alias("lu300"),
        )
        joined = a20.join(a_limit, on="symbol", how="left").with_columns(
            pl.col("lu300").fill_null(0)
        )
        scores = {
            str(r["symbol"]): (r["amt20"], r["turn20"], int(r["lu300"]))
            for r in joined.iter_rows(named=True)
        }
        self._activity = _ActivityCache(day=today, scores=scores)
        return scores

    # ── 去重状态 ───────────────────────────────────────────
    def _state_path(self) -> Path:
        if self._state_path_override is not None:
            return self._state_path_override
        p = self.data_dir / "user_data" / _STATE_NAME
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def _load_state(self, day: date) -> dict[str, list[str]]:
        """按早/尾时段分别取已推列表；兼容旧的 {"symbols": [...]} 单桶格式。"""
        blank = {"am": [], "pm": []}
        p = self._state_path()
        if p.exists():
            try:
                state = json.loads(p.read_text(encoding="utf-8"))
                if state.get("date") == day.isoformat():
                    sessions = state.get("sessions")
                    if isinstance(sessions, dict):
                        return {k: list(sessions.get(k) or []) for k in blank}
                    legacy = list(state.get("symbols") or [])
                    return {"am": legacy, "pm": []}
            except (ValueError, OSError):
                pass
        return blank

    def _save_state(self, day: date, state: dict[str, list[str]]) -> None:
        try:
            self._state_path().write_text(
                json.dumps(
                    {"date": day.isoformat(), "sessions": state},
                    ensure_ascii=False, indent=2,
                ),
                encoding="utf-8",
            )
        except OSError as e:
            logger.warning("[跟涨策略] 去重状态写入失败: %s", e)


# 进程内单例：quote_service 每轮行情都会调用，概念表/历史活跃度按日缓存
_follow_rise: FollowRiseMonitor | None = None


def get_monitor(data_dir: Path) -> FollowRiseMonitor:
    global _follow_rise
    if _follow_rise is None or _follow_rise.data_dir != Path(data_dir):
        _follow_rise = FollowRiseMonitor(Path(data_dir))
    return _follow_rise


def evaluate(snapshot: pl.DataFrame, data_dir: Path, *, now: datetime | None = None,
             as_of: date | None = None) -> list[dict]:
    """便捷入口；异常由调用方兜底，本函数只负责抛出让问题可见。"""
    return get_monitor(data_dir).evaluate(snapshot, now=now, as_of=as_of)


def activity_debug(row: Any) -> str:
    """给人工排查用：把活跃度三要素格式化成一行。"""
    try:
        amt, turn, lu = row
        amt_s = f"{amt / 1e8:.2f}亿" if amt is not None and math.isfinite(amt) else "-"
        turn_s = f"{turn:.2f}%" if turn is not None and math.isfinite(turn) else "-"
        return f"20日额{amt_s}/换手{turn_s}/300日涨停{lu}次"
    except (TypeError, ValueError):
        return "-"
