"""「速涨」监控：短窗口内板块里多只个股同时快速拉升。

用户口径（2026-12-10 由 3 分钟改为 1 分钟）：
    1 分钟内，某个板块迅速出现 2 只以上个股拉升 2 个点，把这个板块里
    拉升最猛的 2 只推送到监控中心；每分钟刷新一次，同一只票只有在
    「涨得比上次更高」时才提前重推。

为什么阈值从 3 个点降到 2 个点：本地 1 分钟线回放（12-03/04/08/09 共 4 天）显示
1 分钟窗口下个股收益分布 p99=0.70%、p99.9=1.61%，3 个点是 ~p99.99 的事件 ——
4 天只有 5 条信号/天（3 分钟口径是 20.5 条/天），覆盖面掉太多。降到 2 个点后
19.5 条/天，密度与原来持平，推送后 30 分钟均值 +0.50%（原口径 -0.45%）、
胜率 46%（原 30%）：更快触发在拉升初期拿到更好的位置。

与旧的「跟涨策略」的区别：
    - 旧版看的是**当日累计涨幅**（>6%），数据一整天几乎不变，等于不刷新；
    - 新版看的是**最近 1 分钟的窗口涨幅**，每轮行情刷新，真实反映「正在拉」；
    - 推送标的是**拉升的票本身**，不是板块里的低涨幅补涨票。

实现要点：
    - 行情轮询 3 秒一次（扶摇快照实测 3 秒刷新），本模块在内存里给每只票维护
      **3 秒桶**的价格序列，窗口涨幅 = 现价 / 60 秒前那一段的价格 - 1。
      为什么不是分钟桶：分钟桶取到的是「上一分钟最后几秒」的价，实际间隔在
      3~60 秒之间乱跳，同一个 2% 阈值会时而灵敏时而迟钝；3 秒桶把边界误差
      压到 ≤3 秒（与轮询/快照节奏对齐）；
    - 窗口起点必须有足够历史（至少 WINDOW_SECONDS*0.7 = 42 秒），否则不出信号，
      避免服务刚启动时用几秒的跳动冒充 1 分钟拉升；
    - 板块成员来自 ext_gn_ths（同花顺概念），按分号拆分，成员 >=5 只、
      有行情覆盖 >=60% 才参与；
    - 同一只票当天最多推 MAX_PUSH_PER_SYMBOL 次，全天最多 MAX_PUSH_PER_DAY 条；
      距上次推送不足 REFRESH_SECONDS 时，只有窗口涨幅比上次再高 REPUSH_DELTA
      才允许提前重推（即「加速」才补一条）；
    - 只在连续竞价时段（09:31-11:30、13:00-15:00）评估：跳过开盘第 1 分钟
      （09:30-09:31 的集合竞价跳空/开盘脉冲），从开盘第 2 分钟起算。

本模块不写告警文件：返回标准 rule event，由 quote_service 沿既有链路
落盘 + SSE 广播 + 通知，口径与监控规则一致。

全量候选记录（2026-12-28）：除推送 Top2 外，全市场 1 分钟 >=2% 且通过基础过滤
（非 ST / 成交额>=1000万且 Top500 / 当日 >-6%）的票都进 records（同票 60s 冷却），
不占推送配额；推送事件复用记录对象，模块级 evaluate 每 15s/200 条批量写
stock.fast_rise_event（market=cn）。通过最强一档板块过滤的候选会补 sector_* 字段，
其余候选板块字段为 NULL，便于离线区分「线上过滤通过但未推送」的样本。
"""
from __future__ import annotations

import json
import logging
import re
import time as _time
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

import polars as pl

from app.services import fast_rise_rank, fast_rise_shadow

logger = logging.getLogger(__name__)

# ── 判据参数（改这里就能调策略口径） ──────────────────────
WINDOW_MINUTES = 1                # 短窗口长度：最近 1 分钟（2026-12-10 由 3 改 1）
WINDOW_SECONDS = WINDOW_MINUTES * 60
WINDOW_FILL_RATIO = 0.7           # 窗口历史至少覆盖 70%，否则不出信号
BUCKET_SECONDS = 3                # 价格缓冲桶宽：A 股 3 秒轮询 + 扶摇快照 3 秒刷新，误差 ≤3s
MIN_RISE = 0.02                   # 单只票窗口内涨幅 >= 2%（1 分钟口径的 p99.6 左右）
# 当日涨跌幅下限（2026-12-04 放宽）：不要求收红——大幅下跌的板块里快速拉升
# 本身就是可做的超跌反弹。但 13 天回放给出明确分层：
#   个股当日 -3%~-6% 的反弹，推送后 30 分钟 +1.51%（唯一在 30 分钟维度为正的组）；
#   个股当日 -6% 以上（多是个股自身崩、板块并没跌），推送后收盘 -3.00%、胜率 25%。
# 故放到 -6%：允许温和超跌反抽，挡掉崩盘票的技术性回抽。
MIN_DAY_PCT = -0.06
DAY_UP = 0.0                      # 当日 >= 0 记「强势延续」，< 0 记「超跌反弹」
# 板块当日中位数跌超 2% 视为「重挫板块」（超跌反弹场景）。这类板块里
# 100 只票 2 只蹦一下很常见，光靠 2 只不足以确认资金回流，要求更强的
# 窗口广度（板块内窗口涨幅中位数 >= 0.36%）才出信号。
REBOUND_SECTOR_PCT = -0.02
MIN_SECTOR_MEDIAN_REBOUND = 0.0036
MIN_RISING_STOCKS = 2             # 同一板块内至少 2 只同时拉升
MIN_SECTOR_MEMBERS = 5            # 板块成员少于 5 只不参与
MAX_SECTOR_MEMBERS = 300          # 成员超过 300 只的不是「板块」而是宽口径分类（芯片概念 943、
                                  # 机器人概念 1245），几千只里总有 2 只在涨，信号会退化成噪声
# 属性标签（不是题材板块）：全市场几千只都挂着，永远满足「2 只在涨」
EXCLUDE_KEYWORDS = ("融资融券", "股通", "转融券", "预增", "预盈", "预减", "扭亏",
                    "破净", "高送转", "次新股", "标的", "注册制")
MIN_SECTOR_COVERAGE = 0.60        # 板块内有行情的成员占比
MIN_SECTOR_MEDIAN = 0.0018        # 板块内窗口涨幅中位数 >= +0.18%：确认是普涨，
                                  # 而不是 100 只里 2 只暴动（那种只是个股异动，不是板块）
                                  # 1 分钟窗口下板块中位数 p99=0.244%, 0.18% ≈ p98，
                                  # 与 3 分钟口径 0.3%(≈p97) 选择性相当
MIN_AMOUNT = 1e7                  # 当日成交额 >= 1000 万，滤掉几乎没有成交的票
# 流动性闸门: 触发时当日累计成交额排全市场 Top N (动态门槛, 滤掉小票几笔单拉出来的
# 伪异动)。A 股约 5500 只，Top500 门槛约 6 亿(12-17 实测); Top300 约 9.2 亿, 会把
# 12-17 的 24 条信号砍到只剩 6 条, 偏严, 故取 500 (保留 10 条, 其余为 3~9 亿的中盘活跃票)
TOP_TURNOVER_N = 500

# ── 分级标签（只标注，不参与判定） ────────────────────────
# 2026-12-10 用 2026 全年 198 个交易日 / 8975 条信号标定：
#   板块广度 0.18~0.5% 这一大段基本没边际（45% 胜率），>=1% 才跳到 61.7%（r30 +1.68%）；
#   高广度再叠加「板块当日已涨 2%+」→ 胜率 71%（2~5%）/90%（>5%）；
#   但高广度 + 板块当日下跌 → r30 +1.98% 而收盘 -0.04%，只有日内反抽，不能过夜。
# 所以门槛不动（改门槛会把 45 条/天压到 1.8 条/天），只把信息标出来供人取舍。
TAG_BREADTH_STRONG = 0.005        # 广度 >=0.5%：标「强」
TAG_BREADTH_TOP = 0.01            # 广度 >=1%：标「强+」（主导因子）
TAG_SECTOR_DAY_UP = 0.02          # 板块当日 >=+2%：标「趋势中」
TAG_BIG_AMOUNT = 1e9              # 个股当日成交额 >=10 亿：标「大票」（49.4% vs 45.1%）
RANK_BY_BREADTH = True            # 同档内按板块广度优先（只影响推送顺序，不改判定）
TOP_N = 2                         # 每轮最多推 2 只（跨板块累计）
MAX_CONCEPTS_PER_ROUND = 2        # 每轮最多看 2 个板块，避免一次推一堆
# 刷新节奏（2026-12-04）：5 分钟太钝，盘中板块拉升往往 1-2 分钟就换了主角，
# 改成 1 分钟刷新。轮询本身 6 秒一轮，1 分钟完全够用；重推仍要满足
# 「窗口涨幅比上次再高 1 个点」，所以不是每分钟硬推，只是「允许每分钟更新」。
REFRESH_SECONDS = 60              # 同一只票的最短重推间隔：1 分钟内一律不重推
RECORD_COOLDOWN_SECONDS = 60      # 全量记录: 同一只票 60 秒内最多记 1 条（不占推送配额）
CONCEPT_COOLDOWN = 60             # 同一板块的推送间隔：1 分钟
REPUSH_INTERVAL = 180             # 没有继续加速时的周期提醒间隔：3 分钟一次
REPUSH_DELTA = 0.01               # 提前重推门槛：比上次多涨 1 个点
MAX_PUSH_PER_SYMBOL = 5           # 单票全天上限
# 13 天回放：平均 24.9 条/天、去重 22.5 只（几乎没有重复刷屏），
# 但有 3 天顶到 30 条把下午截断，故放到 40 让全天走完
MAX_PUSH_PER_DAY = 40             # 全天总条数上限
MAX_PUSH_PER_30MIN = 8            # 任意 30 分钟内最多 8 条，防止一分钟内多板块并发刷屏
BUFFER_MINUTES = 3                # 内存价格序列保留 3 分钟（1 分钟窗口只需 1 分钟；3s 桶下约 62 个样本/票，控内存）
SHADOW_WINDOW_SECONDS = fast_rise_shadow.SHADOW_WINDOW_SECONDS  # 36 秒窗口影子监控（只记录不推送）
SHADOW_MIN_RISE = fast_rise_shadow.SHADOW_MIN_RISE  # 影子口径个股涨幅门槛 1.2%（实盘仍 2.0%）
_SHADOW_STATE_NAME = "fast_rise_state_shadow36.json"

# 09:30-09:31 是开盘第一分钟（集合竞价跳空 + 开盘脉冲），价格被"开盘价差"污染，
# 不作为窗口基准；从开盘第 2 分钟（09:31）起采样并评估。窗口需满 42 秒历史，
# 所以严格第一笔信号在 09:31:42 之后，09:32 起是完整 1 分钟窗口。
SESSIONS = ((time(9, 31), time(11, 30)), (time(13, 0), time(15, 0)))

_CONCEPT_SPLIT = re.compile(r"[;；]")
_STATE_NAME = "fast_rise_state.json"


def _in_session(t: time) -> bool:
    return any(start <= t <= end for start, end in SESSIONS)


@dataclass
class _ConceptCache:
    signature: tuple[int, int] | None = None
    members: dict[str, set[str]] | None = None


class FastRiseMonitor:
    """带内存价格缓冲的速涨监控器；一个 quote_service 实例持有一个。"""

    def __init__(self, data_dir: Path, state_path: Path | None = None, *,
                 window_seconds: int | None = None, shadow: bool = False,
                 min_rise: float | None = None) -> None:
        self.data_dir = Path(data_dir)
        self._state_path_override = state_path
        # window_seconds 默认 60（实盘）；影子监控实例传 50，并带 shadow=True
        self.window_seconds = int(window_seconds or WINDOW_SECONDS)
        self.shadow = bool(shadow)
        # 个股窗口涨幅门槛：实盘 2.0%（MIN_RISE）；影子 36 秒口径传 1.2%
        self.min_rise = float(min_rise) if min_rise is not None else MIN_RISE
        self._concepts = _ConceptCache()
        # symbol -> deque[(bucket_epoch_second, price, 当日累计成交额)]，3 秒桶，保留 BUFFER_MINUTES
        self._buf: dict[str, deque[tuple[int, float, float]]] = {}
        self._buf_day: date | None = None
        # 全量候选记录（不占推送配额）：symbol -> 上次记录时刻(秒)，用于 60s 冷却
        self._record_last: dict[str, int] = {}
        self._pending_records: list[dict] = []
        # 股本表缓存 (mtime 签名), 用于算信号时总市值 (价格 × 总股本)
        self._shares_sig: tuple[int, int] | None = None
        self._shares_map: dict[str, float] = {}

    # ── 对外入口 ───────────────────────────────────────────
    def evaluate(self, snapshot: pl.DataFrame, *, now: datetime | None = None) -> list[dict]:
        now = now or datetime.now().astimezone()
        self._pending_records = []
        if now.weekday() >= 5 or not _in_session(now.time()):
            return []
        if snapshot is None or snapshot.is_empty():
            return []

        # 用全市场快照 (过滤前) 的成交额算 Top N 门槛: 不能只在已过滤的小池子里排
        raw_amounts = (
            snapshot["amount"].drop_nulls().to_list() if "amount" in snapshot.columns else []
        )
        cutoff, asc_amounts = fast_rise_rank.cutoff_and_rank(raw_amounts, TOP_TURNOVER_N)

        snap = self._prepare(snapshot)
        if snap.is_empty():
            return []

        self._feed(snap, now)
        retw = self._window_returns(snap, now)
        if retw is None or retw.is_empty():
            return []
        # 与涨幅同一窗口的成交额增量 (落库分析「窗口成交额/总市值」用)
        wamt = self._window_amounts(snap, now)
        # 全量候选记录: 全市场 1 分钟 >=2% 且通过基础过滤的票都记（不只推送 Top2），
        # 不占推送配额/不受配额拦截，用于积累尾盘等分时段样本库。
        records = self._build_records(snap, retw, wamt, cutoff, asc_amounts, now)
        self._pending_records = records
        # 影子监控额外算一份 60 秒实盘窗口作对照（同一时刻同一份价格）
        ref_map: dict[str, float] = {}
        if self.shadow:
            ref_df = self._window_returns(snap, now, window_seconds=WINDOW_SECONDS)
            if ref_df is not None and not ref_df.is_empty():
                ref_map = dict(zip(ref_df["symbol"].to_list(), ref_df["window_ret"].to_list()))

        concepts = self._get_concepts()
        if not concepts:
            logger.debug("[速涨] 概念成员表为空，跳过")
            return []
        map_df = self._concept_map(concepts)

        base = retw.join(map_df, on="symbol", how="inner")
        if base.is_empty():
            return []
        # 板块当日涨跌幅要跟着一起看：用来区分「强势延续」和「超跌反弹」
        base = base.join(snap.select(["symbol", "change_pct"]), on="symbol", how="left")

        valid = base.group_by("concept").agg([
            pl.len().alias("valid_count"),
            pl.col("member_count").first(),
            pl.col("window_ret").median().alias("sector_median"),
            pl.col("change_pct").median().alias("sector_day_pct"),
        ])
        hot = (
            base.filter(pl.col("window_ret") >= self.min_rise)
            .group_by("concept")
            .agg([
                pl.len().alias("rapid_count"),
                pl.col("window_ret").mean().alias("sector_ret"),
            ])
        )
        if hot.is_empty():
            return []

        leaders = hot.join(valid, on="concept", how="left").filter(
            (pl.col("rapid_count") >= MIN_RISING_STOCKS)
            & (pl.col("member_count") >= MIN_SECTOR_MEMBERS)
            & (pl.col("member_count") <= MAX_SECTOR_MEMBERS)
            & ~pl.col("concept").str.contains("|".join(EXCLUDE_KEYWORDS))
            & (pl.col("valid_count") / pl.col("member_count") >= MIN_SECTOR_COVERAGE)
            & (pl.col("sector_median") >= MIN_SECTOR_MEDIAN)
            # 重挫板块里 2 只票蹦一下不算资金回流，要求板块窗口涨幅中位数更高
            & (
                (pl.col("sector_day_pct").fill_null(0.0) > REBOUND_SECTOR_PCT)
                | (pl.col("sector_median") >= MIN_SECTOR_MEDIAN_REBOUND)
            )
        )
        # 排序策略只决定「同档内先推谁」，不改变「算不算信号」。
        # 2026 全年 8975 条回测：板块广度是最强因子（>=1% 组 r30 +1.68%/胜率 61.7%，
        # 0.18~0.5% 组只有 45%），所以同档内让广度大的板块先占 TOP_N 名额。
        leaders = leaders.sort(
            ["rapid_count", "sector_median", "sector_ret"] if RANK_BY_BREADTH
            else ["rapid_count", "sector_ret"],
            descending=True,
        )
        if leaders.is_empty():
            return []

        # 只留「最强一档」：同花顺概念高度重叠，一次算力拉升会同时命中十几个概念
        # （云计算/华为昇腾/华为鲲鹏/多模态AI…）。降一档去凑数就会把噪声板块当成主题推，
        # 宁可这一轮不出信号，也不推次强板块。
        top_tier = int(leaders["rapid_count"].max())
        leaders = leaders.filter(pl.col("rapid_count") == top_tier)

        extra_cols = [c for c in ("symbol", "name", "close", "amount") if c in snap.columns]
        detail = (
            base.filter(pl.col("window_ret") >= self.min_rise)
            .join(snap.select(extra_cols), on="symbol", how="left")
            .filter(pl.col("change_pct") > MIN_DAY_PCT)
        )
        if cutoff > 0 and "amount" in detail.columns:
            # 流动性闸门: 当日累计成交额全市场 Top N (不足 N 只时 cutoff=0 不过滤)
            detail = detail.filter(pl.col("amount") >= cutoff)

        # 给通过「最强一档板块」过滤的候选补板块字段（含未推送的）：便于离线区分
        # 「线上过滤通过但被 TOP_N/配额/冷却拦下」的候选，直接用 fast_rise_event 做样本库。
        if records:
            best: dict[str, dict] = {}
            for leader in leaders.head(MAX_CONCEPTS_PER_ROUND).iter_rows(named=True):
                concept = leader["concept"]
                info = {
                    "sector_name": concept,
                    "sector_rapid_count": int(leader["rapid_count"]),
                    "sector_window_ret": round(float(leader["sector_ret"]), 4),
                    "sector_day_pct": round(float(leader.get("sector_day_pct") or 0), 4),
                    "sector_median": round(float(leader.get("sector_median") or 0), 4),
                }
                for sym in detail.filter(pl.col("concept") == concept)["symbol"].to_list():
                    best.setdefault(str(sym), info)
            for r in records:
                info = best.get(r["symbol"])
                if not info:
                    continue
                sday = float(info["sector_day_pct"])
                breadth = float(info["sector_median"])
                tier = ("强+" if breadth >= TAG_BREADTH_TOP
                        else "强" if breadth >= TAG_BREADTH_STRONG else "普通")
                tags = list(r.get("tags") or [])
                if tier != "普通":
                    tags.insert(0, tier)
                if sday >= TAG_SECTOR_DAY_UP:
                    tags.append("趋势中")
                if sday < 0 and breadth >= TAG_BREADTH_STRONG:
                    tags.append("仅日内")
                r.update(info)
                r["tier"] = tier
                r["tags"] = tags
                r["intraday_only"] = bool(sday < 0 and breadth >= TAG_BREADTH_STRONG)

        day = now.date()
        state = self._load_state(day)
        now_ts = int(now.timestamp())
        # 滚动 30 分钟限流：开盘阶段板块普涨，不限流会把全天配额一次用完
        recent = [t for t in state.get("times") or [] if now_ts - int(t) < 1800]
        state["times"] = recent
        if len(recent) >= MAX_PUSH_PER_30MIN:
            return []
        events: list[dict] = []
        pushed = 0
        record_map = {r["symbol"]: r for r in records}

        for leader in leaders.head(MAX_CONCEPTS_PER_ROUND).iter_rows(named=True):
            # 30 分钟滚动配额在循环内也判: 一轮推多条时不会溢出上限 (7→9)
            if (
                pushed >= TOP_N
                or state["count"] >= MAX_PUSH_PER_DAY
                or len(recent) + pushed >= MAX_PUSH_PER_30MIN
            ):
                break
            concept = leader["concept"]
            last_concept_ts = int(state["concepts"].get(concept) or 0)
            # 板块冷却只挡「这个板块的新票」，已推过的票按自己的刷新/创新高规则走，
            # 否则一个板块刚推完就再也补不了下一只更强的票。
            concept_cool = now_ts - last_concept_ts < CONCEPT_COOLDOWN
            rows = (
                detail.filter(pl.col("concept") == concept)
                # 同一板块里「当日还红着的」优先：延续性比深跌反抽可靠，
                # 反抽票只在没有红盘票时补位
                .with_columns((pl.col("change_pct") >= DAY_UP).alias("_is_up"))
                .sort(["_is_up", "window_ret"], descending=[True, True])
                .head(TOP_N)
                .to_dicts()
            )
            for row in rows:
                if (
                    pushed >= TOP_N
                    or state["count"] >= MAX_PUSH_PER_DAY
                    or len(recent) + pushed >= MAX_PUSH_PER_30MIN
                ):
                    break
                symbol = str(row["symbol"])
                ret = float(row["window_ret"])
                rec = state["symbols"].get(symbol)
                if rec and int(rec.get("n") or 0) >= MAX_PUSH_PER_SYMBOL:
                    continue
                if concept_cool and rec is None:
                    continue
                if rec:
                    gap = now_ts - int(rec.get("last_ts") or 0)
                    if gap < REFRESH_SECONDS:
                        continue
                    grew = ret >= float(rec.get("last_ret") or 0) + REPUSH_DELTA
                    # 1 分钟只是「允许更新」的闸门；没继续加速就等 3 分钟再提醒，
                    # 否则一只票连续拉升会每分钟一条把配额烧光。
                    if not grew and gap < REPUSH_INTERVAL:
                        continue

                day_pct = float(row.get("change_pct") or 0)
                name = row.get("name") or symbol
                kind = "强势延续" if day_pct >= DAY_UP else "超跌反弹"
                # 信号时总市值 = 信号价 × 总股本; 缺股本表/价格时记 NULL (不伪造)
                sig_price = float(row.get("close") or 0.0)
                tot_sh = self._total_shares().get(symbol, 0.0)
                mkt_cap = sig_price * tot_sh if (sig_price > 0 and tot_sh > 0) else 0.0
                w_amt = wamt.get(symbol)
                amount_to_cap = (w_amt / mkt_cap) if (w_amt is not None and mkt_cap > 0) else None
                sday = float(leader.get("sector_day_pct") or 0)
                # 分级标签：只在既有信号上贴信息，不改变「算不算信号」
                breadth = float(leader.get("sector_median") or 0.0)
                amount = float(row.get("amount") or 0)
                if breadth >= TAG_BREADTH_TOP:
                    tier = "强+"
                elif breadth >= TAG_BREADTH_STRONG:
                    tier = "强"
                else:
                    tier = "普通"
                tags: list[str] = []
                if tier != "普通":
                    tags.append(tier)
                if sday >= TAG_SECTOR_DAY_UP:
                    tags.append("趋势中")
                if sday < 0 and breadth >= TAG_BREADTH_STRONG:
                    tags.append("仅日内")
                if amount >= TAG_BIG_AMOUNT:
                    tags.append("大票")
                tail = f"｜{'·'.join(tags)}" if tags else ""
                win_txt = self._window_label()
                msg = (
                    f"{'【' + tier + '】' if tier != '普通' else ''}"
                    f"策略「速涨」{concept} {win_txt}内 "
                    f"{int(leader['rapid_count'])} 只拉升超{self._rise_label()}%："
                    f"{name} {symbol} {win_txt} {ret*100:+.1f}%"
                    f"（当日 {day_pct*100:+.1f}% {kind}，"
                    f"板块当日 {sday*100:+.1f}% / 均 {float(leader['sector_ret'])*100:+.1f}%，"
                    f"广度 {breadth*100:+.1f}%{tail}）"
                )
                # 推送事件优先复用本轮全量记录对象（同一 symbol 一分钟只落一行，避免重复）；
                # 若该票因 60s 记录冷却未进 records（rec 存在说明 1 分钟内已入过库），
                # 仍按原逻辑单独构造推送事件，不重复补写记录。
                event = record_map.get(symbol)
                if event is None:
                    event = {
                        "ts": now_ts * 1000 + pushed,
                        "rule_id": "fast_rise",
                        "rule_name": "速涨",
                        "source": "strategy",
                        "type": "new_entry",
                        "symbol": symbol,
                        "name": name,
                        "message": msg,
                        "price": float(row.get("close") or 0),
                        "change_pct": day_pct,
                        "amount": round(amount, 0),  # 当日成交额 (元), 落库回测用
                        "amount_rank": fast_rise_rank.rank_of(asc_amounts, amount),
                        "signals": ["fast_rise"],
                        "severity": "warn",
                        "day_kind": kind,
                        "window_ret": round(ret, 4),
                        "window_minutes": WINDOW_MINUTES,
                        "window_seconds": self.window_seconds,
                        "layer": "trade",
                        "candidate_rank": pushed + 1,
                        "mkt_cap": round(mkt_cap, 2) if mkt_cap > 0 else None,
                        "window_amount": round(w_amt, 2) if w_amt is not None else None,
                        "amount_to_cap": round(amount_to_cap, 8) if amount_to_cap is not None else None,
                    }
                # 触发背景（推送事件/记录共用字段，便于回溯与前端扩展）
                event.update({
                    "message": msg,
                    "sector_name": concept,
                    "sector_rapid_count": int(leader["rapid_count"]),
                    "sector_window_ret": round(float(leader["sector_ret"]), 4),
                    "sector_day_pct": round(sday, 4),
                    "sector_median": round(breadth, 4),
                    "tier": tier,
                    "tags": tags,
                    "intraday_only": bool(sday < 0 and breadth >= TAG_BREADTH_STRONG),
                    "candidate_rank": pushed + 1,
                })
                if self.shadow:
                    # 影子事件: 标明窗口长度/阈值, 并带上同一时刻 60 秒实盘窗口的涨幅作对照
                    event["window_seconds"] = self.window_seconds
                    event["min_rise"] = self.min_rise
                    if symbol in ref_map:
                        event["window_ret_ref"] = round(float(ref_map[symbol]), 4)
                events.append(event)
                state["symbols"][symbol] = {
                    "n": int((rec or {}).get("n") or 0) + 1,
                    "last_ts": now_ts,
                    "last_ret": round(ret, 4),
                }
                state["count"] = int(state.get("count") or 0) + 1
                state["times"] = list(state.get("times") or []) + [now_ts]
                pushed += 1
            if pushed:
                state["concepts"][concept] = now_ts

        if events:
            self._save_state(day, state)
            tag = f"[速涨影子{self.window_seconds}s]" if self.shadow else "[速涨]"
            logger.info(
                "%s %s 命中 %s：%s", tag, day,
                [e["sector_name"] for e in events], [e["symbol"] for e in events],
            )
        return events

    # ── 全量候选记录（不占推送配额，用于分时段样本库/回测）──────────
    def pop_records(self) -> list[dict]:
        """取走本轮全部 ≥2% 候选记录（同一票 60s 内至多一条）。"""
        out = self._pending_records
        self._pending_records = []
        return out

    def _make_record(self, row: dict, now: datetime, seq: int,
                     w_amt: float | None) -> dict:
        symbol = str(row["symbol"])
        price = float(row.get("close") or 0.0)
        day_pct = float(row.get("change_pct") or 0.0)
        ret = float(row["window_ret"])
        amount = float(row.get("amount") or 0.0)
        kind = "强势延续" if day_pct >= DAY_UP else "超跌反弹"
        tot_sh = self._total_shares().get(symbol, 0.0)
        mkt_cap = price * tot_sh if (price > 0 and tot_sh > 0) else 0.0
        amount_to_cap = (w_amt / mkt_cap) if (w_amt is not None and mkt_cap > 0) else None
        tags: list[str] = []
        if amount >= TAG_BIG_AMOUNT:
            tags.append("大票")
        return {
            "ts": int(now.timestamp()) * 1000 + seq,
            "rule_id": "fast_rise",
            "rule_name": "速涨",
            "source": "strategy",
            "type": "new_entry",
            "symbol": symbol,
            "name": row.get("name") or symbol,
            "message": "",
            "price": price,
            "change_pct": day_pct,
            "amount": round(amount, 0),
            "amount_rank": int(row.get("amount_rank") or 0),
            "signals": ["fast_rise"],
            "severity": "warn",
            "day_kind": kind,
            "tags": tags,
            "window_ret": round(ret, 4),
            "window_minutes": WINDOW_MINUTES,
            "window_seconds": self.window_seconds,
            "layer": "trade",     # A 股记录均为 >=2% 交易层（未设 1% 观察层）
            "candidate_rank": 0,  # 未推送 -> 落库为 NULL
            "mkt_cap": round(mkt_cap, 2) if mkt_cap > 0 else None,
            "window_amount": round(w_amt, 2) if w_amt is not None else None,
            "amount_to_cap": round(amount_to_cap, 8) if amount_to_cap is not None else None,
        }

    def _build_records(self, snap: pl.DataFrame, retw: pl.DataFrame,
                       wamt: dict[str, float], cutoff: float,
                       asc_amounts: list[float], now: datetime) -> list[dict]:
        """把本轮全市场 >=min_rise 且通过基础过滤的候选转成待入库记录。

        过滤口径与推送候选一致：非 ST / 价格>0 / 成交额>=MIN_AMOUNT 已在 _prepare，
        这里再加 当日涨跌幅 > MIN_DAY_PCT 与 成交额 Top N 流动性闸门；不要求板块确认
        （全量样本，板块信息可在回测时离线 join 概念表）。同一票 60s 内只记一条。
        """
        if self.shadow:
            return []
        ret_map = dict(zip(retw["symbol"].to_list(), retw["window_ret"].to_list()))
        now_ts = int(now.timestamp())
        cand: list[dict] = []
        for row in snap.iter_rows(named=True):
            symbol = str(row["symbol"])
            ret = ret_map.get(symbol)
            if ret is None or float(ret) < self.min_rise:
                continue
            if float(row.get("change_pct") or 0.0) <= MIN_DAY_PCT:
                continue
            amount = float(row.get("amount") or 0.0)
            if cutoff > 0 and amount < cutoff:
                continue
            cand.append({
                "symbol": symbol,
                "name": row.get("name") or symbol,
                "close": float(row.get("close") or 0.0),
                "change_pct": float(row.get("change_pct") or 0.0),
                "amount": amount,
                "window_ret": float(ret),
                "amount_rank": fast_rise_rank.rank_of(asc_amounts, amount),
            })
        cand.sort(key=lambda x: x["window_ret"], reverse=True)
        out: list[dict] = []
        for idx, row in enumerate(cand):
            sym = row["symbol"]
            last = self._record_last.get(sym)
            if last is not None and now_ts - last < RECORD_COOLDOWN_SECONDS:
                continue
            self._record_last[sym] = now_ts
            out.append(self._make_record(row, now, idx, wamt.get(sym)))
        return out

    def _window_label(self) -> str:
        """窗口时长文案：实盘 60 秒写「1分钟」，影子 36 秒写「36秒」。"""
        ws = self.window_seconds
        return f"{ws // 60}分钟" if ws % 60 == 0 else f"{ws}秒"

    def _rise_label(self) -> str:
        """涨幅门槛文案：2.0% 写「2」，1.2% 写「1.2」。"""
        return f"{self.min_rise * 100:.1f}".rstrip("0").rstrip(".")

    # ── 价格缓冲 ───────────────────────────────────────────
    @staticmethod
    def _prepare(df: pl.DataFrame) -> pl.DataFrame:
        needed = {"symbol", "close", "change_pct"}
        if not needed.issubset(df.columns):
            return pl.DataFrame()
        cols = ["symbol", "close", "change_pct"]
        for extra in ("name", "amount"):
            if extra in df.columns:
                cols.append(extra)
        out = df.select(cols).filter(
            pl.col("symbol").is_not_null()
            & pl.col("close").is_not_null()
            & (pl.col("close") > 0)
        )
        if "name" in out.columns:
            out = out.filter(~pl.col("name").fill_null("").str.to_uppercase().str.contains("ST"))
        if "amount" in out.columns:
            out = out.filter(pl.col("amount").fill_null(0) >= MIN_AMOUNT)
        else:
            out = out.with_columns(pl.lit(MIN_AMOUNT).alias("amount"))
        return out.with_columns([
            pl.col("close").cast(pl.Float64),
            pl.col("change_pct").fill_null(0).cast(pl.Float64),
        ])

    def _feed(self, snap: pl.DataFrame, now: datetime) -> None:
        """把本轮价格/累计成交额写进 3 秒桶；跨日或过期样本先清掉，避免拿昨天的数据当基准。"""
        ts = int(now.timestamp())
        bucket = ts - ts % BUCKET_SECONDS
        if self._buf_day != now.date():
            self._buf.clear()
            self._record_last.clear()
            self._buf_day = now.date()
        cutoff = ts - BUFFER_MINUTES * 60
        maxlen = BUFFER_MINUTES * 60 // BUCKET_SECONDS + 2
        symbols = snap["symbol"].to_list()
        prices = snap["close"].to_list()
        amounts = snap["amount"].to_list() if "amount" in snap.columns else [0.0] * len(symbols)
        for symbol, price, amount in zip(symbols, prices, amounts):
            dq = self._buf.get(symbol)
            if dq is None:
                dq = self._buf[symbol] = deque(maxlen=maxlen)
            while dq and dq[0][0] < cutoff:
                dq.popleft()
            val = (bucket, float(price), float(amount or 0.0))
            if dq and dq[-1][0] == bucket:
                dq[-1] = val
            else:
                dq.append(val)

    def _window_returns(self, snap: pl.DataFrame, now: datetime, *,
                        window_seconds: int | None = None) -> pl.DataFrame | None:
        """现价 / 窗口起点价 - 1；历史不足的票直接不进结果。"""
        window = int(window_seconds or self.window_seconds)
        now_ts = int(now.timestamp())
        target = now_ts - window
        need = max(1, int(window * WINDOW_FILL_RATIO))
        rows: list[tuple[str, float]] = []
        for symbol in snap["symbol"].to_list():
            dq = self._buf.get(symbol)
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
            rows.append((str(symbol), float(dq[-1][1]) / float(base) - 1))
        if not rows:
            return None
        return pl.DataFrame(rows, schema={"symbol": pl.String, "window_ret": pl.Float64},
                            orient="row")

    def _window_amounts(self, snap: pl.DataFrame, now: datetime, *,
                        window_seconds: int | None = None) -> dict[str, float]:
        """窗口内成交额 = 现累计成交额 - 窗口起点桶的累计成交额（同 _window_returns 取起点）。

        基准桶相同才能对齐「涨幅窗口」与「成交额窗口」；跨日/负值（数据源重置）丢弃。
        """
        window = int(window_seconds or self.window_seconds)
        now_ts = int(now.timestamp())
        target = now_ts - window
        need = max(1, int(window * WINDOW_FILL_RATIO))
        out: dict[str, float] = {}
        for symbol in snap["symbol"].to_list():
            dq = self._buf.get(symbol)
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
            cur_amt = float(dq[-1][2] or 0.0)
            delta = cur_amt - float(base_amt or 0.0)
            if delta <= 0:
                continue
            out[str(symbol)] = delta
        return out

    def _total_shares(self) -> dict[str, float]:
        """symbol -> 总股本（股）；instruments 维表 mtime 变化才重读，缺表返回空。"""
        path = self.data_dir / "instruments" / "instruments.parquet"
        if not path.exists():
            return self._shares_map
        try:
            sig = (path.stat().st_mtime_ns, path.stat().st_size)
        except OSError:
            return self._shares_map
        if sig == self._shares_sig and self._shares_map:
            return self._shares_map
        try:
            df = pl.read_parquet(path, columns=["symbol", "total_shares"])
        except Exception as e:  # noqa: BLE001
            logger.debug("[速涨] 股本表读取失败: %s", e)
            return self._shares_map
        out: dict[str, float] = {}
        for sym, sh in df.iter_rows():
            try:
                val = float(sh or 0.0)
            except (TypeError, ValueError):
                continue
            if sym and val > 0:
                out[str(sym)] = val
        self._shares_sig = sig
        self._shares_map = out
        return out

    # ── 概念表 ─────────────────────────────────────────────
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
            logger.warning("[速涨] 概念表读取失败: %s", e)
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
        df = pl.DataFrame(pairs, schema={"symbol": pl.String, "concept": pl.String},
                          orient="row")
        counts = df.group_by("concept").agg(pl.len().alias("member_count"))
        return df.join(counts, on="concept", how="left")

    # ── 去重/刷新状态 ──────────────────────────────────────
    def _state_path(self) -> Path:
        if self._state_path_override is not None:
            return self._state_path_override
        p = self.data_dir / "user_data" / _STATE_NAME
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def _load_state(self, day: date) -> dict[str, Any]:
        blank: dict[str, Any] = {"date": day.isoformat(), "symbols": {},
                                 "concepts": {}, "count": 0, "times": []}
        p = self._state_path()
        if p.exists():
            try:
                state = json.loads(p.read_text(encoding="utf-8"))
                if state.get("date") == day.isoformat():
                    state["symbols"] = dict(state.get("symbols") or {})
                    state["concepts"] = dict(state.get("concepts") or {})
                    state["count"] = int(state.get("count") or len(state["symbols"]))
                    state["times"] = list(state.get("times") or [])
                    return state
            except (ValueError, OSError):
                pass
        return blank

    def _save_state(self, day: date, state: dict[str, Any]) -> None:
        try:
            path = self._state_path()
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(
                json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except OSError as e:
            logger.warning("[速涨] 状态写入失败: %s", e)


_monitor: FastRiseMonitor | None = None

# ── 36 秒窗口影子监控（只记录不推送, 见 services/fast_rise_shadow.py） ──
_shadow_monitor: FastRiseMonitor | None = None
_shadow_tracker: fast_rise_shadow.ShadowTracker | None = None

# ── 实盘信号前向结果记录（+5/+30 分钟收益，只写 signal_outcomes/*.jsonl） ──
_outcome_tracker: fast_rise_shadow.ShadowTracker | None = None
_outcome_dir: Path | None = None


def _get_outcome_tracker(data_dir: Path) -> fast_rise_shadow.ShadowTracker:
    global _outcome_tracker, _outcome_dir
    if _outcome_tracker is None or _outcome_dir != Path(data_dir):
        _outcome_tracker = fast_rise_shadow.signal_tracker(Path(data_dir), "cn")
        _outcome_dir = Path(data_dir)
    return _outcome_tracker


def _snapshot_prices(snapshot: pl.DataFrame) -> dict[str, float]:
    prices: dict[str, float] = {}
    try:
        if snapshot is not None and not snapshot.is_empty():
            for sym, px in zip(snapshot["symbol"].to_list(), snapshot["close"].to_list()):
                if px is None:
                    continue
                try:
                    px = float(px)
                except (TypeError, ValueError):
                    continue
                if px > 0:
                    prices[str(sym)] = px
    except Exception:  # noqa: BLE001 - 价格表构造失败不影响信号落盘
        return {}
    return prices


def _shadow_objs(data_dir: Path) -> tuple[FastRiseMonitor, fast_rise_shadow.ShadowTracker]:
    """影子监控器 + 结果追踪器（独立状态文件, 不污染实盘）。"""
    global _shadow_monitor, _shadow_tracker
    data_dir = Path(data_dir)
    if _shadow_monitor is None or _shadow_monitor.data_dir != data_dir:
        _shadow_monitor = FastRiseMonitor(
            data_dir,
            state_path=data_dir / "user_data" / _SHADOW_STATE_NAME,
            window_seconds=SHADOW_WINDOW_SECONDS,
            shadow=True,
            min_rise=SHADOW_MIN_RISE,
        )
        _shadow_tracker = fast_rise_shadow.ShadowTracker(
            data_dir, "cn", window_seconds=SHADOW_WINDOW_SECONDS,
        )
    return _shadow_monitor, _shadow_tracker


def evaluate_shadow(snapshot: pl.DataFrame, data_dir: Path, *,
                    now: datetime | None = None) -> list[dict]:
    """36 秒窗口影子：口径与 evaluate 完全一致，只写 data/shadow/fast_rise_36s_cn_<date>.jsonl。"""
    now = now or datetime.now().astimezone()
    monitor, tracker = _shadow_objs(data_dir)
    events = monitor.evaluate(snapshot, now=now)
    for ev in events:
        tracker.record_signal(ev, now)
    tracker.observe(_snapshot_prices(snapshot), now)
    return events


# ── 全量记录入库缓冲（每 15 秒或满 200 条批量写 MySQL，避免 3s 轮询频繁建连）──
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
        _record_buf_at = _time.time()
        return True
    if (not force and len(_record_buf) < _RECORD_FLUSH_MAX
            and _time.time() - _record_buf_at < _RECORD_FLUSH_SECONDS):
        return True
    batch = _record_buf
    try:
        from app.services import fast_rise_store
        ok = fast_rise_store.save_events("cn", _record_buf_day, batch, currency="CNY")
    except Exception as exc:  # noqa: BLE001
        logger.debug("[速涨] 全量记录入库异常: %s", exc)
        ok = False
    if ok:
        _record_buf = []
        _record_buf_at = _time.time()
        return True
    if len(batch) > _RECORD_BUF_CAP:
        _record_buf = batch[-_RECORD_BUF_CAP:]
    _record_buf_at = _time.time()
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


def get_monitor(data_dir: Path) -> FastRiseMonitor:
    global _monitor
    if _monitor is None or _monitor.data_dir != Path(data_dir):
        _monitor = FastRiseMonitor(Path(data_dir))
    return _monitor


def evaluate(snapshot: pl.DataFrame, data_dir: Path, *,
             now: datetime | None = None) -> list[dict]:
    """便捷入口；异常由调用方兜底。全量 >=2% 候选记录入缓冲批量落库，
    推送事件及 +5/+30 分钟结果写 JSONL。"""
    now = now or datetime.now().astimezone()
    monitor = get_monitor(data_dir)
    events = monitor.evaluate(snapshot, now=now)
    try:
        records = monitor.pop_records()
        if records:
            _queue_records(records, now)
        else:
            _flush_records()
        # 收盘后强制落库，避免最后 15 秒内的尾盘记录滞留在内存
        if now.time() >= time(15, 0, 0):
            _flush_records(force=True)
    except Exception as exc:  # noqa: BLE001 - 入库失败不影响实盘信号
        logger.debug("[速涨] 全量记录入缓冲异常: %s", exc)
    try:
        tracker = _get_outcome_tracker(Path(data_dir))
        for ev in events:
            tracker.record_signal(ev, now)
        tracker.observe(_snapshot_prices(snapshot), now)
    except Exception as exc:  # noqa: BLE001 - 结果记录失败不影响实盘信号
        logger.debug("[速涨] 信号结果记录异常: %s", exc)
    return events
