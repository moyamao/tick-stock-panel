"""跨市场情绪评分 — 统一六维骨架 + 历史分位计分 + 按交易日落库。

为什么不再用三套口径 (2026-12-28 重构):
  - 旧实现里 A 股走 `emotion_score.py` (可配置六维: 指数/赚钱/量能/投机/抗跌/主线),
    港美各自在前端 `HkMarket.tsx` / `UsMarket.tsx` 里硬编码 (指数/广度/量能/风险偏好/
    抗跌/动量)。同一套标签与雷达图, 但维度语义、子项权重、归一化区间、量能口径全不
    一样 —— A 股「抗跌」有强跌占比子项, 港美只看下跌占比; A 股「主线」取当日最强概念
    最大值恒在高位; 港股恒科既进指数均权又进风险偏好被扣两次; 美股半日市量能按全天
    算直接 0 分。结果就是港股 -2.56% 普跌日与 A 股 -0.1% 震荡日只差 27 分。
  - 现在三市场共用**同一套六维骨架与权重**, 子项原始值都改成百分数 / 倍数 / 百分点
    等同一量纲, 口径逐项对齐:
        指数     宽基指数当日涨跌 (A 股=上证 / 港股=恒指 / 美股=标普500)   [-2.5, +2.5]%
        广度     上涨占比 0.5 + 平均涨跌 0.3 + 中位涨跌 0.2
        量能     成交额(量) ÷ 近 63 日中位                             [0.5, 1.5]×
        风险偏好 成长/小盘 − 宽基 (创业板−上证 / 恒科−恒指 / 罗素2000−标普) [-2, +2]pct
        抗跌(逆) 下跌占比 0.55 + 强跌占比(≤-3%) 0.45
        动量     A 股=涨停家数 0.6 + 封板率 0.4; 港美=大中盘涨跌榜中点   [-8, +8]%
    每个指数只进入一个维度 (宽基进「指数」, 成长/小盘只进「风险偏好」), 不再重复计分。

计分 — 历史分位优先, 冷启动退回统一绝对区间:
  - 子项原始值按**该市场自身**过去 250 个交易日的分位映射 0..100; 分位天然抗饱和
    (A 股放量占比 20% 撞上限、主线取 max 恒高的问题不再存在), 且每个市场都与自身
    历史比, 得到的分数可以直接跨市场横比。
  - 历史不足 MIN_HISTORY(=60) 个交易日时, 退回各子项的**统一绝对区间** (fallback)。
    三市场用同一套区间, 冷启动期间仍可横比; 攒够天数后各市场切到分位基准并逐日
    平滑过渡 (basis 字段会标明当前基准, 前端展示)。
  - 档位阈值沿用 70 / 55 / 45 / 30 (强势/偏暖/震荡/偏冷/冰点): 总分是 6 个维度的
    均值, 每个维度本身已近似均匀分布, 均值近似钟形 (sd≈12), 按 70/55/45/30 切出来
    大约是 5% / 28% / 33% / 28% / 5%, 比 80/60/40/20 更贴合档位语义 (后者会让
    「强势」一年只出现一两天)。

落盘:
  - `data/market_emotion/history.json`: `{market: [{date, metrics, score, label, dims,
    basis, updated_at}, ...]}` 按日期升序, 同日覆盖 (盘中每次请求更新, 收盘后最后一次
    即当日终值), 上限 _MAX_RECORDS 条。
  - 计算分位时只用**早于当前数据日期**的记录, 所以当天反复请求分数稳定, 且回看历史
    日期 (A 股 as_of) 时不会被之后的记录污染。

消费方:
  - `market_overview_builder` (A 股总览), `hk_market.overview`, `us_market.overview`
    把结果挂到 overview 的 `emotion` 字段;
  - `api/market_emotion.py` 汇总三市场最新快照, 供首页「多市场情绪条」;
  - `jobs/daily_pipeline.py` 收盘后各抓一次, 保证没开页面也能逐日积累历史。
"""
from __future__ import annotations

import json
import logging
import math
import threading
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

MARKETS: tuple[str, ...] = ("cn", "hk", "us")
MARKET_LABELS: dict[str, str] = {"cn": "A股", "hk": "港股", "us": "美股"}

NEUTRAL = 50
MIN_HISTORY = 60        # 少于这么多个交易日 → 退回绝对区间基准
WINDOW = 250            # 分位样本窗口 (近一年交易日)
MAX_RECORDS = 320       # 落盘保留上限 (WINDOW + 余量)
DIM_KEYS: tuple[str, ...] = ("index", "breadth", "volume", "risk", "resilience", "momentum")
DIM_LABELS: dict[str, str] = {
    "index": "指数",
    "breadth": "广度",
    "volume": "量能",
    "risk": "风险偏好",
    "resilience": "抗跌",
    "momentum": "动量",
}

# 档位: (阈值键, 展示名) — 从高到低匹配; 阈值沿用旧口径 70/55/45/30
LABELS: tuple[tuple[str, str], ...] = (
    ("strong", "强势"),
    ("warm", "偏暖"),
    ("neutral", "震荡"),
    ("cold", "偏冷"),
)
FALLBACK_LABEL = "冰点"
THRESHOLDS: dict[str, float] = {"strong": 70, "warm": 55, "neutral": 45, "cold": 30}

_HISTORY_REL = "market_emotion/history.json"
_FLUSH_INTERVAL = 20.0  # 盘中高频请求时落盘节流, 进程退出/跨日时最后一次会写入


def _term(key: str, label: str, weight: float, low: float, high: float, kind: str) -> dict:
    return {"key": key, "label": label, "weight": weight, "low": low, "high": high, "kind": kind}


# 三市场共用骨架: 同一维度 → 同一批子项 key / 权重 / 绝对区间 (单位已统一)
_BREADTH_TERMS = [
    _term("up_pct", "上涨占比", 0.50, 20, 80, "pct"),
    _term("avg_pct", "平均涨跌", 0.30, -2.5, 2.5, "pct_signed"),
    _term("median_pct", "中位涨跌", 0.20, -2.5, 2.5, "pct_signed"),
]
_RESILIENCE_TERMS = [
    _term("down_pct", "下跌占比", 0.55, 20, 80, "pct"),
    _term("strong_down_pct", "强跌占比(≤-3%)", 0.45, 1, 12, "pct"),
]


def _profile(market: str) -> list[tuple[str, bool, list[dict]]]:
    """(dim_key, invert, terms) — 维度顺序固定为 DIM_KEYS。"""
    if market == "cn":
        index_term = _term("avg_index_pct", "上证指数涨跌", 1.0, -2.5, 2.5, "pct_signed")
        risk_term = _term("risk_diff", "创业板−上证", 1.0, -2, 2, "pp")
        vol_label = "成交额 / 63日中位"
        mom_terms = [
            _term("limit_up", "涨停家数", 0.6, 5, 90, "count"),
            _term("seal_rate", "封板率", 0.4, 30, 85, "pct"),
        ]
    elif market == "hk":
        index_term = _term("avg_index_pct", "恒生指数涨跌", 1.0, -2.5, 2.5, "pct_signed")
        risk_term = _term("risk_diff", "恒生科技−恒指", 1.0, -2, 2, "pp")
        vol_label = "成交额 / 63日中位"
        mom_terms = [_term("mid_pct", "大中盘涨跌榜中点", 1.0, -8, 8, "pct_signed")]
    elif market == "us":
        index_term = _term("avg_index_pct", "标普500涨跌", 1.0, -2.5, 2.5, "pct_signed")
        risk_term = _term("risk_diff", "罗素2000−标普500", 1.0, -2, 2, "pp")
        vol_label = "成交量 / 63日中位"
        mom_terms = [_term("mid_pct", "大中盘涨跌榜中点", 1.0, -8, 8, "pct_signed")]
    else:
        raise ValueError(f"unknown market: {market}")
    return [
        ("index", False, [index_term]),
        ("breadth", False, list(_BREADTH_TERMS)),
        ("volume", False, [_term("vol_ratio", vol_label, 1.0, 0.5, 1.5, "ratio")]),
        ("risk", False, [risk_term]),
        ("resilience", True, list(_RESILIENCE_TERMS)),
        ("momentum", False, mom_terms),
    ]


# 每个市场的基准指数 / 风险偏好两端 (只用于 metrics_from_overview 取值)
_BENCH_GROWTH: dict[str, tuple[str, str]] = {
    "cn": ("000001.SH", "399006.SZ"),
    "hk": ("HSI", "HSTECH"),
    "us": ("SPX", "IWM"),
}


# ===== 基础工具 =====

def _finite(v: Any) -> float | None:
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _norm_date(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()[:10].replace("/", "-")
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        return text
    return None


def _norm_metric_map(metrics: dict | None) -> dict[str, float]:
    out: dict[str, float] = {}
    if not isinstance(metrics, dict):
        return out
    for key, raw in metrics.items():
        v = _finite(raw)
        if v is not None:
            out[str(key)] = round(v, 4)
    return out


def _linear_score(value: float, low: float, high: float) -> int:
    if high <= low:
        return NEUTRAL
    return max(0, min(100, round((value - low) / (high - low) * 100)))


def _percentile_score(samples: list[float], value: float) -> int:
    """value 在 samples 中的分位 (0..100), 并列取中位秩 (并列多的指标如涨停家数不会被推到两端)."""
    n = len(samples)
    if n == 0:
        return NEUTRAL
    eps = 1e-9
    below = sum(1 for x in samples if x < value - eps)
    equal = sum(1 for x in samples if abs(x - value) <= eps)
    pct = (below + 0.5 * equal) / n * 100.0
    return int(max(0.0, min(100.0, round(pct))))


def _fmt_value(term: dict, v: float | None) -> str:
    if v is None:
        return "—"
    kind = term["kind"]
    if kind == "pct_signed":
        return f"{v:+.2f}%"
    if kind == "pct":
        return f"{v:.1f}%"
    if kind == "ratio":
        return f"{v:.2f}×"
    if kind == "pp":
        return f"{v:+.2f}pct"
    return f"{v:.0f} 家"


def _fmt_range(term: dict) -> str:
    lo, hi, kind = term["low"], term["high"], term["kind"]
    if kind == "pct_signed":
        return f"{lo:+.1f}% ~ {hi:+.1f}%"
    if kind == "pct":
        return f"{lo:.0f}% ~ {hi:.0f}%"
    if kind == "ratio":
        return f"{lo:.2f} ~ {hi:.2f}×"
    if kind == "pp":
        return f"{lo:+.1f} ~ {hi:+.1f}pct"
    return f"{lo:.0f} ~ {hi:.0f} 家"


def label_of(score: float, thresholds: dict | None = None) -> str:
    th = thresholds or THRESHOLDS
    for key, name in LABELS:
        if score >= th.get(key, 0):
            return name
    return FALLBACK_LABEL


# ===== 持久化 (进程内缓存 + 原子落盘 + 节流) =====

_LOCK = threading.RLock()
_STATE: dict[str, list[dict]] | None = None
_STATE_MTIME: float | None = None
_DIRTY = False
_LAST_FLUSH = 0.0


def _mark_dirty() -> None:
    global _DIRTY
    _DIRTY = True


def _history_path() -> Path | None:
    try:
        from app.config import settings

        return settings.data_dir / _HISTORY_REL
    except Exception:  # noqa: BLE001 - 测试/无配置环境降级为纯内存
        return None


def _read_file(path: Path | None) -> dict[str, list[dict]]:
    state: dict[str, list[dict]] = {m: [] for m in MARKETS}
    if path is None:
        return state
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return state
    if not isinstance(raw, dict):
        return state
    for market in MARKETS:
        recs = raw.get(market)
        if not isinstance(recs, list):
            continue
        clean: list[dict] = []
        for rec in recs:
            if not isinstance(rec, dict):
                continue
            d = _norm_date(rec.get("date"))
            metrics = rec.get("metrics")
            if not d or not isinstance(metrics, dict):
                continue
            clean.append({
                "date": d,
                "metrics": _norm_metric_map(metrics),
                "score": int(_finite(rec.get("score")) if _finite(rec.get("score")) is not None else NEUTRAL),
                "label": str(rec.get("label") or label_of(_finite(rec.get("score")) or NEUTRAL)),
                "dims": rec.get("dims") if isinstance(rec.get("dims"), dict) else {},
                "basis": rec.get("basis"),
                "updated_at": rec.get("updated_at"),
            })
        clean.sort(key=lambda r: r["date"])
        state[market] = clean[-MAX_RECORDS:]
    return state


def _file_mtime(path: Path | None) -> float | None:
    if path is None:
        return None
    try:
        return path.stat().st_mtime
    except OSError:
        return None


def _state() -> dict[str, list[dict]]:
    global _STATE, _STATE_MTIME
    path = _history_path()
    mtime = _file_mtime(path)
    if _STATE is None or (path is not None and mtime != _STATE_MTIME):
        _STATE = _read_file(path)
        _STATE_MTIME = mtime
    return _STATE


def _write_file(path: Path | None, state: dict[str, list[dict]]) -> None:
    if path is None:
        return
    try:
        if not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
        tmp.replace(path)
    except OSError as exc:
        logger.debug("market_emotion history save skipped: %s", exc)


def flush(force: bool = True) -> None:
    """把内存历史写盘。force=False 时按 _FLUSH_INTERVAL 节流。"""
    global _DIRTY, _LAST_FLUSH, _STATE_MTIME
    with _LOCK:
        if not _DIRTY:
            return
        now = time.time()
        if not force and now - _LAST_FLUSH < _FLUSH_INTERVAL:
            return
        path = _history_path()
        _write_file(path, _STATE or {m: [] for m in MARKETS})
        _DIRTY = False
        _LAST_FLUSH = now
        _STATE_MTIME = _file_mtime(path)


def _reset_for_tests() -> None:
    """清空进程内缓存 (测试用: 切换临时目录后重新读盘)。"""
    global _STATE, _STATE_MTIME, _DIRTY, _LAST_FLUSH
    with _LOCK:
        _STATE = None
        _STATE_MTIME = None
        _DIRTY = False
        _LAST_FLUSH = 0.0


# ===== 计分 =====

def _score(market: str, metrics: dict[str, float], prior: list[dict]) -> dict:
    """用 prior (早于当前数据日期的历史记录) 给 metrics 打分。"""
    profile = _profile(market)
    window = prior[-WINDOW:]
    history_days = len(prior)

    # 每个子项的样本序列 (缺值的日期跳过, 不补 0)
    samples: dict[str, list[float]] = {}
    for _, _, terms in profile:
        for term in terms:
            key = term["key"]
            vals: list[float] = []
            for rec in window:
                v = _finite((rec.get("metrics") or {}).get(key))
                if v is not None:
                    vals.append(v)
            samples[key] = vals

    radar: list[dict] = []
    dims: list[dict] = []
    detail: list[dict] = []
    used_pct = 0
    used_range = 0

    for dim_key, invert, terms in profile:
        term_details: list[dict] = []
        acc = 0.0
        total_w = 0.0
        for term in terms:
            key = term["key"]
            v = _finite(metrics.get(key))
            if v is None:
                continue
            vals = samples.get(key) or []
            if len(vals) >= MIN_HISTORY:
                score = _percentile_score(vals, v)
                range_text = f"近{len(vals)}日分位"
                used_pct += 1
            else:
                score = _linear_score(v, term["low"], term["high"])
                range_text = _fmt_range(term)
                used_range += 1
            w = max(0.0, float(term.get("weight") or 0))
            if w <= 0:
                continue
            acc += score * w
            total_w += w
            term_details.append({
                "key": key,
                "label": term["label"],
                "weight": round(w, 4),
                "score": score,
                "value": v,
                "value_text": _fmt_value(term, v),
                "range_text": range_text,
            })
        if total_w > 0:
            raw_val = round(acc / total_w)
            value = 100 - raw_val if invert else raw_val
        else:
            value = NEUTRAL

        label = DIM_LABELS[dim_key]
        radar.append({"key": dim_key, "label": label, "value": value})
        dims.append({"key": dim_key, "label": label, "value": value, "weight": 1.0, "invert": invert})
        detail.append({
            "key": dim_key,
            "label": label,
            "value": value,
            "weight": 1.0,
            "invert": invert,
            "terms": term_details,
        })

    score = round(sum(d["value"] for d in dims) / len(dims)) if dims else NEUTRAL
    if used_pct and used_range:
        basis = "percentile" if used_pct >= used_range else "range"
    else:
        basis = "percentile" if used_pct else "range"
    return {
        "score": score,
        "label": label_of(score),
        "radar": radar,
        "dimensions": detail,
        "thresholds": dict(THRESHOLDS),
        "basis": basis,
        "history_days": history_days,
        "min_history": MIN_HISTORY,
    }


def _upsert(records: list[dict], date_str: str, metrics: dict[str, float], result: dict, updated_at: str) -> bool:
    rec = {
        "date": date_str,
        "metrics": metrics,
        "score": result["score"],
        "label": result["label"],
        "dims": {d["key"]: d["value"] for d in result["dimensions"]},
        "basis": result["basis"],
        "updated_at": updated_at,
    }
    for idx in range(len(records) - 1, -1, -1):
        old = records[idx]
        if old["date"] != date_str:
            continue
        if (
            old.get("metrics") == rec["metrics"]
            and old.get("score") == rec["score"]
            and old.get("basis") == rec["basis"]
        ):
            return False
        records[idx] = rec
        return True
    records.append(rec)
    records.sort(key=lambda r: r["date"])
    if len(records) > MAX_RECORDS:
        del records[: len(records) - MAX_RECORDS]
    return True


def evaluate(market: str, metrics: dict | None, data_date: Any, *, persist: bool = True) -> dict | None:
    """按市场口径给当日指标打分并落库 (同日覆盖)。

    Args:
        market: "cn" | "hk" | "us"
        metrics: 原始指标 (metrics_cn / metrics_from_overview 的输出)
        data_date: 数据所属交易日 (date / iso 字符串)
        persist: False 时只算不写 (测试或纯展示)
    Returns:
        与旧 emotion_score.compute 同形 (+ basis/history_days/data_date/prev_close/delta);
        没有任何可用指标时返回 None, 调用方应把 emotion 置空而不是画一个假的中性分。
    """
    if market not in MARKETS:
        raise ValueError(f"unknown market: {market}")
    clean = _norm_metric_map(metrics)
    if not clean:
        return None
    date_str = _norm_date(data_date)
    updated_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

    with _LOCK:
        state = _state()
        records = state[market]
        prior = [r for r in records if date_str is None or r["date"] < date_str]
        result = _score(market, clean, prior)
        prev_score = prior[-1]["score"] if prior else None
        if date_str and persist:
            # 回看历史日期时 prior 只取更早的记录; 写入后立即返回
            changed = _upsert(records, date_str, clean, result, updated_at)
            if changed:
                _mark_dirty()
                flush(force=False)
            # 展示用的历史天数含当日已落盘记录, 与 snapshot/首页情绪条口径一致
            result = {**result, "history_days": sum(1 for r in records if r["date"] <= date_str)}
        result = {
            **result,
            "data_date": date_str,
            "prev_close": prev_score,
            "delta": None if prev_score is None else result["score"] - prev_score,
            "updated_at": updated_at,
        }
    return result


# ===== 各市场指标构造 =====

def _pace_ratio(volume: dict | None) -> float | None:
    """量能倍数: 优先用日内曲线折算后的节奏倍数; 曲线不可用且盘中时按已过时段线性折算
    (与旧港股前端口径一致); 收盘后直接是「全天 ÷ 中位」。
    """
    if not isinstance(volume, dict):
        return None
    ratio = _finite(volume.get("avg_ratio"))
    if ratio is None:
        return None
    if volume.get("pace_basis") == "curve":
        return ratio
    pct = _finite(volume.get("session_pct"))
    if pct is not None and 0 < pct < 99.5:
        return max(0.3, min(3.0, ratio / (pct / 100.0)))
    return ratio


def _latest_bar_date(volume: dict | None) -> str | None:
    if not isinstance(volume, dict):
        return None
    dates = [
        _norm_date(it.get("date"))
        for it in (volume.get("items") or [])
        if isinstance(it, dict)
    ]
    dates = [d for d in dates if d]
    return max(dates) if dates else None


def _index_change(indices: list[dict] | None, code: str) -> float | None:
    for tile in indices or []:
        if not isinstance(tile, dict):
            continue
        if str(tile.get("code") or tile.get("symbol") or "") == code:
            return _finite(tile.get("change_pct"))
    return None


def metrics_cn(
    *,
    indices: list[dict] | None,
    breadth: dict | None,
    vol_ratio: float | None,
    limit: dict | None,
) -> dict:
    """A 股原始指标 (breadth 的 avg_pct/median_pct 需已换算成百分数)。"""
    b = breadth or {}
    bench_code, growth_code = _BENCH_GROWTH["cn"]
    bench = _index_change(indices, bench_code)
    growth = _index_change(indices, growth_code)
    out: dict[str, Any] = {
        "avg_index_pct": bench,
        "risk_diff": None if bench is None or growth is None else growth - bench,
        "up_pct": _finite(b.get("up_pct")),
        "down_pct": _finite(b.get("down_pct")),
        "avg_pct": _finite(b.get("avg_pct")),
        "median_pct": _finite(b.get("median_pct")),
        "strong_down_pct": _finite(b.get("strong_down_pct")),
        "vol_ratio": _finite(vol_ratio),
        "limit_up": _finite((limit or {}).get("limit_up")),
        "seal_rate": _finite((limit or {}).get("seal_rate")),
    }
    return {k: v for k, v in out.items() if v is not None}


def metrics_from_overview(market: str, body: dict) -> tuple[dict, str | None]:
    """港股 / 美股 overview body → (metrics, data_date)。"""
    if market not in ("hk", "us"):
        raise ValueError(f"metrics_from_overview only supports hk/us: {market}")
    indices = body.get("indices") or []
    breadth = body.get("breadth") or {}
    volume = body.get("volume_stats") or {}
    sample = body.get("sentiment") or {}

    bench_code, growth_code = _BENCH_GROWTH[market]
    bench = _index_change(indices, bench_code)
    growth = _index_change(indices, growth_code)

    total = _finite(breadth.get("total")) or 0.0
    up_pct = _finite(breadth.get("up_pct"))
    down = _finite(breadth.get("down"))
    down_pct = breadth.get("down_pct")
    down_pct = _finite(down_pct)
    if down_pct is None and total > 0 and down is not None:
        down_pct = down / total * 100.0
    strong_down = _finite(breadth.get("strong_down"))
    strong_down_pct = strong_down / total * 100.0 if total > 0 and strong_down is not None else None

    data_date = _latest_bar_date(volume)
    if not data_date:
        market_state = body.get("market") or {}
        if market == "hk":
            stamp = None
            for tile in indices:
                if isinstance(tile, dict) and tile.get("quote_time"):
                    stamp = _norm_date(tile.get("quote_time"))
                    if stamp:
                        break
            data_date = stamp or _norm_date(market_state.get("hk_date"))
        else:
            stamp = None
            for tile in indices:
                if isinstance(tile, dict) and _finite(tile.get("quote_ts")) is not None:
                    try:
                        stamp = datetime.fromtimestamp(float(tile["quote_ts"]), _us_tz()).date().isoformat()
                        break
                    except (OSError, OverflowError, ValueError):
                        continue
            data_date = stamp or _norm_date(market_state.get("et_date"))

    out: dict[str, Any] = {
        "avg_index_pct": bench,
        "risk_diff": None if bench is None or growth is None else growth - bench,
        "up_pct": up_pct,
        "down_pct": down_pct,
        "avg_pct": _finite(breadth.get("avg_pct")),
        "median_pct": _finite(breadth.get("median_pct")),
        "strong_down_pct": strong_down_pct,
        "vol_ratio": _pace_ratio(volume),
        "mid_pct": _finite(sample.get("mid_pct")),
    }
    # 美股半日市 (感恩节次日/平安夜/7月3日): 全天量天生只有半日, 折算后仍系统性偏低,
    # 量能维置空取中性 50, 不拿半日市去判「缩量」。
    if market == "us" and data_date and is_us_early_close(data_date):
        out["vol_ratio"] = None
    return {k: v for k, v in out.items() if v is not None}, data_date


# ===== 美股半日市日历 (us_market.volume_stats 也复用) =====

def is_us_early_close(day: str | date | None) -> bool:
    """纽交所 13:00 ET 提前收盘日 (规则+日历规则, 不含临时休市):
    - 感恩节 (11 月第 4 个周四) 次日「黑色星期五」;
    - 12 月 24 日 (周一~周四; 若平安夜是周五则圣诞在周六, 当天全天休市);
    - 7 月 3 日 (周一~周四; 若落在周五则 7 月 4 日在周六, 当天全天休市)。
    """
    d = day if isinstance(day, date) else None
    if d is None:
        text = _norm_date(day)
        if not text:
            return False
        try:
            d = date.fromisoformat(text)
        except ValueError:
            return False
    if d.weekday() >= 5:
        return False
    if d.month == 11:
        fourth_thursday = [n for n in range(1, 31) if date(d.year, 11, n).weekday() == 3][3]
        if d.day == fourth_thursday + 1:
            return True
    if d.month == 12 and d.day == 24 and d.weekday() <= 3:
        return True
    if d.month == 7 and d.day == 3 and d.weekday() <= 3:
        return True
    return False


def _us_tz():
    try:
        from zoneinfo import ZoneInfo

        return ZoneInfo("America/New_York")
    except Exception:  # noqa: BLE001
        from datetime import timedelta

        return timezone(timedelta(hours=-5))


# ===== 快照 (首页多市场情绪条 / API) =====

def snapshot(market: str) -> dict | None:
    if market not in MARKETS:
        return None
    with _LOCK:
        records = list(_state()[market])
    if not records:
        return None
    latest = records[-1]
    prev = records[-2] if len(records) >= 2 else None
    prev_score = prev["score"] if prev else None
    return {
        "market": market,
        "market_label": MARKET_LABELS[market],
        "date": latest["date"],
        "score": latest["score"],
        "score_label": latest["label"],
        "prev_close": prev_score,
        "delta": None if prev_score is None else latest["score"] - prev_score,
        "basis": latest.get("basis") or "range",
        "history_days": len(records),
        "min_history": MIN_HISTORY,
        "updated_at": latest.get("updated_at"),
    }


def capture_market(market: str, *, repo=None, quote_service=None, depth_service=None) -> dict | None:
    """抓一次该市场最新总览并落盘情绪快照 (调度任务 / 首页后台刷新用)。

    失败只记日志返回 None —— 情绪历史缺一天不影响看盘。A 股走完整总览构建
    (会顺带把当天记录写进 history), 港美走各自 overview()。
    """
    try:
        if market == "cn":
            from app.services.market_overview_builder import build_market_overview

            body = build_market_overview(repo, quote_service, depth_service)
            flush()
            return body.get("emotion")
        if market == "hk":
            from app.services import hk_market

            emotion = hk_market.overview().get("emotion")
            flush()
            return emotion
        if market == "us":
            from app.services import us_market

            emotion = us_market.overview().get("emotion")
            flush()
            return emotion
    except Exception as exc:  # noqa: BLE001 - 抓取失败不影响其余任务
        logger.warning("market_emotion capture %s failed: %s", market, exc)
        return None
    return None


def overview() -> dict:
    """三市场最新情绪快照 (按 cn/hk/us 顺序)。"""
    items = [snap for snap in (snapshot(m) for m in MARKETS) if snap is not None]
    bases = {it["basis"] for it in items}
    return {
        "markets": items,
        "basis": "percentile" if bases == {"percentile"} else "range",
        "min_history": MIN_HISTORY,
        "window": WINDOW,
        "thresholds": dict(THRESHOLDS),
    }
