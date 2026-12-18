import { useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { BarChart3, Loader2, RefreshCw, Sparkles } from 'lucide-react'
import { api, type HkBar, type HkFastRiseStatus, type HkIndexMa, type HkIndexTile, type HkOverview, type HkQuoteRow, type EmotionDimensionDetail, type EmotionTermDetail } from '@/lib/api'
import { QK } from '@/lib/queryKeys'
import { PageHeader } from '@/components/PageHeader'
import { LightweightDaily } from '@/components/charts/LightweightDaily'
import { UsIntradayChart } from '@/components/charts/UsIntraday'
import { BreadthBar, DistributionBars, EmotionRadar } from '@/components/dashboard/widgets'
import { fmtIndexPct, fmtPrice, MiniMetric, pctClass, scoreColor, SectionTitle } from '@/components/dashboard/shared'
import type { OHLC } from '@/lib/chart-types'

type RankTab = 'gainers' | 'losers' | 'turnover' | 'volume'
/** 左侧列表卡片的页签: 四个榜单 + 速涨监控 (同宽同高, 共用一个表区) */
type ListTab = RankTab | 'fast_rise'
type ViewMode = 'intraday' | 'daily'

const TABS: { id: ListTab; label: string }[] = [
  { id: 'gainers', label: '涨幅榜' },
  { id: 'losers', label: '跌幅榜' },
  { id: 'turnover', label: '成交额榜' },
  { id: 'volume', label: '成交量榜' },
  { id: 'fast_rise', label: '速涨' },
]

const RANGES = [90, 180, 365] as const

/** 后端 errors 的键是英文字段名, 这里翻成卡片名 —— 报错要指得着具体是哪个区块。 */
const BLOCK_LABELS: Record<string, string> = {
  indices: '四大指数',
  gainers: '涨幅榜',
  losers: '跌幅榜',
  turnover: '成交额榜',
  volume: '成交量榜',
  sentiment: '情绪雷达',
  volume_stats: '成交额对比',
  activity: '换手/量比',
  dispatch: '加权等权背离',
  volatility: '波动率',
  fear_greed: '情绪指数',
  index_ma: '指数均线',
  constituent: '成分广度',
  position: '52周位置',
}

/** 港元成交额: 东财港股 f6 单位就是港元, 用中文习惯的亿/万缩写。 */
function fmtHkd(v: number | null | undefined) {
  if (v == null || !Number.isFinite(v)) return '—'
  if (v >= 1e8) return `${(v / 1e8).toFixed(2)}亿`
  if (v >= 1e4) return `${(v / 1e4).toFixed(0)}万`
  return v.toFixed(0)
}

function fmtShares(v: number | null | undefined) {
  if (v == null || !Number.isFinite(v)) return '—'
  if (v >= 1e9) return `${(v / 1e9).toFixed(2)}B`
  if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M`
  if (v >= 1e3) return `${(v / 1e3).toFixed(1)}K`
  return v.toFixed(0)
}

function toOHLC(bars: HkBar[]): OHLC[] {
  return bars
    .filter(b => b && b.date && Number.isFinite(b.close))
    .map(b => ({
      date: b.date.slice(0, 10),
      open: Number(b.open ?? b.close),
      high: Number(b.high ?? b.close),
      low: Number(b.low ?? b.close),
      close: Number(b.close),
      volume: Number(b.volume ?? 0),
    }))
}

/** 港股情绪六维 (0-100)。
 *
 * 语义对齐 A 股/美股看板, 按港股可得字段本地化:
 *   指数     — 四大指数平均涨跌幅                      [-2.5, +2.5]%
 *   广度     — 上涨占比 (仅当日有成交标的)              [20, 80]%    (对应「赚钱」)
 *   量能     — 指数成交额 ÷ 近63日中位额 (按已过时段折算) [0.5, 1.5]× (1.0× 为中性)
 *   风险偏好 — 恒生科技 涨幅 − 恒生指数 涨幅            [-2, +2]pct  (科技跑赢 = risk-on)
 *   抗跌     — 下跌占比 (逆向维度)                      [10, 90]%
 *   动量     — 大中盘涨跌榜中点 (剔微盘)                [-8, +8]%    (对应「主线」)
 * 六维等权, 总分取均值 —— 与 A 股/美股默认等权口径一致, 但绝对分不可跨市场比较。
 *
 * 广度与抗跌同分布两个切面 (与美股页同款已知问题), 保留六维现状便于三市场对读。
 *
 * 「动量」用的不是 rankings 里的原始榜单: 港股涨幅榜头部同样被细价股占满,
 * 后端会先按市值 ≥20 亿港元、成交额 ≥2000 万港元过滤再取中位数。
 */
function scaleTo(v: number | null, low: number, high: number): number | null {
  if (v == null || !Number.isFinite(v)) return null
  return Math.round(Math.min(100, Math.max(0, ((v - low) / (high - low)) * 100)))
}

function meanPct(rows: HkQuoteRow[], n = 10): number | null {
  const vals = rows.slice(0, n)
    .map(r => r.change_pct)
    .filter((v): v is number => v != null && Number.isFinite(v))
  if (!vals.length) return null
  return vals.reduce((a, b) => a + b, 0) / vals.length
}

function mean(vals: number[]): number | null {
  return vals.length ? vals.reduce((a, b) => a + b, 0) / vals.length : null
}

/** 情绪标签沿用后端 A 股口径 (70/55/45/30), 文案一致便于跨页对读。 */
function sentimentLabel(score: number): string {
  if (score >= 70) return '强势'
  if (score >= 55) return '偏暖'
  if (score >= 45) return '震荡'
  if (score >= 30) return '偏冷'
  return '冰点'
}

/** 单指标 → 子项明细; 缺失按 50 分 (中性) 计入, 与后端 NEUTRAL 语义一致。 */
function usTerm(
  key: string, label: string, value: number | null,
  low: number, high: number, valueText: string,
): EmotionTermDetail {
  return {
    key,
    label,
    weight: 1,
    score: scaleTo(value, low, high) ?? 50,
    value,
    value_text: valueText,
    range_text: `${low} ~ ${high}`,
  }
}

/** 各维只含一个子项, 维度分即子项分; invert 维度取 100−x (越高盘面越差)。
 *  weight 记 1 (等权)，与 A 股六维一致 —— 悬停浮层会显示该值，分数里不用它。 */
function usDimension(
  key: string, label: string, term: EmotionTermDetail, invert = false,
): EmotionDimensionDetail {
  return {
    key,
    label,
    value: invert ? 100 - term.score : term.score,
    weight: 1,
    invert,
    terms: [term],
  }
}

function computeSentiment(
  o: HkOverview | undefined,
): { score: number; label: string; radar: { key: string; label: string; value: number }[]; dimensions: EmotionDimensionDetail[] } | null {
  if (!o) return null

  const idxAvg = mean(
    o.indices.map(t => t.change_pct).filter((v): v is number => v != null && Number.isFinite(v)),
  )

  const upPct = o.breadth?.up_pct ?? null
  const downPct = o.breadth && o.breadth.total > 0
    ? (o.breadth.down / o.breadth.total) * 100
    : null

  // 量能: 后端有日内成交额占比曲线时 avg_ratio 已是节奏倍数 (pace_basis='curve'),
  // 直接用; 曲线不可用时才退回「累计 ÷ 中位额」按已过时段线性折算。
  const curveVol = o.volume_stats?.pace_basis === 'curve'
  const rawVolRatio = o.volume_stats?.avg_ratio ?? null
  const sessionPct = o.volume_stats?.session_pct ?? null
  const volRatio = curveVol || !(sessionPct != null && sessionPct > 0 && sessionPct < 99.5)
    ? rawVolRatio
    : rawVolRatio != null
      ? Math.min(3, Math.max(0.3, rawVolRatio / (sessionPct / 100)))
      : null

  const hsi = o.indices.find(t => t.code === 'HSI')?.change_pct
  const hstech = o.indices.find(t => t.code === 'HSTECH')?.change_pct
  const riskDiff = hsi != null && hstech != null ? hstech - hsi : null

  const gain = meanPct(o.rankings.gainers ?? [])
  const lose = meanPct(o.rankings.losers ?? [])
  // 「动量」必须用后端过滤微盘后的取样: 原始涨幅榜前 10 均值会被市值几千万的妖股
  // 拉到 +60% 以上 (实测), 直接取用会让这一维永远顶格, 失去区分度。
  const sample = o.sentiment
  const mid = sample?.mid_pct ?? (gain != null && lose != null ? (gain + lose) / 2 : null)

  // 三项核心数据全缺时不硬算, 避免用 6 个中性 50 分伪装成「震荡」
  if (idxAvg == null && upPct == null && mid == null) return null

  const dimensions: EmotionDimensionDetail[] = [
    usDimension('index', '指数', usTerm(
      'avg_index_pct', '四大指数均涨跌', idxAvg, -2.5, 2.5, idxAvg == null ? '—' : fmtIndexPct(idxAvg),
    )),
    usDimension('breadth', '广度', usTerm(
      'up_pct', '上涨占比', upPct, 20, 80, upPct == null ? '待算' : `${upPct.toFixed(1)}%`,
    )),
    usDimension('volume', '量能', usTerm(
      'vol_ratio', '成交额 / 63日中位', volRatio, 0.5, 1.5,
      volRatio == null ? '—' : `${volRatio.toFixed(2)}×`,
    )),
    usDimension('risk', '风险偏好', usTerm(
      'tech_main', '恒生科技−恒指', riskDiff, -2, 2,
      riskDiff == null ? '—' : `${riskDiff >= 0 ? '+' : ''}${riskDiff.toFixed(2)}pct`,
    )),
    usDimension('resilience', '抗跌', usTerm(
      'down_pct', '下跌占比', downPct, 10, 90, downPct == null ? '待算' : `${downPct.toFixed(1)}%`,
    ), true),
    usDimension('momentum', '动量', usTerm(
      'rank_mid', '大中盘涨跌榜中点', mid, -8, 8,
      mid == null
        ? '—'
        : `${fmtIndexPct(mid)}${sample ? `（${sample.n_gain}/${sample.n_lose}只）` : ''}`,
    )),
  ]

  const score = Math.round(dimensions.reduce((a, d) => a + d.value, 0) / dimensions.length)
  return {
    score,
    label: sentimentLabel(score),
    radar: dimensions.map(d => ({ key: d.key, label: d.label, value: d.value })),
    dimensions,
  }
}

function SentimentCard({ sentiment }: { sentiment: ReturnType<typeof computeSentiment> }) {
  if (!sentiment) {
    return (
      <section className="flex items-center justify-center rounded-card border border-border bg-surface/80 px-4 py-6 text-xs text-muted">
        情绪雷达待算：广度与榜单数据到位后自动出现
      </section>
    )
  }
  const color = scoreColor(sentiment.score)
  return (
    <section
      className="flex h-full flex-col overflow-hidden rounded-card border border-border bg-surface/80 p-1.5"
      style={{ borderColor: `${color}40` }}
    >
      {/* 与 A 股看板同款结构: 标题行 (情绪评分 + 悬停提示) + 大雷达 (分数在中心),
          不再把六维分数摊成底部小格 —— 悬停顶点即可看每维构成, 和 A 股操作一致。 */}
      <SectionTitle
        icon={Sparkles}
        title="情绪雷达"
        hint={`情绪评分 ${sentiment.score} · ${sentiment.label}`}
      />
      <div className="flex flex-1 items-center justify-center">
        {/* w-full 包裹: 组件根节点宽度是 auto, 直接当 flex item 会让 svg 的 w-full 失去参照而塌缩 */}
        <div className="w-full">
          <EmotionRadar
            radar={sentiment.radar}
            score={sentiment.score}
            detail={sentiment.dimensions}
          />
        </div>
      </div>
    </section>
  )
}

function BreadthCard({ breadth }: { breadth: HkOverview['breadth'] | undefined }) {
  if (!breadth) {
    return (
      <section className="flex items-center justify-center gap-1.5 rounded-card border border-border bg-surface/80 px-4 py-6 text-xs text-muted">
        <Loader2 className="h-3 w-3 animate-spin" />
        涨跌家数首次计算需要约 30 次分页请求，稍后自动出现
      </section>
    )
  }
  const ratio = breadth.down > 0 ? breadth.up / breadth.down : null
  const dist = breadth.distribution ?? []
  const strongThreshold = breadth.strong_threshold ?? 3
  return (
    <section
      className="flex h-full flex-col overflow-hidden rounded-card border border-border bg-surface/80 p-1.5"
      title="东财港股主板+创业板（不含 ETF/权证/牛熊证），仅统计当日有成交标的（剔除停牌/零成交），后台每 90s 重算"
    >
      {/* 与 A 股看板「涨跌分布 / 广度」同一套组件和层级:
          8 档直方图 → 左跌右涨宽度条 → 平均/中位涨跌。 */}
      <SectionTitle icon={BarChart3} title="涨跌分布 / 广度" hint={`${breadth.total}只有成交`} />
      {dist.length > 0 && <DistributionBars rows={dist} />}
      <div className="mt-2">
        <BreadthBar data={breadth} />
      </div>
      <div className="mt-2 grid grid-cols-2 gap-1.5">
        <MiniMetric label="平均涨跌" value={fmtIndexPct(breadth.avg_pct)} cls={pctClass(breadth.avg_pct)} />
        <MiniMetric label="中位涨跌" value={fmtIndexPct(breadth.median_pct)} cls={pctClass(breadth.median_pct)} />
      </div>
      <div className="mt-1.5 flex flex-wrap items-center gap-x-2.5 gap-y-0.5 text-[10px] text-secondary">
        <span>
          上涨占比 <span className="font-mono font-semibold text-primary">{breadth.up_pct == null ? '—' : `${breadth.up_pct.toFixed(1)}%`}</span>
        </span>
        <span>
          涨跌比 <span className="font-mono font-semibold text-primary">{ratio == null ? '—' : `${ratio.toFixed(2)}:1`}</span>
        </span>
        {breadth.strong_up != null && breadth.strong_down != null && (
          <span title={`涨跌幅 ≥${strongThreshold}% / ≤−${strongThreshold}% 的个股家数`}>
            强势/弱势{' '}
            <span className="font-mono font-semibold">
              <span className="text-bull">{breadth.strong_up}</span>
              <span className="text-muted">/</span>
              <span className="text-bear">{breadth.strong_down}</span>
            </span>
          </span>
        )}
      </div>
    </section>
  )
}

/** 成交额对比 —— 对应 A 股看板的「量能水位」。
 *
 * 港股拿不到免费的全市场成交额汇总, 用三大指数 (恒指/恒生科技/国企) 各自成交额。
 * 分子分母同源腾讯港股日K (指数行第 8 位 = 万港元, 注意第 5 位是成交额不是股数)。
 * ratio 是「今日累计成交额 ÷ 近 63 个交易日中位成交额」(窗口与 A 股/美股统一),
 * 盘中必然小于 1。有日内成交额占比曲线时 (东财分时 trends2 逐日积累, 取中位),
 * 节奏倍数 = ratio ÷ 该时点典型累计占比; 曲线不可用时退回展示累计比与已过时段。
 */
function VolumeCard({ stats, compact = false }: {
  stats: HkOverview['volume_stats']
  /** 3 列窄卡里三列并排每列只剩 ~90px, 改竖排; 6 列宽卡仍三列并排便于横向对比 */
  compact?: boolean
}) {
  if (!stats || !stats.items.length) {
    return (
      <section className="flex items-center justify-center rounded-lg border border-border bg-surface px-4 py-4 text-xs text-muted">
        成交额对比待算：腾讯港股指数日K未返回成交额样本
      </section>
    )
  }
  const pace = stats.avg_ratio
  const curveOk = stats.pace_basis === 'curve'
  const curveDays = stats.curve?.days_by_index ?? {}
  const curveN = Math.max(0, ...Object.values(curveDays))
  // 节奏倍数映射到条宽: 0.5× 以下空, 1.5× 以上满, 1× 居中
  const barW = (r: number | null) => Math.max(0, Math.min(100, ((r ?? 0) - 0.3) / 1.2 * 100))
  return (
    <section className="flex flex-col rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full">
      <div className="flex flex-wrap items-baseline justify-between gap-x-3">
        <span className="text-[11px] text-muted">
          成交额对比
          <span className="ml-1.5 text-[10px] text-muted/80">vs 近 {stats.baseline_days} 日中位额</span>
        </span>
        <span className="flex items-baseline gap-2 text-[10px] text-muted">
          {pace != null && (
            <span>
              {curveOk ? '节奏' : '累计'}{' '}
              <span className="font-mono font-semibold text-primary">{pace.toFixed(2)}×</span>
            </span>
          )}
          <span>已过时段 {stats.session_pct.toFixed(0)}%</span>
        </span>
      </div>
      <div className={compact ? 'mt-1 flex flex-1 flex-col justify-between' : 'mt-1.5 grid gap-2 sm:grid-cols-3'}>
        {stats.items.map(it => {
          const r = it.pace_ratio ?? it.ratio
          return (
            <div key={it.code} className="rounded bg-elevated/40 px-2 py-1.5">
              <div className="flex items-baseline justify-between gap-2 text-[11px]">
                <span className="truncate text-secondary">{it.name}</span>
                <span className={`shrink-0 font-mono font-semibold text-primary ${compact ? 'text-[12px]' : ''}`}>{r.toFixed(2)}×</span>
              </div>
              <div className={`mt-1 overflow-hidden rounded-full bg-base ${compact ? 'h-1.5' : 'h-1'}`}>
                <div
                  className="h-full rounded-full"
                  style={{ width: `${barW(r)}%`, backgroundColor: scoreColor(Math.min(100, r * 60)) }}
                />
              </div>
              <div className="mt-1 flex justify-between font-mono text-[10px] text-muted">
                <span>{fmtHkd(it.volume)}</span>
                <span>
                  {curveOk && it.is_today && it.typical_share != null
                    ? `典型 ${it.typical_share.toFixed(0)}%`
                    : `中位 ${fmtHkd(it.baseline)}`}
                </span>
              </div>
            </div>
          )
        })}
      </div>
      <p className="mt-auto pt-1 text-[9.5px] leading-tight text-muted">
        {curveOk
          ? `各指数成交额（成分股成交额合计，港元，分子分母同源腾讯日K，指数间成分重叠不相加）；节奏=累计÷近 ${stats.baseline_days} 日中位额÷该时点典型累计占比（${curveN} 日曲线，09:30-12:00 / 13:00-16:00）`
          : `各指数成交额（成分股成交额合计，港元，分子分母同源腾讯日K，指数间成分重叠不相加）；数字为「当日累计 ÷ 近 ${stats.baseline_days} 日中位额」；日内成交额占比曲线积累中 ${curveN}/${stats.curve?.min_days ?? 2} 日`}
      </p>
    </section>
  )
}

/** 恒指波幅指数 VHSI —— 港股版的「恐慌指标」, 对应美股页的 VIX。
 *
 * 数据来自腾讯 hkVHSI 报价 + 港股日K历史。港股没有 VIX9D/VIX3M 这类多期限产品,
 * 所以没有期限结构, 期限那一栏固定显示「无期限数据」。
 */
function VolatilityCard({ vol }: { vol: HkOverview['volatility'] }) {
  if (!vol) {
    return (
      <section className="flex items-center justify-center rounded-lg border border-border bg-surface px-4 py-4 text-xs text-muted">
        波动率不可用：腾讯 VHSI 通道未返回
      </section>
    )
  }
  const v = vol.vix
  const t = vol.term
  const bandTone =
    v.pct_1y == null ? 'text-muted' : v.pct_1y >= 80 ? 'text-bear' : v.pct_1y <= 20 ? 'text-bull' : 'text-secondary'
  return (
    <section className="flex flex-col rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full">
      <div className="flex items-baseline justify-between">
        <span className="text-[11px] text-muted">
          波动率
          <span className="ml-1.5 text-[10px] text-muted/80">腾讯 VHSI</span>
        </span>
        <span className="font-mono text-[10px] text-muted">
          {v.quote_time ? v.quote_time.replace('T', ' ').slice(5, 16) : '—'}
        </span>
      </div>

      <div className="mt-1 flex items-baseline gap-2">
        <span className="font-mono text-2xl font-bold leading-none text-primary">{v.last.toFixed(2)}</span>
        <span className={`font-mono text-xs font-semibold ${pctClass(v.change_pct)}`}>
          {fmtIndexPct(v.change_pct)}
        </span>
      </div>

      {v.pct_1y != null && (
        <div className="mt-1.5">
          <div className="flex justify-between text-[10px] text-muted">
            <span>
              一年分位 <span className={`font-mono font-semibold ${bandTone}`}>{v.pct_1y.toFixed(1)}%</span>
            </span>
            <span className="font-mono">
              {v.low_1y?.toFixed(1) ?? '—'} ~ {v.high_1y?.toFixed(1) ?? '—'}
            </span>
          </div>
          <div className="mt-1 h-1.5 overflow-hidden rounded-full bg-elevated">
            <div
              className="h-full rounded-full"
              style={{ width: `${v.pct_1y}%`, backgroundColor: scoreColor(v.pct_1y) }}
            />
          </div>
        </div>
      )}

      <div className="mt-1 grid grid-cols-3 gap-1 text-center">
        {[
          { k: 'VHSI', val: v.last },
          { k: '20日均', val: v.ma20 },
          { k: '一年高', val: v.high_1y },
        ].map(x => (
          <div key={x.k} className="rounded bg-elevated/40 px-1.5 py-0.5">
            <div className="text-[10px] text-muted">{x.k}</div>
            <div className="font-mono text-[11px] font-semibold text-primary">
              {x.val == null ? '—' : x.val.toFixed(2)}
            </div>
          </div>
        ))}
      </div>

      <div className="mt-1 flex items-center justify-between text-[11px]">
        <span className="text-muted">
          期限结构 <span className="font-mono text-secondary">{t.ratio == null ? '—' : t.ratio.toFixed(3)}</span>
        </span>
        <span className="font-semibold text-secondary">{t.label}</span>
      </div>

      <div className="mt-1 flex justify-between text-[10px] text-muted">
        <span>
          前收 <span className="font-mono text-secondary">{v.prev == null ? '—' : v.prev.toFixed(2)}</span>
        </span>
        <span>
          当日区间 <span className="font-mono text-secondary">{v.low == null ? '—' : v.low.toFixed(1)} ~ {v.high == null ? '—' : v.high.toFixed(1)}</span>
        </span>
      </div>

      <p className="mt-auto pt-1 text-[9.5px] leading-tight text-muted">
        VHSI=恒指波幅指数（30 日隐含波动率，越高越恐慌）；一年分位与 20 日均取自腾讯日K（不含当日）；
        港股无 VIX9D/VIX3M 期限产品
      </p>
    </section>
  )
}

/** 恐慌贪婪指数 —— 与 VIX 分工: VIX 只看隐含波动率一个维度, 这个把 7 项子指标
 * 等权合成 0~100 的分数 (0 极度恐慌 / 100 极度贪婪)。两者背离时更有信息量。
 *
 * 数据来自 CNN Business 的 dataviz 接口, 直连会返回 418 "You're a bot", 后端已按
 * cnn.com 页面内 XHR 补齐 Origin/Referer/Sec-Fetch-*。失败时整块为 null, 显示「待算」。
 */
function FearGreedCard({ fg }: { fg: HkOverview['fear_greed'] }) {
  if (!fg) {
    return (
      <section className="flex items-center justify-center rounded-lg border border-border bg-surface px-4 py-4 text-xs text-muted">
        情绪指数待算：本页数据不足
      </section>
    )
  }
  // 0~100 分段: 越贪婪越红 (与 A 股红涨绿跌、也与「风险偏好高」同向)
  const bands = [
    { w: 25, cls: 'bg-bear/55', label: '极度恐慌' },
    { w: 20, cls: 'bg-bear/30', label: '恐慌' },
    { w: 10, cls: 'bg-elevated', label: '中性' },
    { w: 20, cls: 'bg-bull/30', label: '贪婪' },
    { w: 25, cls: 'bg-bull/55', label: '极度贪婪' },
  ]
  const tone = scoreColor(fg.score)
  const hist = [
    { k: '昨收', v: fg.prev_close },
    { k: '一周前', v: fg.prev_1w },
    { k: '一月前', v: fg.prev_1m },
    { k: '一年前', v: fg.prev_1y },
  ]
  return (
    <section className="flex flex-col rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full">
      <div className="flex items-baseline justify-between">
        <span className="text-[11px] text-muted">
          情绪指数
          <span className="ml-1.5 text-[10px] text-muted/80">本地 · 7 项合成</span>
        </span>
        <span className="font-mono text-[10px] text-muted">{fg.as_of?.slice(5, 10) ?? '—'}</span>
      </div>

      {/* 等高后恐慌卡比 VIX/背离矮一截, 主体 flex-1 + justify-between 把余量摊到各块之间 */}
      <div className="mt-1 flex flex-1 flex-col justify-between">
      <div className="flex items-baseline gap-2">
        <span className="font-mono text-2xl font-bold leading-none" style={{ color: tone }}>
          {fg.score.toFixed(1)}
        </span>
        <span
          className="rounded-full px-1.5 py-0.5 text-[10px] font-medium"
          style={{ color: tone, backgroundColor: `${tone}1a` }}
        >
          {fg.rating_cn}
        </span>
      </div>

      {/* 0~100 五段刻度 + 当前值指针 */}
      <div className="relative mt-1.5">
        <div className="flex h-2 overflow-hidden rounded-full">
          {bands.map(b => (
            <div key={b.label} className={b.cls} style={{ width: `${b.w}%` }} title={b.label} />
          ))}
        </div>
        <div
          className="absolute -top-0.5 h-3 w-0.5 -translate-x-1/2 rounded-full bg-primary"
          style={{ left: `${Math.max(1, Math.min(99, fg.score))}%` }}
        />
      </div>
      <div className="mt-1 flex justify-between text-[9px] text-muted">
        <span>0 恐慌</span>
        <span>100 贪婪</span>
      </div>

      <div className="mt-1 grid grid-cols-4 gap-1 text-center">
        {hist.map(x => (
          <div key={x.k} className="rounded bg-elevated/40 px-1 py-0.5">
            <div className="text-[9px] text-muted">{x.k}</div>
            <div className="font-mono text-[11px] font-semibold text-secondary">{x.v == null ? '—' : x.v.toFixed(1)}</div>
          </div>
        ))}
      </div>

      <div className="mt-1 grid grid-cols-4 gap-1">
        {fg.indicators.map(it => (
          <div
            key={it.key}
            className="rounded bg-elevated/40 px-1 py-0.5 text-[9px]"
            title={`${it.label} ${it.score} · ${it.rating_cn}`}
          >
            <div className="truncate text-muted">{it.label}</div>
            <div className="font-mono font-semibold" style={{ color: scoreColor(it.score) }}>{it.score}</div>
          </div>
        ))}
        {/* 7 项子指标 + 一年分位 = 8 格, 正好填满 4×2, 不留空位 */}
        <div className="rounded bg-elevated/40 px-1 py-0.5 text-[9px]" title="当前分数在近一年 252 个交易日中的分位">
          <div className="truncate text-muted">一年分位</div>
          <div className="font-mono font-semibold text-secondary">{fg.pct_1y == null ? '—' : `${fg.pct_1y.toFixed(0)}%`}</div>
        </div>
      </div>
      </div>

      <p className="mt-auto pt-1 text-[9.5px] leading-tight text-muted">
        本地合成（港股无 CNN 版）：指数动能/市场宽度/涨跌强度/量能/波动率(VHSI)/52周位置/风险偏好 七项等权，按日落盘
      </p>
    </section>
  )
}

/** 加权 vs 等权背离 —— 回答「这次上涨是真普涨, 还是少数大票拉指数」。
 *
 * 家数口径的广度在结构分化行情里会骗人: 指数涨 1.6%、上涨家数 55% 读着温和,
 * 实际可能是前 10 大权重贡献了 1.2 个点。三个口径一起看才有判断力。
 */
function DispatchCard({ d, wide = false }: {
  d: HkOverview['dispatch']
  /** 6 列宽卡(≥700px)下 Top5 两组并排; 3 列窄卡里并排每列只剩 165px, 改上下堆叠 */
  wide?: boolean
}) {
  if (!d) {
    return (
      <section className="flex items-center justify-center rounded-lg border border-border bg-surface px-4 py-4 text-xs text-muted">
        背离度待算：全市场扫描未返回
      </section>
    )
  }
  const div = d.divergence
  const divLabel =
    div == null ? '—' : div >= 0.3 ? '大票跑赢 · 窄幅上涨' : div <= -0.3 ? '小票跑赢 · 普涨' : '大小票同步'
  const divTone = div == null ? 'text-muted' : div >= 0.3 ? 'text-bear' : div <= -0.3 ? 'text-bull' : 'text-secondary'
  const share =
    d.weighted_pct == null || !d.weighted_pct
      ? null
      : Math.abs(d.top10_contrib ?? 0) / Math.abs(d.weighted_pct) * 100

  return (
    <section className="flex flex-col rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full">
      <div className="flex items-baseline justify-between">
        <span className="text-[11px] text-muted">
          加权 / 等权背离
          {wide && <span className="ml-1.5 text-[10px] text-muted/80">剔除微盘的风格差</span>}
        </span>
        <span className={`shrink-0 text-[10px] font-semibold ${divTone}`}>{divLabel}</span>
      </div>

      <div className="mt-1 grid grid-cols-3 gap-1 text-center">
        {[
          { k: '市值加权', v: d.weighted_pct, hint: '指数体感' },
          { k: '等权', v: d.equal_pct, hint: `≥${(d.equal_min_cap / 1e8).toFixed(0)}亿 · ${d.equal_n}只` },
          { k: '中位', v: d.median_pct, hint: '抗极端值' },
        ].map(x => (
          <div key={x.k} className="rounded bg-elevated/40 px-1.5 py-0.5">
            <div className="text-[10px] text-muted">{x.k}</div>
            <div className={`font-mono text-[12px] font-bold ${pctClass(x.v)}`}>{fmtIndexPct(x.v)}</div>
            <div className="text-[9px] text-muted/80">{x.hint}</div>
          </div>
        ))}
      </div>

      <div className="mt-1 space-y-0.5">
        {[
          { label: '上涨个股市值占比', v: d.cap_up_pct },
          { label: '上涨个股家数占比', v: d.count_up_pct },
        ].map(x => (
          <div key={x.label} className="flex items-center gap-2 text-[10px]">
            <span className={`${wide ? 'w-24' : 'w-[88px]'} shrink-0 text-muted`}>{x.label}</span>
            <div className="h-1 flex-1 overflow-hidden rounded-full bg-elevated">
              <div
                className="h-full rounded-full bg-bull/70"
                style={{ width: `${Math.min(100, x.v ?? 0)}%` }}
              />
            </div>
            <span className="w-11 shrink-0 text-right font-mono font-semibold text-secondary">
              {x.v == null ? '—' : `${x.v.toFixed(1)}%`}
            </span>
          </div>
        ))}
      </div>

      <div className={wide ? 'mt-1 grid grid-cols-2 gap-x-3 gap-y-1' : 'mt-1 space-y-0.5'}>
        {[
          { title: '正贡献 Top5', rows: d.top },
          { title: '负贡献 Top5', rows: d.bottom },
        ].map((group, gi) => (
          /* 双列时两列的右对齐数字会贴着下一列的代码, 加一条竖线把两组分开 */
          <div key={group.title} className={wide && gi === 1 ? 'border-l border-border/50 pl-3' : ''}>
            <div className="mb-0.5 text-[10px] text-muted">{group.title}</div>
            <div>
              {group.rows.map(r => (
                <div key={r.symbol} className="flex items-baseline justify-between gap-1 text-[10px] leading-tight">
                  <span className="flex min-w-0 items-baseline gap-1" title={`${r.name || ''} ${r.symbol}`}>
                    <span className="shrink-0 font-mono text-[9px] text-muted">{r.symbol}</span>
                    <span className="truncate text-secondary">{r.name || '—'}</span>
                  </span>
                  <span className="flex shrink-0 items-baseline gap-1">
                    <span className={`font-mono ${pctClass(r.pct)}`}>{fmtIndexPct(r.pct)}</span>
                    <span className="font-mono text-[9px] text-muted">
                      {r.contrib >= 0 ? '+' : ''}
                      {r.contrib.toFixed(2)}
                    </span>
                  </span>
                </div>
              ))}
            </div>
          </div>
        ))}
      </div>

      <p className="mt-auto pt-1 text-[9.5px] leading-tight text-muted">
        背离=加权−等权；贡献为百分点估算（全市场市值权重，非官方成分权重），仅统计当日有成交标的。
        {share != null && `前10合计 ${d.top10_contrib?.toFixed(2)} 点、占加权涨幅 ${share.toFixed(0)}%`}
      </p>
    </section>
  )
}

/** 52 周位置 —— 回答「现在的位置贵不贵」。
 *
 * 对应 A 股的「站上 MA5/MA20/MA60 占比」, 均线周期换成美股惯例的 20/50/200。
 * 全市场算不了 (5,541 次日K), 只取市值前 300 只, 后台加载 1 小时缓存。
 */
function PositionCard({ p, narrow = false }: {
  p: HkOverview['position']
  /** 4 列(468px)卡里左右两栏会把左栏压到 220px, 改回上下单栏 */
  narrow?: boolean
}) {
  if (!p) {
    return (
      <section className="flex items-center justify-center rounded-lg border border-border bg-surface px-4 py-4 text-xs text-muted">
        52周位置待算：样本未返回
      </section>
    )
  }
  if (p.pending) {
    const done = p.progress ?? 0
    const total = p.total || p.universe
    const pct = total ? (done / total) * 100 : 0
    return (
      <section className="flex flex-col rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full">
        <div className="flex items-baseline justify-between">
          <span className="text-[11px] text-muted">
            52周位置
            <span className="ml-1.5 text-[10px] text-muted/80">市值前 {p.universe} 只逐只取日K</span>
          </span>
          <span className="flex items-center gap-1.5 text-[10px] text-muted">
            <Loader2 className="h-3 w-3 animate-spin" />
            已扫 {done}/{total}
          </span>
        </div>
        <div className="mt-2 h-1.5 overflow-hidden rounded-full bg-elevated">
          <div className="h-full rounded-full bg-secondary/60" style={{ width: `${pct}%` }} />
        </div>
        <p className="mt-auto pt-1 text-[9.5px] leading-tight text-muted">
          首次约 15 秒（300 次腾讯港股日K请求，10 并发），算完缓存 1 小时；页面会自动刷新。
        </p>
        {p.error && (
          <p className="mt-1 text-[10px] text-bear">扫描失败：{p.error}（2 分钟后重试）</p>
        )}
      </section>
    )
  }

  const buckets = p.pos_buckets ?? []
  const tone = ['bg-bull/85', 'bg-bull/50', 'bg-elevated', 'bg-bear/45', 'bg-bear/80']
  const maRows = [
    { k: 'MA20', v: p.above?.ma20, n: p.above?.ma20_n },
    { k: 'MA50', v: p.above?.ma50, n: p.above?.ma50_n },
    { k: 'MA200', v: p.above?.ma200, n: p.above?.ma200_n },
  ]

  return (
    <section className="flex flex-col rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full">
      <div className="flex items-baseline justify-between">
        <span className="text-[11px] text-muted">
          52周位置
          <span className="ml-1.5 text-[10px] text-muted/80">
            市值前 {p.universe} 只 · {p.window_days} 个交易日
          </span>
        </span>
        <span className="font-mono text-[10px] text-muted">
          中位 <span className="font-semibold text-primary">{p.pos_median == null ? '—' : `${p.pos_median.toFixed(0)}%`}</span>
        </span>
      </div>

      {/* 6 列(700px)宽卡: 单栏排下来三格每格被拉到 230px、只有一个小数字。
          改左右两栏 —— 左边看「分布 + 极值」, 右边看「均线站位」, 宽度这才用得上。 */}
      <div className={`mt-1 flex flex-1 gap-2 ${narrow ? 'flex-col' : ''}`}>
        <div className="flex min-w-0 flex-1 flex-col justify-between gap-1">
          {/* 低位(绿) → 高位(红): 分位越高越接近一年高点 */}
          <div className="flex h-2 overflow-hidden rounded-full bg-elevated">
            {buckets.map((b, i) => (
              <div
                key={`${b.lo}-${b.hi}`}
                className={tone[i]}
                style={{ width: `${b.pct ?? 0}%` }}
                title={`${b.count} 只 · ${b.pct?.toFixed(1)}%`}
              />
            ))}
          </div>
          <div className="flex justify-between font-mono text-[9px] text-muted">
            <span>0~20%</span><span>20~40</span><span>40~60</span><span>60~80</span><span>80~100%</span>
          </div>
          <div className="grid grid-cols-3 gap-1 text-center">
            {[
              { k: '距高点中位', v: fmtIndexPct(p.dd_median), cls: pctClass(p.dd_median) },
              { k: '深跌 ≤−20%', v: p.deep_dd_pct == null ? '—' : `${p.deep_dd_pct.toFixed(1)}%`, cls: 'text-bear' },
              { k: '接近新高', v: p.near_high_pct == null ? '—' : `${p.near_high_pct.toFixed(1)}%`, cls: 'text-bull' },
            ].map(x => (
              <div key={x.k} className="rounded bg-elevated/40 px-1.5 py-0.5">
                <div className="text-[9px] text-muted">{x.k}</div>
                <div className={`font-mono text-[12px] font-semibold ${x.cls}`}>{x.v}</div>
              </div>
            ))}
          </div>
        </div>

        <div className={`flex shrink-0 flex-col justify-center gap-1 ${narrow ? 'w-full' : 'w-[236px]'}`}>
          <div className="text-[9px] text-muted">站上均线的个股占比</div>
          {maRows.map(r => (
            <div key={r.k} className="flex items-center gap-2 text-[10px]">
              <span className="w-10 shrink-0 text-muted">{r.k}</span>
              <div className="h-1 flex-1 overflow-hidden rounded-full bg-elevated">
                <div className="h-full rounded-full bg-bull/60" style={{ width: `${Math.min(100, r.v ?? 0)}%` }} />
              </div>
              <span className="w-10 shrink-0 text-right font-mono font-semibold text-secondary">
                {r.v == null ? '—' : `${r.v.toFixed(1)}%`}
              </span>
            </div>
          ))}
        </div>
      </div>

      <p className="mt-auto pt-1 text-[9.5px] leading-tight text-muted">
        分位=(现价−52周低)/(52周高−52周低)；样本=市值前 {p.universe} 只（港元计），非全市场；日K 截至 {p.date ?? '—'}
      </p>
    </section>
  )
}

/** 趋势强度 —— 对应 A 股看板的同名卡片, 但只能给 60 日涨跌幅口径。
 *
 * A 股那栏是「站上 MA5/MA20/MA60 的占比」和「60日新高/新低家数」, 两者都要逐只
 * 算均线与历史极值 (5,541 次请求)。免费源里现成的只有 f24 = 60日涨跌幅, 所以这里
 * 给的是「60日涨幅>0 的占比」—— 语义相近但不是一回事, 标签上必须写清。
 */
function TrendCard({ activity, narrow = false }: {
  activity: HkOverview['activity']
  /** 4 列(468px)卡里改回上下排 */
  narrow?: boolean
}) {
  if (!activity) {
    return (
      <section className="flex items-center justify-center rounded-lg border border-border bg-surface px-4 py-4 text-xs text-muted">
        趋势强度待算：全市场扫描未返回
      </section>
    )
  }
  const t = activity.trend
  // 60日涨跌幅 / 5日均量 都来自逐只日K, 全市场回填要 20~30 秒。这期间 n=0,
  // 直接画空条会让人以为「全市场都在 0 附近」, 必须显式说在算。
  if (!t.n) {
    return (
      <section className="flex flex-col items-center justify-center gap-1 rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full text-[11px] text-muted">
        <span>趋势强度待算</span>
        <span className="text-[10px] text-muted/80">市值前 300 只日K样本扫描中，约 15 秒后自动出现</span>
      </section>
    )
  }
  const tone = ['bg-bear/85', 'bg-bear/55', 'bg-bear/25', 'bg-bull/25', 'bg-bull/55', 'bg-bull/85']
  return (
    <section className="flex flex-col rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full">
      <div className="flex items-baseline justify-between">
        <span className="text-[11px] text-muted">
          趋势强度
          <span className="ml-1.5 text-[10px] text-muted/80">60日涨跌幅分布</span>
        </span>
        <span className="font-mono text-[10px] text-muted">
          中位 <span className={pctClass(t.median60)}>{fmtIndexPct(t.median60)}</span>
        </span>
      </div>
      {/* 6 列(700px)宽卡: 单栏时 2×2 每格 340px 只有一组数字。改左右两栏 ——
          左边放分布直方条(越宽越好读), 右边 2×2 放汇总值。 */}
      <div className={narrow ? 'mt-1 flex flex-1 flex-col gap-2' : 'mt-1.5 flex flex-1 items-center gap-3'}>
        <div className="flex min-w-0 flex-1 flex-col justify-center gap-1">
          {/* 左侧绿=深跌, 右侧红=强涨, 与 A 股红涨绿跌一致 */}
          <div className="flex h-2.5 overflow-hidden rounded-full bg-elevated">
            {t.buckets.map((b, i) => (
              <div key={`${b.lo}-${b.hi}`} className={tone[i]} style={{ width: `${b.pct ?? 0}%` }} title={`${b.count} 只 · ${b.pct?.toFixed(1)}%`} />
            ))}
          </div>
          <div className="flex justify-between font-mono text-[9px] text-muted">
            <span>&lt;−30%</span><span>−30~−15</span><span>−15~0</span><span>0~15</span><span>15~30</span><span>&gt;30%</span>
          </div>
        </div>
        <div className={`grid shrink-0 grid-cols-2 gap-1 text-[11px] ${narrow ? 'w-full' : 'w-[300px]'}`}>
          <div className="rounded bg-elevated/40 px-2 py-1">
            <div className="text-[9px] text-muted">60日上涨</div>
            <div className="font-mono text-[12px] font-semibold text-bull">{t.up60_pct?.toFixed(1)}%</div>
          </div>
          <div className="rounded bg-elevated/40 px-2 py-1">
            <div className="text-[9px] text-muted">年初至今上涨</div>
            <div className="font-mono text-[12px] font-semibold text-primary">{t.ytd_up_pct?.toFixed(1)}%</div>
          </div>
          <div className="rounded bg-elevated/40 px-2 py-1">
            <div className="text-[9px] text-muted">强涨 ≥20%</div>
            <div className="font-mono text-[12px] font-semibold text-bull">{t.strong60_pct?.toFixed(1)}%</div>
          </div>
          <div className="rounded bg-elevated/40 px-2 py-1">
            <div className="text-[9px] text-muted">深跌 ≤−20%</div>
            <div className="font-mono text-[12px] font-semibold text-bear">{t.deep60_pct?.toFixed(1)}%</div>
          </div>
        </div>
      </div>
      <p className="mt-auto pt-1 text-[9.5px] leading-tight text-muted">
        {t.source === 'sample'
          ? `样本=市值前 ${t.universe ?? 300} 只（与 52 周位置同批腾讯日K，非全市场）；60日涨幅=现价/60交易日前收盘−1，年初至今=现价/上年末收盘−1`
          : '60日涨幅=现价/60交易日前收盘−1；港股免费源同样没有「站上 MA60」「新高新低」字段'}
      </p>
    </section>
  )
}

/** 指数自身的均线站位 —— QQQ / SPY 的 MA20 / MA50。
 *
 * 与 52 周卡的「站上均线的个股占比」互补: 那个是广度(多少只股票在均线上方),
 * 这个是趋势(指数自己站在哪)。广度 45% 但指数仍在 MA20 上方 = 调整只在中小盘;
 * 广度 68% 却跌破 MA20 = 反弹还没修复趋势 —— 11-27 正是后者。
 */
function MaCard({ rows, cons }: {
  rows: HkOverview['index_ma']
  cons: HkOverview['constituent']
}) {
  if (!rows || !rows.length) {
    return (
      <section className="flex items-center justify-center rounded-lg border border-border bg-surface px-4 py-4 text-xs text-muted">
        指数均线待算：腾讯日K未返回
      </section>
    )
  }
  const groups = cons?.groups ?? []
  const pending = Boolean(cons?.pending)
  const progress = cons?.progress ?? 0
  const queue = cons?.total ?? 0

  /** 自身那一行的一段: MA20 −12.52 (−1.89%) */
  const devCell = (r: HkIndexMa, n: 20 | 50) => {
    const ma = n === 20 ? r.ma20 : r.ma50
    const dev = n === 20 ? r.dev20 : r.dev50
    const gap = ma == null ? null : r.last - ma
    const tone = dev == null ? 'text-muted' : dev >= 0 ? 'text-bull' : 'text-bear'
    return (
      <span key={n} className="flex items-baseline gap-1">
        <span className="text-[9px] text-muted">MA{n}</span>
        <span className={`font-mono ${tone}`}>
          {gap == null ? '—' : `${gap > 0 ? '+' : gap < 0 ? '−' : ''}${Math.abs(gap).toFixed(2)}`}
        </span>
        <span className={`font-mono text-[9px] ${tone}`}>
          {dev == null ? '' : `(${dev > 0 ? '+' : ''}${dev.toFixed(2)}%)`}
        </span>
      </span>
    )
  }

  return (
    <section className="flex flex-col rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full">
      <div className="flex items-baseline justify-between">
        <span className="text-[11px] text-muted">
          成分广度
          <span className="ml-1.5 text-[10px] text-muted/80">站上自身 MA20 / MA50</span>
        </span>
        <span className="font-mono text-[10px] text-muted">
          {pending ? `扫描 ${progress}/${queue}` : cons?.date ?? '—'}
        </span>
      </div>

      <div className="mt-1 flex flex-1 flex-col justify-between gap-1">
        {rows.map(r => {
          const g = groups.find(x => x.symbol === r.symbol)
          return (
            /* flex-1 + 内部 justify-between: 行内其余两卡更高时, 这张卡被 stretch,
               余量摊到三行之间, 不会全部堆在最后一块下面 */
            <div key={r.symbol} className="flex flex-1 flex-col justify-between rounded bg-elevated/40 px-2 py-1">
              <div className="flex items-baseline gap-1.5 text-[11px]">
                <span className="font-mono font-semibold text-secondary">{r.symbol}</span>
                <span className="text-[9px] text-muted">{r.name}</span>
                {g && <span className="text-[9px] text-muted/80">{g.total} 只</span>}
                <span className="ml-auto font-mono font-semibold text-primary">{r.last.toFixed(2)}</span>
                <span className={`w-14 shrink-0 text-right font-mono text-[10px] ${pctClass(r.change_pct)}`}>
                  {fmtIndexPct(r.change_pct)}
                </span>
              </div>

              {/* 自身: 现价 − 均线 的点数差, 括号内为幅度 */}
              <div className="mt-0.5 flex items-baseline gap-2 text-[10px]">
                <span className="w-6 shrink-0 text-[9px] text-muted">自身</span>
                {devCell(r, 20)}
                <span className="text-muted/40">·</span>
                {devCell(r, 50)}
              </div>

              {/* 成分: 多少只站上各自的 N 日均线 —— 条长 = 占比 */}
              <div className="mt-0.5 flex items-center gap-2 text-[10px]">
                <span className="w-6 shrink-0 text-[9px] text-muted">成分</span>
                {([20, 50] as const).map(n => {
                  const up = n === 20 ? g?.ma20_up : g?.ma50_up
                  const base = n === 20 ? g?.ma20_base : g?.ma50_base
                  const pct = n === 20 ? g?.ma20_pct : g?.ma50_pct
                  return (
                    <div key={n} className="flex flex-1 items-center gap-1.5">
                      <span className="shrink-0 text-[9px] text-muted">MA{n}</span>
                      <div className="h-1.5 flex-1 overflow-hidden rounded-full bg-base" title={pct == null ? '暂无样本' : `站上 ${up}/${base} = ${pct.toFixed(1)}%`}>
                        <div className="h-full rounded-full bg-bull/65" style={{ width: `${Math.min(100, pct ?? 0)}%` }} />
                      </div>
                      <span className="shrink-0 font-mono text-[9px] text-secondary">
                        {up == null ? '—' : `${up}/${base}`}
                      </span>
                      <span className={`w-9 shrink-0 text-right font-mono font-semibold ${pct == null ? 'text-muted' : pct >= 50 ? 'text-bull' : 'text-bear'}`}>
                        {pct == null ? '—' : `${pct.toFixed(1)}%`}
                      </span>
                    </div>
                  )
                })}
              </div>
            </div>
          )
        })}
      </div>

      <p className="mt-auto pt-1 text-[9.5px] leading-tight text-muted">
        自身=现价−均线（港元）与幅度%；成分=港股大盘样本股收盘价高于自身 N 日均线的家数（官方成分名单不可用，已退化为市值前 N 近似）
      </p>
    </section>
  )
}

/** 换手 / 量比 —— 对应 A 股看板的同名列, 全市场 5,541 只扫描。 */
function ActivityCard({ activity }: { activity: HkOverview['activity'] }) {
  if (!activity) {
    return (
      <section className="flex items-center justify-center rounded-lg border border-border bg-surface px-4 py-4 text-xs text-muted">
        换手 / 量比待算：全市场扫描未返回
      </section>
    )
  }
  const { turnover: tu, vol_ratio: vr } = activity
  return (
    <section className="flex flex-col rounded-lg border border-border bg-surface px-2.5 py-1.5 h-full">
      <div className="flex items-baseline justify-between">
        <span className="text-[11px] text-muted">换手 / 量比</span>
        <span className="font-mono text-[10px] text-muted">
          样本 {activity.total.toLocaleString()} 只{vr.n && vr.n < activity.total ? ` · 量比 ${vr.n}` : ''}
        </span>
      </div>
      <div className="mt-1 flex flex-1 flex-col justify-between">
      <div className="grid grid-cols-2 gap-1">
        <div className="rounded bg-elevated/40 px-2 py-1">
          <div className="text-[10px] text-muted">中位换手率</div>
          <div className="font-mono text-[16px] font-semibold text-primary">{tu.median == null ? '—' : `${tu.median.toFixed(2)}%`}</div>
        </div>
        <div className="rounded bg-elevated/40 px-2 py-1">
          <div className="flex items-baseline gap-1 text-[10px] text-muted">
            中位量比
            {vr.adjusted && <span className="rounded bg-amber-500/15 px-1 text-[9px] text-amber-600">已折算</span>}
          </div>
          <div className={`font-mono text-[16px] font-semibold ${vr.median == null ? 'text-muted' : 'text-accent'}`}>
            {vr.median == null ? '待算' : `${vr.median.toFixed(2)}×`}
          </div>
        </div>
      </div>
      {/* 4 列宽的卡里一行放「标签 + 数值」会挤, 拆成上下两行 */}
      <div className="grid grid-cols-2 gap-1 text-[11px]">
        <div className="rounded bg-elevated/40 px-2 py-0.5">
          <div className="text-[10px] text-muted">高换手 ≥{tu.threshold}%</div>
          <div className="font-mono font-semibold text-accent">
            {tu.n ? `${tu.high_count} 只 · ${tu.high_pct == null ? '—' : `${tu.high_pct.toFixed(1)}%`}` : '—'}
          </div>
        </div>
        <div className="rounded bg-elevated/40 px-2 py-0.5">
          <div className="text-[10px] text-muted">放量 ≥1.5×</div>
          <div className="font-mono font-semibold text-bull">{vr.high_pct == null ? '—' : `${vr.high_pct.toFixed(1)}%`}</div>
        </div>
        <div className="rounded bg-elevated/40 px-2 py-0.5">
          <div className="text-[10px] text-muted">缩量 ≤0.7×</div>
          <div className="font-mono font-semibold text-bear">{vr.low_pct == null ? '—' : `${vr.low_pct.toFixed(1)}%`}</div>
        </div>
        <div className="rounded bg-elevated/40 px-2 py-0.5">
          <div className="text-[10px] text-muted">有效样本</div>
          <div className="font-mono text-secondary">换手 {tu.n} / 量比 {vr.n}</div>
        </div>
      </div>
      </div>
      <p className="mt-auto pt-1 text-[9.5px] leading-tight text-muted">
        东财 f8 换手率 / f10 量比（今量÷前5日均量），全市场扫描（仅统计当日有成交标的）
      </p>
    </section>
  )
}

function StateBadge({ state, label }: { state: string; label: string }) {
  const tone = state === 'open'
    ? 'border-bull/40 bg-bull/10 text-bull'
    : state === 'closed'
      ? 'border-border bg-elevated text-muted'
      : 'border-amber-500/40 bg-amber-500/10 text-amber-600'
  return <span className={`rounded-full border px-2 py-0.5 text-[10px] font-medium ${tone}`}>{label}</span>
}

function IndexCards({ tiles }: { tiles: HkIndexTile[] }) {
  return (
    <div className="grid grid-cols-2 gap-1.5 lg:grid-cols-4">
      {tiles.map(t => (
        <div key={t.code} className="rounded-lg border border-border bg-surface px-2 py-1">
          <div className="flex items-center gap-1.5">
            <span className="truncate text-[11px] font-medium text-primary">{t.name}</span>
            <span className="font-mono text-[9px] text-muted">{t.code}</span>
            {t.proxy && <span className="rounded bg-elevated px-1 text-[9px] text-muted">ETF代理</span>}
          </div>
          <div className="mt-0.5 flex items-baseline gap-2">
            <span className="font-mono text-[15px] font-semibold text-primary">{fmtPrice(t.price)}</span>
            <span className={`font-mono text-xs ${pctClass(t.change_pct)}`}>{fmtIndexPct(t.change_pct)}</span>
          </div>
        </div>
      ))}
    </div>
  )
}

function RankRow({ row, active, onSelect }: { row: HkQuoteRow; active: boolean; onSelect: () => void }) {
  return (
    <tr
      onClick={onSelect}
      className={`cursor-pointer border-b border-border/60 last:border-0 hover:bg-elevated ${active ? 'bg-elevated' : ''}`}
    >
      <td className="py-1.5 pl-3 pr-2 font-mono text-xs font-medium text-primary">{row.symbol}</td>
      <td className="max-w-[9rem] truncate py-1.5 pr-2 text-xs text-secondary">{row.name || '—'}</td>
      <td className="py-1.5 pr-2 text-right font-mono text-xs text-primary">{fmtPrice(row.price)}</td>
      <td className={`py-1.5 pr-2 text-right font-mono text-xs ${pctClass(row.change_pct)}`}>{fmtIndexPct(row.change_pct)}</td>
      <td className="py-1.5 pr-2 text-right font-mono text-xs text-secondary">{fmtHkd(row.amount)}</td>
      <td className="py-1.5 pr-3 text-right font-mono text-xs text-muted">{fmtShares(row.volume)}</td>
    </tr>
  )
}

/** 速涨监控（港股版）—— 对应 A 股「速涨」策略, 以页签形式与四个榜单共用左侧卡片。
 *
 * 口径与 A 股 fast_rise 同源：1 分钟窗口涨幅 >= 2%、当日涨跌幅 > -6%、跳过开盘
 * 前 5 分钟，同一只票 1 分钟内不重推、再涨 1 个点才提前补推、否则 3 分钟提醒。
 * 差异只有两处（脚注明示）：港股没有同花顺概念成分表，不做「板块内 >=2 只同时
 * 拉升」的广度约束，改为全市场口径；流动性门槛按港元定为成交额 >= 2,000 万。
 * 数据由后端 hk-fast-rise 线程每 8 秒扫全市场腾讯批量报价，前端 5 秒拉一次结果。
 */
function fastRiseStatusText(data: HkFastRiseStatus | undefined) {
  if (!data) return '加载中'
  if (!data.session_active) return '非交易时段'
  return data.warming ? '开盘预热中' : `监控中 · 每 ${data.poll_seconds} 秒`
}

function FastRiseTable({ data, loading, onSelect }: {
  data: HkFastRiseStatus | undefined
  loading: boolean
  onSelect: (symbol: string) => void
}) {
  const events = data?.events ?? []
  const active = !!data?.session_active
  if (!events.length) {
    return (
      <div className="px-3 py-4 text-center text-[11px] text-muted">
        {loading
          ? '加载中…'
          : active
            ? data?.warming
              ? `开盘预热中：已采集 ${data?.polled ?? 0} 只，缓冲满 42 秒后开始判定`
              : '今日暂无速涨信号'
            : data?.count
              ? '非交易时段 · 今日记录已保留'
              : '非交易时段 · 交易时段 09:35-12:00 / 13:00-16:00 持续监控'}
      </div>
    )
  }
  return (
    <table className="w-full border-collapse">
      <thead className="sticky top-0 z-10 bg-surface">
        <tr className="border-b border-border text-[10px] text-muted">
          <th className="py-1.5 pl-3 pr-2 text-left font-normal">时间</th>
          <th className="py-1.5 pr-2 text-left font-normal">代码</th>
          <th className="py-1.5 pr-2 text-left font-normal">名称</th>
          <th className="py-1.5 pr-2 text-right font-normal">1 分钟</th>
          <th className="py-1.5 pr-2 text-right font-normal">当日</th>
          <th className="py-1.5 pr-2 text-right font-normal">最新价</th>
          <th className="py-1.5 pr-2 text-right font-normal">成交额</th>
          <th className="py-1.5 pr-3 text-left font-normal">类型</th>
        </tr>
      </thead>
      <tbody>
        {events.map(e => (
          <tr
            key={`${e.ts}-${e.symbol}`}
            onClick={() => onSelect(e.symbol)}
            className="cursor-pointer border-b border-border/60 text-xs last:border-0 hover:bg-elevated"
          >
            <td className="py-1 pl-3 pr-2 font-mono text-[10px] text-muted">{e.time}</td>
            <td className="py-1 pr-2 font-mono font-medium text-primary">{e.symbol}</td>
            <td className="max-w-[10rem] truncate py-1 pr-2 text-secondary">{e.name || '—'}</td>
            <td className="py-1 pr-2 text-right font-mono font-semibold text-bull">
              {(e.window_ret * 100).toFixed(1)}%
            </td>
            <td className={`py-1 pr-2 text-right font-mono ${pctClass(e.change_pct)}`}>{fmtIndexPct(e.change_pct)}</td>
            <td className="py-1 pr-2 text-right font-mono text-secondary">{fmtPrice(e.price)}</td>
            <td className="py-1 pr-2 text-right font-mono text-muted">{fmtHkd(e.amount)}</td>
            <td className="whitespace-nowrap py-1 pr-3 text-[10px] text-muted">
              {e.day_kind}
              {e.tags.map(t => (
                <span key={t} className="ml-1 rounded bg-accent/10 px-1 text-[9.5px] text-accent">{t}</span>
              ))}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  )
}

export default function HkMarket() {
  // null = 用户还没手动切过页签, 走自动定位: 今日有速涨信号 → 速涨, 否则 → 成交额榜
  const [tab, setTab] = useState<ListTab | null>(null)
  const [symbol, setSymbol] = useState('00700')
  const [days, setDays] = useState<number>(180)
  const [mode, setMode] = useState<ViewMode>('intraday')

  const overview = useQuery({
    queryKey: QK.hkOverview,
    queryFn: api.hkOverview,
    // 服务端榜单缓存 10s, 前端 15s 轮询足够; 涨跌家数在后台算, 下一轮自动补上
    refetchInterval: 15000,
    staleTime: 5000,
    retry: 1,
  })

  // 盘中才高频刷新: 休市后分时和日K都不再变化, 继续轮询只是空耗
  const marketOpen = overview.data?.market.state === 'open'

  // 速涨监控: 后端每 8 秒采样一次, 前端 5 秒取一次结果 (闭市后 30 秒足够)
  const fastRise = useQuery({
    queryKey: QK.hkFastRise,
    queryFn: api.hkFastRise,
    refetchInterval: marketOpen ? 5000 : 30000,
    staleTime: 3000,
    retry: 1,
  })

  const intraday = useQuery({
    queryKey: QK.hkIntraday(symbol),
    queryFn: () => api.hkIntraday(symbol),
    refetchInterval: marketOpen ? 5000 : 60000,
    staleTime: 2000,
    retry: 1,
    enabled: mode === 'intraday',
  })

  const kline = useQuery({
    queryKey: QK.hkKline(symbol, days),
    queryFn: () => api.hkKline(symbol, days),
    refetchInterval: marketOpen ? 20000 : 120000,
    staleTime: 10000,
    retry: 1,
    enabled: mode === 'daily',
  })

  // 选中标的的逐笔报价: 日K模式下图表不会每 5 秒重画, 靠这个让价格保持跳动
  const tick = useQuery({
    queryKey: QK.hkTick(symbol),
    queryFn: () => api.hkTick([symbol]),
    refetchInterval: marketOpen ? 5000 : 60000,
    staleTime: 2000,
    retry: 1,
  })
  const tickRow = tick.data?.rows[0]
  // 标题栏价格必须与右侧分时信息栏同源同值: 分时模式下直接用 intraday 的实时价
  // (与图内信息栏同一个对象), 日K模式才用逐笔报价 tick (后端已切到新浪 rt_hk 实时)。
  const headQuote = mode === 'intraday' && intraday.data
    ? { price: intraday.data.price, change_pct: intraday.data.change_pct }
    : tickRow
      ? { price: tickRow.price, change_pct: tickRow.change_pct }
      : null

  const data = overview.data
  const fastRiseData = fastRise.data
  const fastRiseActive = !!fastRiseData?.session_active
  // 默认定位: 速涨有今日记录(含盘中实时触发)就停在速涨, 没有就落到成交额榜;
  // 速涨接口还没回来时先保持原默认(涨幅榜), 避免先闪一下成交额再跳到速涨。
  const autoTab: ListTab = fastRiseData
    ? (fastRiseData.count > 0 ? 'fast_rise' : 'turnover')
    : 'gainers'
  const activeTab: ListTab = tab ?? autoTab
  const rows = activeTab === 'fast_rise' ? [] : data?.rankings?.[activeTab] ?? []
  const bars = useMemo(() => toOHLC(kline.data?.bars ?? []), [kline.data])
  const breadth = data?.breadth
  const sentiment = useMemo(() => computeSentiment(data), [data])

  return (
    <div className="flex min-h-full flex-col bg-base">
      <PageHeader
        title="港股"
        subtitle={
          data
            ? `腾讯行情 · 港股实时分时 · 香港 ${data.market.hk_time}`
            : '港股行情 · 正在加载'
        }
        titleExtra={data ? <StateBadge state={data.market.state} label={data.market.label} /> : undefined}
        right={
          <button
            type="button"
            onClick={() => void overview.refetch()}
            className="flex items-center gap-1 rounded-md border border-border px-2 py-1 text-[11px] text-secondary hover:bg-elevated"
          >
            <RefreshCw className={`h-3 w-3 ${overview.isFetching ? 'animate-spin' : ''}`} />
            刷新
          </button>
        }
      />

      <div className="space-y-1 p-1.5">
        <IndexCards tiles={data?.indices ?? []} />

        {/* 当日实时数据优先: 涨跌分布 / 情绪雷达 / 换手量比 / 成交量对比 —— 这四项
            全部随盘中数据变化, 放最显眼的一行。前两张与 A 股看板同款组件同款结构
            (直方图 + 宽度条 + 均/中位, 大雷达 + 中心评分), 便于两个市场对读。 */}
        <div className="grid gap-1 sm:grid-cols-2 xl:grid-cols-12">
          <div className="h-full xl:col-span-3">
            <BreadthCard breadth={breadth} />
          </div>
          <div className="h-full xl:col-span-3">
            <SentimentCard sentiment={sentiment} />
          </div>
          <div className="h-full xl:col-span-3">
            <ActivityCard activity={data?.activity} />
          </div>
          <div className="h-full xl:col-span-3">
            <VolumeCard stats={data?.volume_stats} compact />
          </div>
        </div>

        {/* 市场内部结构: 背离 / 恐慌贪婪 / 波动率。三卡等宽 —— 都在回答「这波涨跌
            是不是真的」, 与上一行的「涨了多少」形成因果顺序。 */}
        <div className="grid gap-1 sm:grid-cols-2 xl:grid-cols-12">
          <div className="h-full xl:col-span-4">
            <DispatchCard d={data?.dispatch} wide />
          </div>
          <div className="h-full xl:col-span-4">
            <FearGreedCard fg={data?.fear_greed} />
          </div>
          <div className="h-full xl:col-span-4">
            <VolatilityCard vol={data?.volatility} />
          </div>
        </div>

        {data?.degraded && !overview.error && (
          <div className="flex flex-wrap items-center gap-x-2 gap-y-1 rounded-lg border border-warning/40 bg-warning/5 px-3 py-1.5 text-[11px] leading-snug">
            <span className="font-medium text-warning">部分区块取不到最新值</span>
            <span className="text-secondary">
              {Object.keys(data.errors).map(k => BLOCK_LABELS[k] ?? k).join('、')}
            </span>
            {!!data.stale?.length && (
              <span className="text-muted">
                · {data.stale.map(k => BLOCK_LABELS[k] ?? k).join('、')} 显示上次成功的快照
              </span>
            )}
            <span className="text-muted">
              （{data.scan_source === 'sina'
                ? '东财列表不可用，涨跌/榜单已降级到新浪（换手/量比/市值类指标缺值）'
                : data.scan_source === 'snapshot'
                  ? '上游列表不可用，全市场显示上一份快照'
                  : '上游部分接口异常，其余区块与指数不受影响'}）
            </span>
          </div>
        )}

        {overview.error && (
          <div className="rounded-lg border border-bear/40 bg-bear/5 px-3 py-2 text-xs text-bear">
            行情接口不可用：{(overview.error as Error).message}
          </div>
        )}

        {/* 实时行优先: 左侧榜单(含速涨页签) + 右侧分时/日K 直接放在第一屏,
            点击榜单/速涨任意一行联动右侧标的; 趋势/位置/均线等慢变量下移。 */}
        <div className="grid gap-1 xl:grid-cols-12">
          <section className="overflow-hidden rounded-lg border border-border bg-surface xl:col-span-7">
            <div className="flex items-center justify-between gap-2 border-b border-border px-3 py-2">
              <div className="flex gap-1">
                {TABS.map(t => (
                  <button
                    key={t.id}
                    type="button"
                    onClick={() => setTab(t.id)}
                    className={`rounded-md px-2 py-1 text-xs ${activeTab === t.id ? 'bg-elevated font-medium text-primary' : 'text-muted hover:text-secondary'}`}
                  >
                    {t.label}
                    {t.id === 'fast_rise' && !!fastRiseData?.count && (
                      <span className="ml-1 font-mono text-[10px] text-bull">{fastRiseData.count}</span>
                    )}
                  </button>
                ))}
              </div>
              {activeTab === 'fast_rise' ? (
                <span className="flex items-center gap-2 text-[10px] text-muted">
                  <span className={`inline-flex items-center gap-1 ${fastRiseActive ? 'text-bull' : ''}`}>
                    <span className={`h-1.5 w-1.5 rounded-full ${fastRiseActive ? 'animate-pulse bg-bull' : 'bg-muted/50'}`} />
                    {fastRiseStatusText(fastRiseData)}
                  </span>
                </span>
              ) : (
                <span className="text-[10px] text-muted">已过滤股价 &lt; HK$1 或成交额 &lt; 200万港元（仅当日有成交）</span>
              )}
            </div>
            {activeTab === 'fast_rise' && fastRiseData?.error && (
              <div className="border-b border-warning/30 bg-warning/5 px-3 py-1 text-[10px] text-warning">
                本轮报价拉取异常：{fastRiseData.error}（下一轮自动重试）
              </div>
            )}
            <div className="max-h-[460px] overflow-auto">
              {activeTab === 'fast_rise' ? (
                <FastRiseTable
                  data={fastRiseData}
                  loading={fastRise.isLoading}
                  onSelect={setSymbol}
                />
              ) : (
                <table className="w-full border-collapse">
                  <thead className="sticky top-0 z-10 bg-surface">
                    <tr className="border-b border-border text-[10px] text-muted">
                      <th className="py-1.5 pl-3 pr-2 text-left font-normal">代码</th>
                      <th className="py-1.5 pr-2 text-left font-normal">名称</th>
                      <th className="py-1.5 pr-2 text-right font-normal">最新价</th>
                      <th className="py-1.5 pr-2 text-right font-normal">涨跌幅</th>
                      <th className="py-1.5 pr-2 text-right font-normal">成交额</th>
                      <th className="py-1.5 pr-3 text-right font-normal">成交量</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rows.map(row => (
                      <RankRow
                        key={`${activeTab}-${row.symbol}`}
                        row={row}
                        active={row.symbol === symbol}
                        onSelect={() => setSymbol(row.symbol)}
                      />
                    ))}
                    {!rows.length && (
                      <tr>
                        <td colSpan={6} className="py-10 text-center text-xs text-muted">
                          {overview.isLoading ? '加载中…' : '暂无数据'}
                        </td>
                      </tr>
                    )}
                  </tbody>
                </table>
              )}
            </div>
            {activeTab === 'fast_rise' && (
              <p className="border-t border-border px-3 py-1.5 text-[9.5px] leading-snug text-muted">
                口径：最近 1 分钟涨幅 ≥{fastRiseData?.min_rise_pct ?? 2}%（10 秒桶价格缓冲，每 {fastRiseData?.poll_seconds ?? 8} 秒扫全市场腾讯批量报价）、当日涨跌幅 &gt; {fastRiseData?.min_day_pct ?? -6}%、股价 ≥ HK${fastRiseData?.min_price ?? 1}、当日成交额 ≥ {fmtHkd(fastRiseData?.min_amount_full_day ?? 8e7)} × 日内成交额进度（早盘保底 {fmtHkd(fastRiseData?.min_amount_base ?? 2e7)}，当前约 {fmtHkd(fastRiseData?.min_amount ?? 8e7)}，收盘即 8000 万）且当日累计成交额全市场排名 Top {fastRiseData?.top_turnover_n ?? 300}；同一只票 1 分钟内不重推，再涨 1 个点才提前补推，否则 3 分钟提醒一次；单票上限 5 次/日、全天上限 40 条。港股没有同花顺概念成分数据，未做 A 股「板块内 ≥2 只同时拉升」的广度约束，为全市场口径；仅供盘中观察，不构成买卖信号。
              </p>
            )}
          </section>

          <section className="rounded-lg border border-border bg-surface xl:col-span-5">
            <div className="flex items-center justify-between border-b border-border px-3 py-2">
              <div className="flex items-baseline gap-2">
                <span className="font-mono text-sm font-semibold text-primary">{symbol}</span>
                <span className="text-xs text-secondary">{kline.data?.name || intraday.data?.name || tickRow?.name || '—'}</span>
                {headQuote && (
                  <span className="flex items-baseline gap-1">
                    <span className={`font-mono text-sm font-semibold ${pctClass(headQuote.change_pct)}`}>{fmtPrice(headQuote.price)}</span>
                    <span className={`font-mono text-[11px] ${pctClass(headQuote.change_pct)}`}>{fmtIndexPct(headQuote.change_pct)}</span>
                  </span>
                )}
                <div className="ml-1 inline-flex rounded border border-border/70 p-0.5">
                  {([['intraday', '分时'], ['daily', '日K']] as const).map(([id, label]) => (
                    <button
                      key={id}
                      type="button"
                      onClick={() => setMode(id)}
                      className={`rounded px-2 py-0.5 text-[10px] ${mode === id ? 'bg-accent/15 font-medium text-accent' : 'text-muted hover:text-secondary'}`}
                    >
                      {label}
                    </button>
                  ))}
                </div>
              </div>
              {mode === 'daily' && (
                <div className="flex gap-1">
                  {RANGES.map(r => (
                    <button
                      key={r}
                      type="button"
                      onClick={() => setDays(r)}
                      className={`rounded px-1.5 py-0.5 text-[10px] ${days === r ? 'bg-elevated font-medium text-primary' : 'text-muted hover:text-secondary'}`}
                    >
                      {r === 365 ? '1年' : `${r}日`}
                    </button>
                  ))}
                </div>
              )}
              {mode === 'intraday' && marketOpen && (
                <span className="flex items-center gap-1 text-[10px] text-muted">
                  <span className="h-1.5 w-1.5 animate-pulse rounded-full bg-bull" />
                  5 秒刷新
                </span>
              )}
            </div>
            {mode === 'intraday' ? (
              intraday.error ? (
                <div className="px-2 py-10 text-center text-xs text-bear">
                  分时加载失败：{(intraday.error as Error).message}
                </div>
              ) : intraday.data?.bars.length ? (
                <UsIntradayChart data={intraday.data} height={470} session="hk" />
              ) : (
                <div className="flex h-[470px] items-center justify-center text-xs text-muted">
                  {intraday.isLoading ? '加载中…' : '暂无分时'}
                </div>
              )
            ) : (
              <div className="p-2">
                {kline.error ? (
                  <div className="px-2 py-10 text-center text-xs text-bear">
                    日K加载失败：{(kline.error as Error).message}
                  </div>
                ) : bars.length ? (
                  <LightweightDaily data={bars} height={470} showMA showInfoBar symbol={symbol} />
                ) : (
                  <div className="flex h-[470px] items-center justify-center text-xs text-muted">
                    {kline.isLoading ? '加载中…' : '暂无日K'}
                  </div>
                )}
              </div>
            )}
            <div className="border-t border-border px-3 py-1.5 text-[10px] text-muted">
              {mode === 'intraday'
                ? `分时来自腾讯 (09:30-12:00 / 13:00-16:00, 香港时间，共 330 分钟)，报价时间 ${intraday.data?.quote_time || '—'}`
                : `日K来自腾讯（前复权）${kline.data?.live_bar ? '，最后一根是当日进行中' : ''}；港股无涨跌停，图上不显示涨跌停标记`}
            </div>
          </section>
        </div>
        <div className="grid gap-1 sm:grid-cols-2 xl:grid-cols-12">
          <div className="h-full xl:col-span-4">
            <TrendCard activity={data?.activity} narrow />
          </div>
          <div className="h-full xl:col-span-4">
            <PositionCard p={data?.position} narrow />
          </div>
          <div className="h-full xl:col-span-4">
            <MaCard rows={data?.index_ma} cons={data?.constituent} />
          </div>
        </div>

      </div>
    </div>
  )
}
