import { Link, useLocation } from 'react-router-dom'
import { Building2, Globe2, LineChart } from 'lucide-react'
import { cn } from '@/lib/cn'

/** 三个市场面板: A 股看板 (/) / 美股看盘 (/us) / 港股看盘 (/hk)。
 *  只列这三个页面 —— 自选/策略/回测等是 A 股数据链路的工具页, 不属于「市场面板」,
 *  混进来会让切换器变成第二个主导航。 */
const MARKETS = [
  { id: 'cn', label: 'A股', to: '/', hint: 'A股看板', icon: LineChart },
  { id: 'us', label: '美股', to: '/us', hint: '美股看盘', icon: Globe2 },
  { id: 'hk', label: '港股', to: '/hk', hint: '港股看盘', icon: Building2 },
] as const

type MarketId = (typeof MARKETS)[number]['id']

/** 当前市场: /us 归美股, /hk 归港股, 其余一律归 A 股。
 *  侧栏用它决定底部行情显示哪套指数、导航区是否标注「A 股工具」。 */
export function useActiveMarket(): MarketId {
  const { pathname } = useLocation()
  if (pathname === '/us' || pathname.startsWith('/us/')) return 'us'
  if (pathname === '/hk' || pathname.startsWith('/hk/')) return 'hk'
  return 'cn'
}

/** 侧栏顶部市场切换 —— 固定不随菜单滚动, 任一页面都能一键换市场。
 *  rail=true 时收缩为竖排图标, 只保留 title 提示。 */
export function MarketSwitch({ rail = false }: { rail?: boolean }) {
  const active = useActiveMarket()
  return (
    <div className={cn('tsp-market-switch', rail && 'tsp-market-switch--rail')} role="group" aria-label="切换市场面板">
      {MARKETS.map(m => {
        const Icon = m.icon
        const isActive = m.id === active
        return (
          <Link
            key={m.id}
            to={m.to}
            aria-current={isActive ? 'page' : undefined}
            aria-label={rail ? m.hint : undefined}
            title={rail ? m.hint : `${m.hint} · 切换市场`}
            className="tsp-market-switch-item"
          >
            <Icon className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
            {!rail && <span>{m.label}</span>}
          </Link>
        )
      })}
    </div>
  )
}
