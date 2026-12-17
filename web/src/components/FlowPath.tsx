import { Pause, Play } from 'lucide-react'
import '../styles/flow.css'

// 按路径长度计算数据包位置，兼顾折线和反向边。
export function FlowPath({
  d,
  duration = 2.4,
  delay = 0,
  color,
  end,
}: {
  d: string
  duration?: number
  delay?: number
  color: string
  end?: [number, number]
}) {
  return (
    <g
      className="flow-packet"
      aria-hidden="true"
      pointerEvents="none"
      fill="none"
      stroke={color}
      strokeLinecap="round"
      style={{ animationDuration: duration + 's', animationDelay: delay + 's' }}
    >
      <path d={d} pathLength="100" strokeWidth="9" strokeDasharray="7 93" opacity=".19" />
      <path d={d} pathLength="100" strokeWidth="4" strokeDasharray="7 93" />
      <path d={d} pathLength="100" strokeWidth="2" strokeDasharray="1 99" stroke="white" />
      {end && <circle cx={end[0]} cy={end[1]} r="6" strokeWidth="2" />}
    </g>
  )
}

export function FlowToggle({ paused, onChange }: { paused: boolean; onChange: (value: boolean) => void }) {
  const label = paused ? '播放传输动画' : '暂停传输动画'
  return (
    <button type="button" aria-label={label} title={label} className="flow-toggle" onClick={() => onChange(!paused)}>
      {paused ? <Play size={14} /> : <Pause size={14} />}
    </button>
  )
}
