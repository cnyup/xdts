import { useState } from 'react'
import { text } from './i18n'
import { useConsole } from './store'

export const timePresets = [
  { value: '15m', milliseconds: 15 * 60_000, label: text.last15Minutes },
  { value: '30m', milliseconds: 30 * 60_000, label: text.last30Minutes },
  { value: '1h', milliseconds: 60 * 60_000, label: text.last1Hour },
  { value: '3h', milliseconds: 3 * 60 * 60_000, label: text.last3Hours },
  { value: '1d', milliseconds: 24 * 60 * 60_000, label: text.last1Day },
  { value: '7d', milliseconds: 7 * 24 * 60 * 60_000, label: text.last7Days },
] as const

export type TimePreset = 'custom' | typeof timePresets[number]['value']
export interface TimeRange { preset: TimePreset; from: string; to: string }
export interface ResolvedTimeRange { active: boolean; from?: string; to?: string; error: string; key: string }
export interface TimeRangeControl { value: TimeRange; resolved: ResolvedTimeRange; refreshVersion: number; onChange: (value: TimeRange) => void }

export function formatLocalTime(instant: number): string {
  const date = new Date(instant)
  const pad = (value: number) => String(value).padStart(2, '0')
  return `${String(date.getFullYear()).padStart(4, '0')}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`
}

function localInstant(value: string, end: boolean): number | undefined {
  if (!value) return undefined
  const match = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,3}))?)?$/.exec(value)
  if (!match) return NaN
  const date = new Date(value)
  if (!Number.isFinite(date.valueOf()) || date.getFullYear() !== Number(match[1]) || date.getMonth() + 1 !== Number(match[2]) || date.getDate() !== Number(match[3]) || date.getHours() !== Number(match[4]) || date.getMinutes() !== Number(match[5]) || date.getSeconds() !== Number(match[6] ?? 0)) return NaN
  // 先取选定分钟或秒的最后一毫秒，再由 resolveTimeRange 补齐服务端闭区间的纳秒精度。
  return date.valueOf() + (end && !match[7] ? match[6] ? 999 : 59_999 : 0)
}

export function resolveTimeRange(value: TimeRange, now: number): ResolvedTimeRange {
  const preset = timePresets.find(item => item.value === value.preset)
  const from = preset ? now - preset.milliseconds : localInstant(value.from, false)
  const to = preset ? now : localInstant(value.to, true)
  // key 记用户的选择，不记解析出的时刻：预设范围的窗口随每次刷新前移，key 不随之变。
  const key = JSON.stringify([value.preset, value.from, value.to])
  if (from !== undefined && !Number.isFinite(from) || to !== undefined && !Number.isFinite(to)) return { active: true, error: text.invalidTime, key }
  if (from !== undefined && to !== undefined && from > to) return { active: true, error: text.invalidTimeRange, key }
  let toISO = to === undefined ? undefined : new Date(to).toISOString()
  if (!preset && value.to && !/\.\d+$/.test(value.to)) toISO = toISO?.replace(/\.999Z$/, '.999999999Z')
  return { active: true, from: from === undefined ? undefined : new Date(from).toISOString(), to: toISO, error: '', key }
}

export function timeMatches(at: string, range: ResolvedTimeRange): boolean {
  if (range.error) return false
  if (!range.active) return true
  const instant = Date.parse(at)
  return Number.isFinite(instant) && (!range.from || instant >= Date.parse(range.from)) && (!range.to || instant <= Date.parse(range.to))
}

export function useTimeRange(): TimeRangeControl {
  const updatedAt = useConsole(state => state.updatedAt)
  const refreshVersion = useConsole(state => state.refreshVersion)
  const [value, setValue] = useState<TimeRange>({ preset: '15m', from: '', to: '' })
  const [selectedAt, setSelectedAt] = useState(() => Date.now())
  const refreshedAt = Date.parse(updatedAt)
  const now = Number.isFinite(refreshedAt) ? Math.max(selectedAt, refreshedAt) : selectedAt
  return { value, resolved: resolveTimeRange(value, now), refreshVersion,
    onChange(next) { setSelectedAt(Date.now()); setValue(next) },
  }
}
