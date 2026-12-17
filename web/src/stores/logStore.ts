import { create } from 'zustand'
import type { LogRecord } from '../model'

export type Filter = { node: string; pipeline: string; level: string; search: string; code: string }
const empty: Filter = { node: '', pipeline: '', level: '', search: '', code: '' }

export const useLogFilter = create<Filter & { change: (patch: Partial<Filter>) => void; reset: () => void }>((set) => ({
  ...empty,
  change: (patch) => set(patch),
  reset: () => set(empty),
}))

export function tail(rows: LogRecord[], filter: Filter) {
  const term = filter.search.trim().toLowerCase()
  return rows
    .filter((row) => {
      if (filter.node && filter.node !== row.node_id) return false
      if (filter.pipeline && filter.pipeline !== row.pipeline_id) return false
      if (filter.level && filter.level !== row.level?.toUpperCase()) return false
      if (filter.code && filter.code !== row.fields?.error_code) return false
      if (!term) return true
      const fields = Object.entries(row.fields ?? {}).map(([key, value]) => key + '=' + value)
      return [row.message, ...fields].join(' ').toLowerCase().includes(term)
    })
    .toReversed()
}
