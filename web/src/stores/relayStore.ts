import { create } from 'zustand'
import { errorMessage, request } from '../api'

export interface Route {
  peer_id: string
  device_id: string
  lan: boolean
  global: boolean
  relay_only: boolean
  active: number
  capacity: number
  mode: 'direct' | 'relay' | 'offline'
  via?: string
  streams: number
  rtt_ms: number
  retries: number
}

export interface NodeReport {
  node_id: string
  received_at: string
  links: { peer_id: string; via?: string; streams: number; rtt_us: number }[]
}

interface Transport {
  node_reports?: NodeReport[]
  peer_id: string
  device_id: string
  relay: { permanent: number; active: number; capacity: number; refused: number; bytes: number; missing: number }
  directory_ready: boolean
  directory_version: number
  routes: Route[]
  relayed_streams: number
  direct_dials: number
  relay_dials: number
  failures: number
}

interface RelayState {
  data?: Transport
  at: string
  loading: boolean
  error: string
  refresh: () => Promise<void>
  clear: () => void
}

export const useRelay = create<RelayState>((set, get) => {
  let pending: AbortController | undefined
  return {
    loading: false,
    at: '',
    error: '',
    async refresh() {
      if (get().loading || document.hidden) return
      pending = new AbortController()
      const { signal } = pending
      set({ loading: true })
      try {
        const data = await request<Transport>('/transport', 'POST', undefined, { signal })
        if (!signal.aborted) set({ data, error: '', at: new Date().toISOString() })
      } catch (err) {
        if (!signal.aborted) set({ error: errorMessage(err) })
      } finally {
        if (!signal.aborted) set({ loading: false })
      }
    },
    clear() {
      pending?.abort()
      set({ data: undefined, error: '', at: '', loading: false })
    },
  }
})
