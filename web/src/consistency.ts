// 与 core、telemetry 的一致性检查 JSON 对齐。未写入的计数、开关和列表可能省略。
export interface ConsistencyCheck {
  id: string
  pipeline_id: string
  name: string
  description?: string
  enabled?: boolean
  interval_seconds: number
  recheck_seconds: number
  max_rows: number
  include?: string[]
  exclude?: string[]
  consistency_mode: 'EVENTUAL'
  auto_repair?: boolean
  repair_delete?: boolean
  repair_limit: number
}

export interface ConsistencyCounts {
  matched?: number
  pending?: number
  different?: number
  incomplete?: number
  unsupported?: number
  failed?: number
  repairing?: number
}

interface Key { values?: string[] }

export interface ConsistencyProblem {
  schema: string
  table: string
  status: string
  reason?: string
  source_tables?: string[]
  source_rows?: number
  target_rows?: number
  source_only?: number
  target_only?: number
  changed?: number
  partial?: boolean
  repairable?: boolean
  repair_reason?: string
  fingerprint?: string
  first_seen_at?: string
  source_only_keys?: Key[]
  target_only_keys?: Key[]
  changed_keys?: Key[]
  more_differences?: boolean
}

export interface ConsistencyState {
  id: string
  pipeline_id: string
  status?: string
  last_cycle_at?: string
  next_cycle_at?: string
  next_recheck_at?: string
  next_repair_at?: string
  counts?: ConsistencyCounts
  message?: string
  problems?: ConsistencyProblem[]
  cycle?: { kind: string; stage: string; started_at: string; node_id: string }
  truncated?: boolean
}

export interface ConsistencyResult {
  id: string
  check_id: string
  pipeline_id: string
  kind: string
  manual?: boolean
  status: string
  finished_at: string
  duration_ms?: number
  counts?: ConsistencyCounts
  message?: string
  samples?: { schema: string; table: string; kind: string; key?: Key }[]
  repair_commands?: number
  repair_keys?: number
}
