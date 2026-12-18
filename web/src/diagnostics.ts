const syncStages: Record<string, string> = {
  SELECT: '读取源库',
  EXTRACT: '提取数据',
  TRANSFORM: '转换数据',
  LOAD: '写入目标',
  PIPELINE: '管道',
}

export function syncStageName(stage?: string) {
  return syncStages[stage?.toUpperCase() ?? ''] ?? (stage || '—')
}

export const traceStages = [
  { value: 'extract', label: '采集与过滤' },
  { value: 'dispatch', label: '投递数据' },
  { value: 'transform', label: '转换数据' },
  { value: 'load', label: '写入目标' },
  { value: 'checkpoint', label: '保存位点' },
  { value: 'transform_journal', label: '转换记录' },
  { value: 'load_journal', label: '写入记录' },
]
