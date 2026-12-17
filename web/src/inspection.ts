import { useEffect, useState } from 'react'
import { errorMessage, request } from './api'
import type { Command, MetadataResult, Revision } from './model'

type Inspection = {
  node: string
  pipeline: string
  revision: Revision
  action: 'key-tables' | 'key-columns' | 'read-position'
  schema?: string
  table?: string
}

const reasons: Record<string, string> = {
  'snapshot table requires primary key': '源表没有主键。请先在管道映射中配置可唯一定位行的键列。',
  'snapshot configured key does not exist': '映射配置的键列在源表中不存在，请检查映射。',
  'source binlog is not enabled': '源库尚未启用 Binlog。',
  'the pipeline does not synchronize that table': '所选表不在当前管道的同步范围内，请刷新表列表。',
  'key exceeds 8 columns': '当前操作最多支持 8 个键列。',
}
export async function inspectPipeline(input: Inspection, signal: AbortSignal) {
  const { node, revision, action, pipeline, schema, table } = input
  const submitted = await request<Command>(
    '/nodes/' + encodeURIComponent(node) + '/commands',
    'POST',
    { action, pipeline_id: pipeline, schema, table },
    { revision, signal },
  )
  if (!submitted?.id) throw new Error('节点未返回命令 ID。')
  let current = submitted
  while (!signal.aborted) {
    if (
      current.id !== submitted.id ||
      current.node_id !== node ||
      current.pipeline_id !== pipeline ||
      current.action !== action ||
      (schema && (current.schema !== schema || current.table !== table))
    )
      throw new Error('节点返回的管道或库表不匹配，请重试。')
    if (current.status === 'SUCCEEDED') return current
    if (!['PENDING', 'RUNNING', 'SENT'].includes(current.status))
      throw new Error(
        Object.hasOwn(reasons, current.message) ? reasons[current.message] : current.message || '节点读取失败。',
      )
    await new Promise<void>((resolve) => window.setTimeout(resolve, 500))
    current = await request<Command>('/commands/' + encodeURIComponent(current.id) + '/get', 'POST', {}, { signal })
  }
  throw new Error('读取已取消。')
}

type Result = { key: string; metadata?: MetadataResult; error?: string }
function useMetadata(input: Inspection | undefined, attempt: number) {
  const [result, setResult] = useState<Result>()
  const key = JSON.stringify([input, attempt])
  useEffect(() => {
    if (!input) return
    const controller = new AbortController()
    const timer = window.setTimeout(async () => {
      try {
        const result = await inspectPipeline(input, AbortSignal.any([controller.signal, AbortSignal.timeout(25000)]))
        if (!controller.signal.aborted) setResult({ key, metadata: result.metadata ?? {} })
      } catch (e) {
        if (!controller.signal.aborted) setResult({ key, error: errorMessage(e) })
      }
    }, 100)
    return () => {
      window.clearTimeout(timer)
      controller.abort()
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps -- key 包含请求参数和重试次数
  }, [key])
  const current = result?.key === key ? result : undefined
  return { loading: !!input && !current, error: current?.error, data: current?.metadata }
}

// 库表名来自生效的管道映射。切换表、管道或配置后忽略旧请求的响应。
export function useKeyMetadata(node: string, pipeline: string, revision: Revision) {
  const [attempt, retry] = useState(0)
  const [selection, select] = useState({ schema: '', table: '' })
  const base = { node, pipeline, revision }
  const catalog = useMetadata(pipeline ? { ...base, action: 'key-tables' } : undefined, attempt)
  const tables = catalog.data?.tables ?? []
  const schemas = Array.from(new Set(tables.map((t) => t.schema)))
  const schema = schemas.length === 1 ? schemas[0]! : schemas.includes(selection.schema) ? selection.schema : ''
  const names = tables.filter((t) => t.schema === schema).map((t) => t.name)
  const table =
    names.length === 1
      ? names[0]!
      : selection.schema === schema && names.includes(selection.table)
        ? selection.table
        : ''
  const keys = useMetadata(table ? { ...base, action: 'key-columns', schema, table } : undefined, attempt)
  const target = keys.data?.tables?.[0]
  const columns = keys.data?.columns ?? []
  return {
    schemas,
    schema,
    names,
    table,
    columns,
    target,
    select,
    reload: () => {
      select({ schema: '', table: '' })
      retry((v) => v + 1)
    },
    loading: catalog.loading ? '正在读取管道内的源表…' : keys.loading ? '正在识别键列与目标表…' : '',
    error:
      catalog.error ||
      keys.error ||
      (catalog.data && !tables.length
        ? '当前管道没有匹配到可操作的源表。'
        : keys.data && (!columns.length || !target)
          ? '未识别到可用的键列或目标表。'
          : ''),
  }
}
