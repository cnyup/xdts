import type { Pipeline } from './model'

export function analyzeTopology(pipelines: Pipeline[]) {
  const graph = new Map<string, string[]>()
  const ddl = new Map<string, string[]>()
  const loops = new Set<string>()
  function add(g: Map<string, string[]>, from: string, to: string) {
    const targets = g.get(from) ?? []
    targets.push(to)
    g.set(from, targets)
  }
  function reaches(g: Map<string, string[]>, from: string, to: string) {
    const seen = new Set<string>()
    const stack = [from]
    while (stack.length) {
      const node = stack.pop()!
      if (node === to) return true
      if (seen.has(node)) continue
      seen.add(node)
      stack.push(...g.get(node) ?? [])
    }
    return false
  }
  for (const p of pipelines) {
    if (!p.source_id || !p.target_id) return { loops, error: '请先补齐管道两端的数据源。' }
    if (p.source_id === p.target_id) return { loops, error: '源和目标不能使用同一个数据源。' }
    add(graph, p.source_id, p.target_id)
    if (p.parameters.sync_ddl) add(ddl, p.source_id, p.target_id)
  }
  for (const p of pipelines) {
    const params = p.parameters
    if (params.sync_ddl && reaches(ddl, p.target_id!, p.source_id!)) {
      return { loops, error: p.name + ' 形成 DDL 环路，请关闭一个方向的 DDL 同步。' }
    }
    if (reaches(graph, p.target_id!, p.source_id!)) {
      loops.add(p.id)
      if (params.skip_load_exception || params.skip_select_exception || params.skip_ddl_exception) {
        return { loops, error: p.name + ' 在环路中，不能跳过异常。' }
      }
    }
  }
  return { loops, error: '' }
}
