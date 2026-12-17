import type { Snapshot } from '../model'

// 每次连接先接收当前快照，后续仅替换有变化的集合。浏览器自动携带会话 Cookie。
export function subscribeEvents(receive: (patch: Partial<Snapshot>, initial: boolean) => void, failed: () => void) {
  if (typeof EventSource === 'undefined') return () => {}
  let stream: EventSource | undefined
  let retry = 1000
  let timer: number | undefined
  let stopped = false
  function connect() {
    if (stopped) return
    const source = new EventSource('/api/events')
    stream = source
    let initial = true
    function disconnected() {
      if (stopped || stream !== source) return
      source.close()
      stream = undefined
      failed()
      timer = window.setTimeout(connect, retry)
      retry = Math.min(30000, retry * 2)
    }
    source.onmessage = event => {
      if (stopped || stream !== source) return
      try {
        const patch: unknown = JSON.parse(event.data)
        if (!patch || typeof patch !== 'object' || Array.isArray(patch)) throw new Error('Invalid update')
        receive(patch as Partial<Snapshot>, initial)
        initial = false
        retry = 1000
      } catch { disconnected() }
    }
    source.onerror = disconnected
  }
  connect()
  return () => {
    stopped = true
    stream?.close()
    window.clearTimeout(timer)
  }
}
