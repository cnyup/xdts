import { useEffect, useEffectEvent } from 'react'

// 标签页隐藏期间暂停轮询，恢复可见时立即刷新并重新计时。
export function useVisibleInterval(callback: () => void, milliseconds: number, enabled = true, immediate = false) {
  const tick = useEffectEvent(callback)
  useEffect(() => {
    if (!enabled) return
    let timer: number
    function sync(run: boolean) {
      window.clearInterval(timer)
      if (document.hidden) return
      if (run) tick()
      timer = window.setInterval(tick, milliseconds)
    }
    const onChange = () => sync(true)
    sync(immediate)
    document.addEventListener('visibilitychange', onChange)
    return () => {
      document.removeEventListener('visibilitychange', onChange)
      window.clearInterval(timer)
    }
  }, [milliseconds, enabled, immediate])
}
