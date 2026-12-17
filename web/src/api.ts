import { text } from './i18n'
import type { Revision } from './model'

export class ApiError extends Error {
  constructor(public status: number, message: string) { super(message) }
}

// 请求超时后解除加载状态，避免轮询或保存操作一直等待。
const requestTimeoutMilliseconds = 35_000

// 读取响应体也受超时限制，请求结束后清除计时器。
function attempt(signal?: AbortSignal) {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), requestTimeoutMilliseconds)
  return { signal: signal ? AbortSignal.any([signal, controller.signal]) : controller.signal, timedOut: () => controller.signal.aborted, finish: () => clearTimeout(timer) }
}

interface RequestOptions { signal?: AbortSignal; revision?: Revision }

export async function request<T>(path: string, method = 'POST', body?: unknown, options?: RequestOptions): Promise<T> {
  return (await requestWithHeaders<T>(path, method, body, options)).data
}

export async function requestWithHeaders<T>(path: string, method: string, body: unknown, { signal, revision }: RequestOptions = {}) {
  const url = new URL(`/api${path}`, window.location.origin)
  // 更新和删除都通过 POST 提交，具体操作由路径后缀指定。
  if (method === 'PUT' || method === 'DELETE') url.pathname = `${url.pathname.replace(/\/$/, '')}/${method === 'PUT' ? 'update' : 'delete'}`
  const call = attempt(signal)
  try {
    let response: Response
    try {
      response = await fetch(`${url.pathname}${url.search}`, {
        method: 'POST',
        credentials: 'same-origin',
        headers: { ...(revision === undefined ? {} : { 'X-XDTS-Revision': String(revision) }), Accept: 'application/json', 'Content-Type': 'application/json', 'X-XDTS-Request': '1' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: call.signal,
      })
    } catch { throw new ApiError(0, call.timedOut() ? text.requestTimeout : text.networkError) }
    let result: unknown
    let readable = true
    try { result = await response.json() } catch {
      if (call.timedOut()) throw new ApiError(0, text.requestTimeout)
      readable = false
    }
    if (!response.ok) {
      const message = readable && result && typeof result === 'object' && 'error' in result && typeof result.error === 'string' ? result.error : text.unknownError
      if (response.status === 409 && message === 'configuration revision conflict') throw new ApiError(409, text.revisionConflict)
      throw new ApiError(response.status, response.status === 401 && path !== '/login' ? text.sessionExpired : message)
    }
    // 代理可能返回状态码为 200 的 HTML 回退页，必须先验证 JSON。
    if (!readable) throw new ApiError(response.status, text.invalidResponse)
    return { data: result as T, headers: response.headers }
  } finally { call.finish() }
}

export function errorMessage(error: unknown): string { return error instanceof Error ? error.message : text.unknownError }

export async function downloadNodeDeployment(id: string, signal?: AbortSignal): Promise<void> {
  const call = attempt(signal)
  let blob: Blob
  try {
    let response: Response
    try {
      response = await fetch(`/api/nodes/${encodeURIComponent(id)}/deployment`, {
        method: 'POST', credentials: 'same-origin', cache: 'no-store',
        headers: { Accept: 'application/gzip', 'Content-Type': 'application/json', 'X-XDTS-Request': '1' }, body: '{}',
        signal: call.signal,
      })
    } catch { throw new ApiError(0, call.timedOut() ? text.requestTimeout : text.networkError) }
    if (!response.ok) {
      const result: unknown = await response.json().catch(() => null)
      const message = result && typeof result === 'object' && 'error' in result && typeof result.error === 'string' ? result.error : text.unknownError
      throw new ApiError(response.status, response.status === 401 ? text.sessionExpired : message)
    }
    try { blob = await response.blob() } catch { throw new ApiError(0, call.timedOut() ? text.requestTimeout : text.networkError) }
  } finally { call.finish() }
  if (signal?.aborted) return
  const url = URL.createObjectURL(blob)
  const anchor = document.createElement('a')
  anchor.href = url
  anchor.download = `xdts-node-${id}.tar.gz`
  document.body.append(anchor)
  anchor.click()
  anchor.remove()
  window.setTimeout(() => URL.revokeObjectURL(url), 1000)
}
