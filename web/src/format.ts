export function formatDate(value: string): string {
  if (!value || value.startsWith('0001-')) return '—'
  const date = new Date(value)
  return Number.isNaN(date.valueOf()) ? '—' : date.toLocaleString('zh-CN', { hour12: false })
}
export function formatNumber(value: number): string { return Number.isFinite(value) ? value.toLocaleString('zh-CN') : '—' }
