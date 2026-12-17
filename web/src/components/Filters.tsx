import { useRef } from 'react'
import { RotateCcw, Search, X } from 'lucide-react'
import { text } from '../i18n'
import type { TimeRangeControl } from '../timeRange'

type Control = {
  label: string
  value: string
  onChange: (value: string) => void
}

export function SearchField({ label, value, onChange, placeholder = label }: Control & { placeholder?: string }) {
  const input = useRef<HTMLInputElement>(null)
  function clear() {
    onChange('')
    input.current?.focus()
  }
  return (
    <div className="search-box">
      <Search size={16} aria-hidden="true" />
      <input
        ref={input}
        aria-label={label}
        placeholder={placeholder}
        value={value}
        onChange={(event) => onChange(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === 'Escape' && !event.nativeEvent.isComposing && value) {
            event.stopPropagation()
            clear()
          }
        }}
      />
      {value && (
        <button type="button" className="clear-search" aria-label={'清空' + label} onClick={clear}>
          <X size={15} />
        </button>
      )}
    </div>
  )
}

export function FilterSelect({
  label,
  value,
  onChange,
  options,
}: Control & {
  options: { value: string; label: string }[]
}) {
  const selected = options.find((item) => item.value === value)
  return (
    <label className="filter-box" data-selected={Boolean(value)}>
      <span>{label}</span>
      <select
        aria-label={label}
        value={value}
        title={selected?.label || value || text.all}
        onChange={(event) => onChange(event.target.value)}
      >
        <option value="">{text.all}</option>
        {value && !selected && <option value={value}>{value}（已失效）</option>}
        {options.map((item) => (
          <option key={item.value} value={item.value}>
            {item.label || item.value}
          </option>
        ))}
      </select>
    </label>
  )
}

export function ResetFilters({
  active,
  onReset,
  range,
}: {
  active: boolean
  onReset: () => void
  range?: TimeRangeControl
}) {
  if (!active && (!range || range.value.preset === '15m')) return null
  return (
    <button
      type="button"
      className="text-link small reset-filters"
      onClick={() => {
        onReset()
        range?.onChange({ preset: '15m', from: '', to: '' })
      }}
    >
      <RotateCcw size={14} aria-hidden="true" />
      {text.clearFilter}
    </button>
  )
}
