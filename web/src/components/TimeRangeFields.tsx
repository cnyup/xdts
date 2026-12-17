import { useId, useRef, useState } from 'react'
import * as Dialog from '@radix-ui/react-dialog'
import { CalendarClock, Check, ChevronDown, X } from 'lucide-react'
import { text } from '../i18n'
import { formatLocalTime, resolveTimeRange, timePresets } from '../timeRange'
import type { TimePreset, TimeRange, TimeRangeControl } from '../timeRange'

export function TimeRangeFields({ range }: { range: TimeRangeControl }) {
  const [open, setOpen] = useState(false)
  const [draft, setDraft] = useState<TimeRange>(range.value)
  const [openedAt, setOpenedAt] = useState(0)
  const [position, setPosition] = useState({ left: 12, top: 12 })
  const trigger = useRef<HTMLButtonElement>(null)
  const choices = useRef<HTMLFieldSetElement>(null)
  const id = useId()
  const zone = Intl.DateTimeFormat().resolvedOptions().timeZone
  const resolved = resolveTimeRange(draft, openedAt)
  const from = draft.preset === 'custom' ? draft.from : resolved.from ? formatLocalTime(Date.parse(resolved.from)) : ''
  const to = draft.preset === 'custom' ? draft.to : resolved.to ? formatLocalTime(Date.parse(resolved.to)) : ''
  const label = range.value.preset === 'custom'
    ? `${range.value.from.replace('T', ' ') || text.unboundedStart} — ${range.value.to.replace('T', ' ') || text.unboundedEnd}`
    : timePresets.find(preset => preset.value === range.value.preset)?.label ?? text.customTimeRange
  const presets = [...timePresets, { value: 'custom', label: text.customTimeRange }] as const

  function changeOpen(next: boolean) {
    if (next) {
      const rectangle = trigger.current?.getBoundingClientRect()
      const width = Math.min(640, window.innerWidth - 24)
      setPosition({ left: Math.max(12, Math.min((rectangle?.right ?? width + 12) - width, window.innerWidth - width - 12)), top: window.innerWidth <= 520 ? 12 : Math.max(12, Math.min((rectangle?.bottom ?? 92) + 8, window.innerHeight - 460)) })
      setDraft({ ...range.value }); setOpenedAt(Date.now())
    }
    setOpen(next)
  }
  function choose(preset: TimePreset) { setDraft({ preset, from: preset === 'custom' ? from : '', to: preset === 'custom' ? to : '' }) }
  function apply() {
    if (resolved.error) return
    range.onChange({ ...draft }); setOpen(false)
  }

  return <div className="time-range-control">
    <span className="time-range-caption">{text.timeRange}</span>
    <div className="time-range-buttons"><Dialog.Root open={open} onOpenChange={changeOpen}>
      <Dialog.Trigger asChild><button ref={trigger} type="button" className="time-range-trigger" data-testid="time-range-trigger" aria-label={`${text.timeRange}${text.colon}${label}`} title={label}><CalendarClock size={16} /><span>{label}</span><ChevronDown size={14} /></button></Dialog.Trigger>
      <Dialog.Portal><Dialog.Overlay className="time-range-overlay" /><Dialog.Content className="time-range-popover" data-testid="time-range-popover" style={{ ...position, maxHeight: `calc(100dvh - ${position.top + 12}px)` }} onOpenAutoFocus={event => { event.preventDefault(); choices.current?.querySelector<HTMLInputElement>('input:checked')?.focus() }}>
        <div className="time-range-heading"><div><Dialog.Title>{text.timeRange}</Dialog.Title><Dialog.Description>{text.timeRangeDraftHint}</Dialog.Description></div><Dialog.Close asChild><button className="icon-button" type="button" aria-label={text.close}><X size={17} /></button></Dialog.Close></div>
        <div className="time-range-body"><fieldset className="time-range-absolute"><legend>{text.absoluteTimeRange}</legend><label htmlFor={`${id}-from`}><span>{text.dateFrom}</span><input id={`${id}-from`} type="datetime-local" step="1" value={from} aria-invalid={Boolean(resolved.error)} aria-describedby={resolved.error ? `${id}-error` : `${id}-zone`} onChange={event => setDraft({ preset: 'custom', from: event.target.value, to })} /></label><label htmlFor={`${id}-to`}><span>{text.dateTo}</span><input id={`${id}-to`} type="datetime-local" step="1" value={to} aria-invalid={Boolean(resolved.error)} aria-describedby={resolved.error ? `${id}-error` : `${id}-zone`} onChange={event => setDraft({ preset: 'custom', from, to: event.target.value })} /></label><p id={`${id}-zone`} className="time-range-zone">{text.browserTimeZone}{text.colon}<strong>{zone}</strong></p><p className="time-range-help">{text.timeRangeInclusiveHint}</p>{resolved.error && <p id={`${id}-error`} className="form-error" role="alert">{resolved.error}</p>}</fieldset>
          <fieldset className="time-range-presets" ref={choices}><legend>{text.relativeTimeRange}</legend>{presets.map(preset => <label className={`time-range-choice ${draft.preset === preset.value ? 'selected' : ''}`} key={preset.value}><input type="radio" name={`${id}-preset`} value={preset.value} checked={draft.preset === preset.value} onChange={() => choose(preset.value)} /><span>{preset.label}</span>{draft.preset === preset.value && <Check size={15} aria-hidden="true" />}</label>)}</fieldset>
        </div>
        <div className="time-range-footer"><span>{text.timeRangeApplyHint}</span><Dialog.Close asChild><button type="button" className="button secondary small">{text.cancel}</button></Dialog.Close><button type="button" className="button primary small" data-testid="time-range-apply" disabled={Boolean(resolved.error)} onClick={apply}>{text.applyTimeRange}</button></div>
      </Dialog.Content></Dialog.Portal>
    </Dialog.Root></div>
  </div>
}
