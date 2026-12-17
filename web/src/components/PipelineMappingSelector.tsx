import { ArrowRight } from 'lucide-react'
import { text } from '../i18n'
import type { Mapping } from '../model'
import { isSingleTablePair, mappingNames } from '../schema'

export function PipelineMappingSelector({
  id,
  mappings,
  selected,
  disabled,
  onChange,
}: {
  id: string
  mappings: Mapping[]
  selected: string[]
  disabled: boolean
  onChange: (selected: string[]) => void
}) {
  return (
    <div
      id={id}
      className="pipeline-mapping-selector"
      role="group"
      aria-label={text.mappingConfiguration}
      aria-describedby={`${id}-priority`}
    >
      <details id={`${id}-priority`} className="callout pipeline-mapping-guidance">
        <summary>{text.pipelineMappingPriorityTitle}</summary>
        <ul>
          <li>{text.pipelineMappingPriority}</li>
          <li>{text.pipelineMappingOverride}</li>
          <li>{text.pipelineMappingConflict}</li>
        </ul>
        <p>{text.pipelineMappingExample}</p>
      </details>
      <div className="pipeline-mapping-options">
        {mappings.length ? (
          mappings.map((mapping) => {
            const names = mappingNames(mapping),
              checked = selected.includes(mapping.id)
            return (
              <label className={`pipeline-mapping-option${checked ? ' is-selected' : ''}`} key={mapping.id}>
                <input
                  type="checkbox"
                  value={mapping.id}
                  checked={checked}
                  disabled={disabled}
                  onChange={(event) =>
                    onChange(
                      event.target.checked ? [...selected, mapping.id] : selected.filter((value) => value !== mapping.id),
                    )
                  }
                />
                <span>
                  <strong>{mapping.name}</strong>
                  <span className="pipeline-mapping-option-route">
                    <code>{names.sourceLabel}</code>
                    <ArrowRight size={14} aria-hidden="true" />
                    <code>{names.targetLabel}</code>
                  </span>
                </span>
                <span className={`mapping-rule-badge ${isSingleTablePair(mapping) ? 'is-single' : ''}`}>
                  {isSingleTablePair(mapping) ? text.singleTableRule : text.defaultMappingRule}
                </span>
              </label>
            )
          })
        ) : (
          <p className="callout">
            {text.empty} · {text.mappingSelectHint}
          </p>
        )}
        {selected
          .filter((value) => !mappings.some((mapping) => mapping.id === value))
          .map((value) => (
            <label className="pipeline-mapping-option is-missing" key={value}>
              <input
                type="checkbox"
                checked
                disabled={disabled}
                onChange={() => onChange(selected.filter((id) => id !== value))}
              />
              <code>{value}</code>
            </label>
          ))}
      </div>
    </div>
  )
}
