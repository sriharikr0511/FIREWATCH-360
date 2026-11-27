import { useEffect, useRef, useState } from 'react'
import { Check, ChevronDown, FlaskConical, Globe2, Radio } from 'lucide-react'
import type { DataEnvironment } from '../types/preferences'

const options: { value: DataEnvironment; label: string; description: string; icon: typeof Globe2 }[] = [
  { value: 'auto', label: 'Auto (backend)', description: 'Follow the live backend and fall back to demo only when no key is configured.', icon: Globe2 },
  { value: 'live', label: 'Live NASA feed', description: 'Stored NASA FIRMS observations. Shows WAITING or ERROR instead of demo rows.', icon: Radio },
  { value: 'demo', label: 'Demo dataset', description: 'Isolated sample observations, always labelled DEMO and never mixed with live rows.', icon: FlaskConical },
]

export default function DemoEnvironment({ value, onChange, configured, live }: {
  value: DataEnvironment
  onChange: (next: DataEnvironment) => void
  configured: boolean
  live: boolean
}) {
  const [open, setOpen] = useState(false)
  const wrap = useRef<HTMLDivElement>(null)
  useEffect(() => {
    if (!open) return
    const close = (event: MouseEvent) => { if (wrap.current && !wrap.current.contains(event.target as Node)) setOpen(false) }
    const escape = (event: KeyboardEvent) => { if (event.key === 'Escape') setOpen(false) }
    document.addEventListener('mousedown', close)
    document.addEventListener('keydown', escape)
    return () => { document.removeEventListener('mousedown', close); document.removeEventListener('keydown', escape) }
  }, [open])

  const selected = options.find(option => option.value === value) || options[0]
  const status = value === 'demo' ? 'DEMO' : !configured ? 'NO KEY' : live ? 'LIVE' : 'WAITING'

  return <div className="env-switch" ref={wrap}>
    <button className="env-trigger" onClick={() => setOpen(current => !current)} aria-haspopup="menu" aria-expanded={open} title="Choose the data environment">
      <span className="source-orbit"><selected.icon size={13}/></span>
      <span className="env-label">ENVIRONMENT <i className={live && value !== 'demo' ? 'is-live' : ''}>{status}</i></span>
      <ChevronDown size={13}/>
    </button>
    {open && <div className="env-menu" role="menu">
      <div className="env-menu-head">Data environment <small>Selection is saved in this browser</small></div>
      {options.map(option => {
        const Icon = option.icon
        return <button key={option.value} role="menuitemradio" aria-checked={value === option.value} className={value === option.value ? 'active' : ''} onClick={() => { onChange(option.value); setOpen(false) }}>
          <span className="env-option-icon"><Icon size={15}/></span>
          <span><b>{option.label}{option.value === 'live' && !configured && <em>key missing</em>}</b><small>{option.description}</small></span>
          {value === option.value && <Check size={15}/>}
        </button>
      })}
      <div className="env-menu-foot">Demo rows are never included in live API responses.</div>
    </div>}
  </div>
}
