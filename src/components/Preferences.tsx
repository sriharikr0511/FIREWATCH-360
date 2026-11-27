import { useEffect, useState } from 'react'
import { Check, RotateCcw, Settings2, X } from 'lucide-react'
import { defaultPreferences, type Preferences } from '../types/preferences'

export default function Preferences({ open, preferences, onSave, onClose }: {
  open: boolean
  preferences: Preferences
  onSave: (next: Preferences) => void
  onClose: () => void
}) {
  const [draft, setDraft] = useState<Preferences>(preferences)
  useEffect(() => { if (open) setDraft(preferences) }, [open, preferences])
  if (!open) return null

  const update = <K extends keyof Preferences>(key: K, value: Preferences[K]) => setDraft(current => ({ ...current, [key]: value }))

  return <div className="overlay-backdrop" onClick={onClose}>
    <section className="modal-shell prefs-modal" role="dialog" aria-label="Preferences" onClick={event => event.stopPropagation()}>
      <header className="modal-head">
        <div>
          <span className="method-kicker"><Settings2 size={14}/> WORKSPACE PREFERENCES</span>
          <h2>Preferences</h2>
          <p>These settings are saved in this browser and change the workspace immediately.</p>
        </div>
        <button className="icon-btn" onClick={onClose} aria-label="Close preferences"><X size={17}/></button>
      </header>

      <div className="modal-body prefs-body">
        <fieldset className="pref-group">
          <legend>Layout density</legend>
          <p>Compact reduces panel padding so more evidence fits on screen.</p>
          <div className="segmented">
            {(['comfortable', 'compact'] as const).map(value => <button key={value} className={draft.density === value ? 'active' : ''} onClick={() => update('density', value)}>{value === 'compact' ? 'Compact' : 'Comfortable'}</button>)}
          </div>
        </fieldset>

        <fieldset className="pref-group">
          <legend>Background refresh</legend>
          <p>How often the dashboard re-reads stored observations and analytics.</p>
          <select value={draft.autoRefreshSeconds} onChange={event => update('autoRefreshSeconds', Number(event.target.value))}>
            <option value={30}>Every 30 seconds</option>
            <option value={60}>Every minute</option>
            <option value={300}>Every 5 minutes</option>
            <option value={0}>Manual refresh only</option>
          </select>
        </fieldset>

        <fieldset className="pref-group two-col">
          <div>
            <legend>Default scope</legend>
            <select value={draft.defaultScope} onChange={event => update('defaultScope', event.target.value as Preferences['defaultScope'])}>
              <option>Global</option><option>India</option>
            </select>
          </div>
          <div>
            <legend>Default time range</legend>
            <select value={draft.defaultRange} onChange={event => update('defaultRange', event.target.value as Preferences['defaultRange'])}>
              <option value="24h">Last 24 hours</option>
              <option value="7d">Last 7 days</option>
              <option value="30d">Last 30 days</option>
            </select>
          </div>
        </fieldset>

        <fieldset className="pref-group">
          <legend>Display</legend>
          <label className="toggle-row"><input type="checkbox" checked={draft.showStatusBanners} onChange={event => update('showStatusBanners', event.target.checked)}/><span><b>Show data-state banners</b><small>Keep live, demo, stale and error banners visible above the dashboard.</small></span></label>
          <label className="toggle-row"><input type="checkbox" checked={draft.reduceMotion} onChange={event => update('reduceMotion', event.target.checked)}/><span><b>Reduce motion</b><small>Disable map fly-to easing and interface transitions where supported.</small></span></label>
        </fieldset>
      </div>

      <footer className="modal-foot">
        <button className="ghost-btn" onClick={() => setDraft(defaultPreferences)}><RotateCcw size={14}/> Reset to defaults</button>
        <div>
          <button className="ghost-btn" onClick={onClose}>Cancel</button>
          <button className="primary-btn" onClick={() => { onSave(draft); onClose() }}><Check size={15}/> Save preferences</button>
        </div>
      </footer>
    </section>
  </div>
}
