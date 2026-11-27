import { CircleAlert, CheckCircle2, Info, BellOff, RefreshCw, Trash2, X, Bell } from 'lucide-react'
import type { NotificationFeed, NotificationItem } from '../hooks/useNotificationFeed'

const toneIcon = { error: CircleAlert, warning: CircleAlert, success: CheckCircle2, info: Info }

function relative(value: string | null) {
  if (!value) return 'just now'
  const then = new Date(value).getTime()
  if (Number.isNaN(then)) return 'just now'
  const seconds = Math.max(0, Math.round((Date.now() - then) / 1000))
  if (seconds < 60) return `${seconds}s ago`
  if (seconds < 3600) return `${Math.round(seconds / 60)}m ago`
  if (seconds < 86400) return `${Math.round(seconds / 3600)}h ago`
  return new Date(value).toLocaleString()
}

export default function NotificationCentre({ feed, open, onClose, onNavigate }: {
  feed: NotificationFeed
  open: boolean
  onClose: () => void
  onNavigate: (page: string) => void
}) {
  if (!open) return null
  const openItem = (item: NotificationItem) => {
    feed.markRead(item.id)
    if (item.page) {
      onNavigate(item.page)
      onClose()
    }
  }

  return <div className="overlay-backdrop notify-backdrop" onClick={onClose}>
    <aside className="notify-drawer" role="dialog" aria-label="Notification centre" onClick={event => event.stopPropagation()}>
      <header className="drawer-head">
        <div>
          <span className="method-kicker"><Bell size={14}/> NOTIFICATION CENTRE</span>
          <h2>Operational alerts</h2>
          <p>Generated from live backend status, ingestion runs and pipeline manifests. Nothing is simulated.</p>
        </div>
        <button className="icon-btn" onClick={onClose} aria-label="Close notifications"><X size={17}/></button>
      </header>

      <div className="drawer-tools">
        <span className="drawer-count">{feed.items.length} alert{feed.items.length === 1 ? '' : 's'} · {feed.unread} unread</span>
        <div className="drawer-actions">
          <button onClick={() => void feed.refresh()} title="Refresh from backend"><RefreshCw size={14}/> Refresh</button>
          <button onClick={feed.markAllRead} disabled={!feed.unread}><CheckCircle2 size={14}/> Mark all read</button>
          <button onClick={feed.clearDismissed} title="Restore alerts you dismissed in this browser"><Trash2 size={14}/> Restore</button>
        </div>
      </div>

      <div className="notify-list">
        {feed.items.map(item => {
          const Icon = toneIcon[item.tone]
          const unread = !feed.readIds.includes(item.id)
          return <article key={item.id} className={`notify-item ${item.tone} ${unread ? 'unread' : ''}`}>
            <button className="notify-main" onClick={() => openItem(item)}>
              <span className="notify-icon"><Icon size={16}/></span>
              <span className="notify-copy">
                <b>{item.title}{unread && <i className="unread-dot" aria-label="Unread"/>}</b>
                <span>{item.detail}</span>
                <small>{relative(item.time)}{item.page ? ` · opens ${item.page}` : ''}</small>
              </span>
            </button>
            <button className="notify-dismiss" onClick={() => feed.dismiss(item.id)} title="Dismiss this alert" aria-label={`Dismiss ${item.title}`}><X size={13}/></button>
          </article>
        })}
        {feed.items.length === 0 && <div className="notify-empty"><BellOff size={22}/><b>No active alerts</b><span>No ingestion, credential or pipeline issues were reported by the backend.</span><button onClick={feed.clearDismissed}>Restore dismissed alerts</button></div>}
      </div>
      <footer className="drawer-foot">Read and dismissed state is stored in this browser only.</footer>
    </aside>
  </div>
}
