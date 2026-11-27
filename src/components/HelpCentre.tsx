import { useMemo, useState } from 'react'
import { BookOpen, Check, ChevronDown, Copy, ExternalLink, LifeBuoy, Search, X } from 'lucide-react'
import { API_BASE_URL } from '../services/api'

const DOCS_URL = `${API_BASE_URL.replace(/\/api\/v1$/, '')}/docs`

interface Topic { id: string; title: string; keywords: string; body: string[] }

const topics: Topic[] = [
  {
    id: 'start',
    title: 'Starting the platform on Windows',
    keywords: 'start startup powershell script port 8899 8901 backend frontend',
    body: [
      'Open PowerShell in the project folder and run .\\scripts\\start-firewatch.ps1. It launches the backend in one window, waits for /api/health, then launches Vite.',
      'Run services separately with .\\scripts\\start-backend.ps1 -Port 8901 and .\\scripts\\start-frontend.ps1 -BackendPort 8901.',
      'Git Bash equivalents are ./scripts/start-backend.sh and ./scripts/start-frontend.sh.',
      'The scripts never kill an unknown process. If a port is occupied they print the owning PID so you can verify it first.',
    ],
  },
  {
    id: 'modulenotfound',
    title: 'ModuleNotFoundError: No module named app',
    keywords: 'modulenotfounderror uvicorn working directory backend import app',
    body: [
      'app is a package inside backend/. Uvicorn resolves app.main:app relative to the current directory, so launching it from the project root cannot import it.',
      'Correct: cd backend, then python -m uvicorn app.main:app --host 127.0.0.1 --port 8901.',
      'The supplied scripts always change into backend before starting uvicorn, which removes this class of error.',
    ],
  },
  {
    id: 'winerror',
    title: 'WinError 10013 and occupied ports',
    keywords: 'winerror 10013 socket permission forbidden port occupied pid netstat',
    body: [
      'WinError 10013 means Windows refused the socket. It is usually a port excluded by Hyper-V/WSL, a permission restriction, or another listener.',
      'Inspect exclusions with: netsh interface ipv4 show excludedportrange protocol=tcp',
      'Inspect the owner with: Get-NetTCPConnection -LocalPort 8901 | Select-Object OwningProcess, State, LocalAddress',
      'If the port is excluded, start the backend on another port with .\\scripts\\start-backend.ps1 -Port 8902 and the frontend with -BackendPort 8902. Do not change only one side.',
      'Never stop a process until Get-Process -Id <pid> confirms it is the one you expect.',
    ],
  },
  {
    id: 'live-demo',
    title: 'Live NASA data versus demo data',
    keywords: 'demo live nasa firms map key data mode simulation',
    body: [
      'LIVE is shown only after the backend has recorded a successful NASA FIRMS ingestion. The backend serves stored observations; the browser never calls NASA directly.',
      'DEMO is an isolated sample dataset used when no MAP_KEY is configured or when you deliberately select the demo environment. Demo rows are never mixed into live responses.',
      'The environment menu in the top bar switches between Auto, Live and Demo. Auto follows the backend state.',
      'A configured key with no successful run yet shows WAITING rather than pretending data is live.',
    ],
  },
  {
    id: 'sources',
    title: 'Source status: SUCCESS_WITH_RECORDS, SUCCESS_EMPTY, FAILED',
    keywords: 'noaa21 noaa20 snpp source empty failed ingestion error',
    body: [
      'Each configured VIIRS source is collected independently. One source failing does not discard the others.',
      'SUCCESS_WITH_RECORDS means NASA returned usable rows. SUCCESS_EMPTY means NASA answered successfully but had no rows for that area/day window; it is not an error.',
      'FAILED includes the exception class and a redacted message so the real cause (timeout, protocol reset, database lock) is visible without exposing credentials.',
      'NOAA-21 failures observed in this workspace were followed by successful collections, which is consistent with transient NASA/network behaviour rather than a permanent source configuration error.',
    ],
  },
  {
    id: 'credentials',
    title: 'NASA MAP_KEY security',
    keywords: 'map key secret credential rotate env log redaction',
    body: [
      'The MAP_KEY belongs only in backend/.env. It is never sent to the browser and no VITE_ variable contains it.',
      'Backend logging disables HTTPX request logs and applies a redaction filter to messages, arguments and exception text. Error details also redact long hexadecimal tokens.',
      'If a key has ever appeared in a terminal transcript, rotate it at firms.modaps.eosdis.nasa.gov/api/map_key and update backend/.env.',
      'backend/.env is git-ignored. Do not copy it into documentation, screenshots or chat.',
    ],
  },
  {
    id: 'confidence',
    title: 'Why confidence analytics do not collapse',
    keywords: 'confidence high nominal low 500 keyerror filter distribution',
    body: [
      'The confidence chart is an overall distribution for the selected scope, date range, source, minimum FRP and illumination filters.',
      'It intentionally ignores the confidence filter so the chart still shows the full high/nominal/low mix while the detection list below is filtered.',
      'All three categories are always returned, including zeros, so the response schema is stable for single-category and empty datasets.',
      'Legacy h/n/l values are normalised to high/nominal/low in SQL and accepted as query aliases.',
    ],
  },
  {
    id: 'pipeline',
    title: 'Pipeline stages and honest states',
    keywords: 'pipeline hadoop mapreduce pig spark lineage manifest execution',
    body: [
      'The pipeline is NASA ingestion, HDFS upload, Java MapReduce, Apache Pig, then PySpark. Each stage has its own manifest and execution ID.',
      'A stage is SUCCEEDED only when its runner returns success. SKIPPED means a prerequisite failed. REUSED means a verified stage from an earlier run was intentionally carried forward.',
      'REUSED means a verified stage from a retry. No execution metric is fabricated.',
      'On this machine the recorded pipeline run failed at HDFS because WSL could not execute bash. Hadoop, Pig and Spark therefore remain unverified here; the UI reports that rather than showing sample results.',
    ],
  },
  {
    id: 'bigdata',
    title: 'Hadoop, Pig and Spark pages',
    keywords: 'hadoop pig spark subnavigation batch analytics hdfs yarn',
    body: [
      'Big Data Processing now has dedicated sub-pages: Pipeline, Hadoop MapReduce, Apache Pig, Apache Spark, Lineage and Execution History.',
      'Hadoop shows the latest Java MapReduce grid, satellite and hourly outputs read from manifest-backed CSV.',
      'Pig shows cleaning, confidence, FRP, day/night and hotspot outputs. Spark shows temporal, hotspot, anomaly, satellite and classification outputs.',
      'When a technology has not run, the page says NOT RUN or OUTPUT UNAVAILABLE instead of inventing figures.',
    ],
  },
  {
    id: 'notifications',
    title: 'Notification centre',
    keywords: 'notification alerts bell unread dismiss read',
    body: [
      'The bell opens alerts derived from real backend status: missing MAP_KEY, ingestion failures or partial runs, empty sources, stale observations and pipeline failures.',
      'Selecting an alert opens the relevant page. Read and dismissed state is stored in this browser; Restore brings dismissed alerts back.',
      'The centre refreshes every minute and has a manual refresh button.',
    ],
  },
  {
    id: 'api',
    title: 'API contract and endpoints',
    keywords: 'api fastapi docs endpoint 422 parameters detections analytics',
    body: [
      'FastAPI exposes interactive documentation at http://127.0.0.1:8901/docs and health at /api/health.',
      'Shared filters are scope (global|india), hours (24|168|720), source (one of the three VIIRS NRT sources), confidence (low|nominal|high or l|n|h), min_frp (>= 0) and daynight (D|N).',
      'Every dashboard request uses those exact names. Invalid values return 422 with a specific detail string.',
      'Backend tests cover valid and invalid parameters for detections, summary and all analytics endpoints.',
    ],
  },
  {
    id: 'analyst',
    title: 'Using the FireWatch Analyst workspace',
    keywords: 'analyst workspace brief evidence export query',
    body: [
      'The Analyst workspace builds a brief only from the loaded observation set and verified pipeline outputs.',
      'Use the search box to focus on a satellite, confidence category or grid cell, then generate the brief.',
      'Every statement cites the metric and source it came from. If Spark or Pig has not run, batch intelligence is shown as unavailable rather than estimated.',
      'The brief can be exported as JSON or CSV for a report appendix.',
    ],
  },
]

export default function HelpCentre({ open, onClose, diagnostics }: {
  open: boolean
  onClose: () => void
  diagnostics: string
}) {
  const [query, setQuery] = useState('')
  const [expanded, setExpanded] = useState<string[]>(['start'])
  const [copied, setCopied] = useState(false)

  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase()
    if (!needle) return topics
    return topics.filter(topic => `${topic.title} ${topic.keywords} ${topic.body.join(' ')}`.toLowerCase().includes(needle))
  }, [query])

  if (!open) return null

  const toggle = (id: string) => setExpanded(current => current.includes(id) ? current.filter(item => item !== id) : [...current, id])
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(diagnostics)
      setCopied(true)
      window.setTimeout(() => setCopied(false), 1800)
    } catch {
      window.prompt('Copy diagnostics', diagnostics)
    }
  }

  return <div className="overlay-backdrop" onClick={onClose}>
    <section className="modal-shell help-modal" role="dialog" aria-label="Help centre" onClick={event => event.stopPropagation()}>
      <header className="modal-head">
        <div>
          <span className="method-kicker"><LifeBuoy size={14}/> HELP CENTRE</span>
          <h2>Operator documentation</h2>
          <p>Search setup, data, pipeline and troubleshooting guidance. No credentials are included in diagnostics.</p>
        </div>
        <button className="icon-btn" onClick={onClose} aria-label="Close help centre"><X size={17}/></button>
      </header>

      <div className="help-search">
        <Search size={15}/>
        <input value={query} onChange={event => setQuery(event.target.value)} placeholder="Search: NOAA21, WinError 10013, Spark, API contract…" autoFocus/>
        <span>{visible.length} topic{visible.length === 1 ? '' : 's'}</span>
      </div>

      <div className="modal-body help-body">
        {visible.map(topic => {
          const isOpen = expanded.includes(topic.id)
          return <article className={`help-topic ${isOpen ? 'open' : ''}`} key={topic.id}>
            <button onClick={() => toggle(topic.id)} aria-expanded={isOpen}>
              <span>{topic.title}</span>
              <ChevronDown size={15}/>
            </button>
            {isOpen && <div className="help-answer">{topic.body.map(line => <p key={line}>{line}</p>)}</div>}
          </article>
        })}
        {visible.length === 0 && <div className="help-empty"><BookOpen size={20}/><b>No matching topic</b><span>Try “NOAA21”, “port”, “pipeline”, “API” or “demo”.</span></div>}
      </div>

      <footer className="modal-foot help-foot">
        <div className="help-links">
          <a href={DOCS_URL} target="_blank" rel="noreferrer">API documentation <ExternalLink size={13}/></a>
          <a href="https://firms.modaps.eosdis.nasa.gov/api/map_key/" target="_blank" rel="noreferrer">NASA FIRMS key portal <ExternalLink size={13}/></a>
        </div>
        <button className="ghost-btn" onClick={() => void copy()}>{copied ? <Check size={14}/> : <Copy size={14}/>} {copied ? 'Copied diagnostics' : 'Copy diagnostics'}</button>
      </footer>
    </section>
  </div>
}
