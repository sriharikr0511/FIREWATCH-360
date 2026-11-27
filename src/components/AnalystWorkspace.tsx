import { useEffect, useMemo, useState } from 'react'
import { AlertTriangle, BarChart3, CheckCircle2, Download, Flame, Search, ShieldCheck, Sparkles, Target } from 'lucide-react'
import { API_BASE_URL, type DashboardData } from '../services/api'
import type { FireDetection, Scope, TimeRange } from '../types/fire'

type Mode = 'loading' | 'demo' | 'waiting' | 'live' | 'error'
type Focus = 'all' | 'high' | 'intense' | 'night'
type Intelligence = Record<string, any> | null

const rangeLabel: Record<TimeRange, string> = { '24h': 'the last 24 hours', '7d': 'the last 7 days', '30d': 'the last 30 days' }
const focusLabel: Record<Focus, string> = { all: 'All observations', high: 'High confidence only', intense: 'FRP at or above 100 MW', night: 'Night-time only' }
const plural = (count: number, word: string) => `${count.toLocaleString()} ${word}${count === 1 ? '' : 's'}`

function metric(rows: FireDetection[]) {
  const total = rows.length
  const high = rows.filter(row => row.confidence === 'high').length
  const avg = total ? rows.reduce((sum, row) => sum + row.frp, 0) / total : 0
  const max = total ? Math.max(...rows.map(row => row.frp)) : 0
  const intense = rows.filter(row => row.frp >= 100).length
  const day = rows.filter(row => row.daynight === 'D').length
  const cell = (row: FireDetection) => `${Math.floor(row.latitude)}, ${Math.floor(row.longitude)}`
  const grouped = new Map<string, number>()
  rows.forEach(row => grouped.set(cell(row), (grouped.get(cell(row)) ?? 0) + 1))
  const topCell = [...grouped.entries()].sort((a, b) => b[1] - a[1])[0]
  const satellites = new Map<string, number>()
  rows.forEach(row => satellites.set(row.satellite, (satellites.get(row.satellite) ?? 0) + 1))
  const topSatellite = [...satellites.entries()].sort((a, b) => b[1] - a[1])[0]
  return { total, high, avg, max, intense, day, night: total - day, topCell, topSatellite, satellites: [...satellites.entries()].sort((a, b) => b[1] - a[1]) }
}

export default function AnalystWorkspace({ dashboard, detections, mode, scope, range, sourceLabel }: {
  dashboard: DashboardData | null
  detections: FireDetection[]
  mode: Mode
  scope: Scope
  range: TimeRange
  sourceLabel: string
}) {
  const [focus, setFocus] = useState<Focus>('all')
  const [query, setQuery] = useState('')
  const [intel, setIntel] = useState<Intelligence>(null)
  const [intelError, setIntelError] = useState('')
  const [generated, setGenerated] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    void (async () => {
      try {
        const response = await fetch(`${API_BASE_URL}/intelligence/overview`)
        if (!response.ok) throw new Error(`Intelligence API returned ${response.status}`)
        const payload = await response.json()
        if (!cancelled) { setIntel(payload); setIntelError('') }
      } catch (reason) {
        if (!cancelled) setIntelError(reason instanceof Error ? reason.message : 'Batch intelligence unavailable')
      }
    })()
    return () => { cancelled = true }
  }, [])

  const rows = useMemo(() => {
    const needle = query.trim().toLowerCase()
    return detections.filter(row => {
      if (focus === 'high' && row.confidence !== 'high') return false
      if (focus === 'intense' && row.frp < 100) return false
      if (focus === 'night' && row.daynight !== 'N') return false
      if (needle && !`${row.region} ${row.satellite} ${row.confidence} ${row.id}`.toLowerCase().includes(needle)) return false
      return true
    })
  }, [detections, focus, query])

  const completeServerSummary = mode === 'live' && !!dashboard && focus === 'all' && !query.trim()
  const stats = useMemo(() => {
    const loaded = metric(rows)
    if (!completeServerSummary || !dashboard) return loaded
    const satellites = new Map<string, number>()
    dashboard.analytics.satellites.forEach(item => satellites.set(item.satellite, (satellites.get(item.satellite) ?? 0) + item.detections))
    const satelliteRows = [...satellites.entries()].sort((a, b) => b[1] - a[1])
    const leadingRegion = dashboard.analytics.regions[0]
    const highIntensity = dashboard.analytics.frp.find(item => item.band.startsWith('100+'))
    return {
      ...loaded,
      total: dashboard.summary.total_detections,
      high: dashboard.summary.high_confidence_detections,
      avg: dashboard.summary.average_frp,
      max: dashboard.summary.maximum_frp,
      intense: highIntensity?.detections ?? loaded.intense,
      day: dashboard.analytics.dayNight.day,
      night: dashboard.analytics.dayNight.night,
      topCell: leadingRegion ? [leadingRegion.grid_cell, leadingRegion.detections] as [string, number] : loaded.topCell,
      topSatellite: satelliteRows[0],
      satellites: satelliteRows,
    }
  }, [rows, dashboard, completeServerSummary])
  const analytics = dashboard?.analytics
  const confidence = analytics?.confidence ?? (['high', 'nominal', 'low'] as const).map(category => ({ confidence: category, detections: rows.filter(row => row.confidence === category).length }))
  const demo = mode === 'demo'
  const hasRows = rows.length > 0

  const paragraphs = useMemo(() => {
    if (!hasRows) return ['No observations match the current evidence filter. Widen the scope, time range or query before generating a brief.']
    const lines = [
      `${plural(stats.total, completeServerSummary ? 'satellite observation' : 'loaded satellite observation')} match ${focusLabel[focus].toLowerCase()} in the ${scope.toLowerCase()} scope over ${rangeLabel[range]} using ${sourceLabel}.`,
      `${stats.high.toLocaleString()} are high confidence (${Math.round(stats.high / stats.total * 100)}%), ${stats.total - stats.high} are nominal or low. Mean FRP is ${stats.avg.toFixed(1)} MW and the strongest observation is ${stats.max.toFixed(1)} MW.`,
      `${stats.intense.toLocaleString()} observations are at or above 100 MW. ${stats.day.toLocaleString()} were acquired in daylight and ${stats.night.toLocaleString()} at night.`,
    ]
    if (stats.topSatellite) lines.push(`${stats.topSatellite[0]} contributes the largest share with ${stats.topSatellite[1].toLocaleString()} observations (${Math.round(stats.topSatellite[1] / stats.total * 100)}%).`)
    if (stats.topCell) lines.push(`The most active one-degree cell is ${stats.topCell[0]} with ${plural(stats.topCell[1], 'observation')}.`)
    lines.push(demo
      ? 'This brief uses the isolated demonstration dataset. It is not a current NASA FIRMS observation set.'
      : 'Satellite detections are thermal anomalies, not confirmed unique fire incidents. Confidence is a categorical detection classification, not a probability of an active fire.')
    return lines
  }, [stats, hasRows, focus, scope, range, sourceLabel, demo, completeServerSummary])

  const anomalies = intel?.statistical_activity_anomalies
  const hotspots = intel?.persistent_hotspots
  const batchMetrics = intel?.metrics || {}

  const exportBrief = (format: 'json' | 'csv') => {
    const payload = {
      generated_at: new Date().toISOString(),
      mode: demo ? 'DEMO' : mode.toUpperCase(),
      scope,
      range,
      source: sourceLabel,
      focus,
      query,
      metrics: { observations: stats.total, high_confidence: stats.high, average_frp_mw: Number(stats.avg.toFixed(3)), maximum_frp_mw: stats.max, intense_observations: stats.intense, day: stats.day, night: stats.night, top_satellite: stats.topSatellite?.[0] || null, top_cell: stats.topCell?.[0] || null },
      narrative: paragraphs,
      batch_intelligence_status: intel?.status || 'UNAVAILABLE',
      anomalies: anomalies?.rows || [],
      hotspots: hotspots?.rows || [],
    }
    const blob = format === 'json'
      ? new Blob([JSON.stringify(payload, null, 2)], { type: 'application/json' })
      : new Blob([['metric,value', ...Object.entries(payload.metrics).map(([key, value]) => `"${key}","${value ?? ''}"`), '', 'narrative', ...paragraphs.map(line => `"${line.replaceAll('"', '""')}"`)].join('\n')], { type: 'text/csv' })
    const url = URL.createObjectURL(blob)
    const anchor = document.createElement('a')
    anchor.href = url
    anchor.download = `firewatch-analyst-brief.${format}`
    anchor.click()
    URL.revokeObjectURL(url)
    setGenerated(new Date().toLocaleTimeString())
  }

  return <div className="analyst-layout">
    <section className="analyst-evidence">
      <header className="analyst-head">
        <div>
          <span className="method-kicker"><Sparkles size={14}/> FIREWATCH ANALYST</span>
          <h2>Evidence-based analyst workspace</h2>
          <p>Build a defensible brief from the observations currently loaded. Nothing is inferred beyond the recorded data.</p>
        </div>
        <span className={`bd-state ${demo ? 'demo' : mode}`}>{demo ? 'DEMO DATA' : mode.toUpperCase()}</span>
      </header>

      <div className="analyst-controls">
        <label className="search-box"><Search size={14}/><input value={query} onChange={event => setQuery(event.target.value)} placeholder="Focus: satellite, grid cell, confidence…"/></label>
        <div className="segmented small">
          {(['all', 'high', 'intense', 'night'] as Focus[]).map(value => <button key={value} className={focus === value ? 'active' : ''} onClick={() => setFocus(value)}>{value === 'all' ? 'All' : value === 'high' ? 'High confidence' : value === 'intense' ? '≥100 MW' : 'Night'}</button>)}
        </div>
        <button className="primary-btn" onClick={() => setGenerated(new Date().toLocaleTimeString())}><Sparkles size={15}/> Generate brief</button>
      </div>

      <div className="analyst-metrics">
        <article><span><Flame size={14}/> Observations</span><b>{stats.total.toLocaleString()}</b><small>{completeServerSummary ? 'Complete server-side total' : `${focusLabel[focus]} · loaded records`}</small></article>
        <article><span><ShieldCheck size={14}/> High confidence</span><b>{stats.total ? `${Math.round(stats.high / stats.total * 100)}%` : '—'}</b><small>{stats.high.toLocaleString()} detections</small></article>
        <article><span><BarChart3 size={14}/> Mean FRP</span><b>{stats.total ? `${stats.avg.toFixed(1)} MW` : '—'}</b><small>Maximum {stats.total ? `${stats.max.toFixed(1)} MW` : '—'}</small></article>
        <article><span><Target size={14}/> Leading cell</span><b>{stats.topCell?.[0] ?? '—'}</b><small>{stats.topCell ? plural(stats.topCell[1], 'observation') : 'No observations'}</small></article>
      </div>

      {mode === 'live' && !completeServerSummary && dashboard && dashboard.summary.total_detections > detections.length &&
        <p className="analyst-batch-note">Filtered briefs use the {detections.length.toLocaleString()} most recent loaded observations. Clear the search and select All to use full server-side totals.</p>}

      <div className="analyst-brief">
        <div className="analyst-brief-head"><h3>Generated brief</h3><span>{generated ? `Updated ${generated}` : 'Live preview'} · {demo ? 'Demonstration data' : 'Stored NASA FIRMS observations'}</span></div>
        {paragraphs.map((line, index) => <p key={index}>{line}</p>)}
        <div className="analyst-export">
          <button className="ghost-btn" onClick={() => exportBrief('json')} disabled={!hasRows}><Download size={14}/> Brief JSON</button>
          <button className="ghost-btn" onClick={() => exportBrief('csv')} disabled={!hasRows}><Download size={14}/> Brief CSV</button>
        </div>
      </div>

      <div className="analyst-tables">
        <article>
          <h3><BarChart3 size={15}/> Confidence distribution</h3>
          {confidence.map(item => <div className="analyst-row" key={item.confidence}><b>{item.confidence}</b><span>{plural(item.detections, 'observation')}</span></div>)}
          {!analytics && <small>Computed from the currently loaded observation set.</small>}
        </article>
        <article>
          <h3><Flame size={15}/> Platform contribution</h3>
          {stats.satellites.slice(0, 5).map(([name, count]) => <div className="analyst-row" key={name}><b>{name}</b><span>{count.toLocaleString()} · {Math.round(count / stats.total * 100)}%</span></div>)}
          {!stats.satellites.length && <small>No observations in the current evidence filter.</small>}
        </article>
        <article>
          <h3><Target size={15}/> Illumination split</h3>
          <div className="analyst-row"><b>Day</b><span>{stats.day.toLocaleString()}</span></div>
          <div className="analyst-row"><b>Night</b><span>{stats.night.toLocaleString()}</span></div>
          <div className="analyst-row"><b>≥ 100 MW</b><span>{stats.intense.toLocaleString()}</span></div>
        </article>
      </div>
    </section>

    <aside className="analyst-batch">
      <div className="analyst-batch-head"><h3><CheckCircle2 size={15}/> Verified batch intelligence</h3><span>{intel?.status || 'UNAVAILABLE'}</span></div>
      <p className="analyst-batch-note">Read from the consolidated intelligence API. Unavailable stages stay labelled.</p>
      {intelError && <div className="bd-alert">{intelError}</div>}
      <div className="batch-metric"><span>Total observations</span><b>{batchMetrics.total_observations?.value ?? 'Unavailable'}</b><small>{batchMetrics.total_observations?.source || 'No verified source'}</small></div>
      <div className="batch-metric"><span>High confidence</span><b>{batchMetrics.high_confidence_detections?.value ?? 'Unavailable'}</b><small>{batchMetrics.high_confidence_detections?.source || 'No verified source'}</small></div>
      <div className="batch-metric"><span>Average FRP</span><b>{batchMetrics.average_frp_mw?.value != null ? `${batchMetrics.average_frp_mw.value} MW` : 'Unavailable'}</b><small>{batchMetrics.average_frp_mw?.source || 'No verified source'}</small></div>

      <h4><AlertTriangle size={14}/> Statistical anomalies</h4>
      {(anomalies?.rows || []).slice(0, 3).map((row: any, index: number) => <div className="batch-row" key={index}><b>{row.grid_cell_id || `${row.grid_latitude}, ${row.grid_longitude}`}</b><span>{row.anomaly_status} · {row.current_count} current · z {Number(row.z_score).toFixed(2)}</span></div>)}
      {!(anomalies?.rows || []).length && <small className="batch-empty">{anomalies?.status || 'UNAVAILABLE'} · no verified anomaly rows</small>}

      <h4><Target size={14}/> Persistent hotspots</h4>
      {(hotspots?.rows || []).slice(0, 3).map((row: any, index: number) => <div className="batch-row" key={index}><b>{row.grid_cell_id || `Grid ${index + 1}`}</b><span>{row.detection_count} detections · {row.active_days} active days</span></div>)}
      {!(hotspots?.rows || []).length && <small className="batch-empty">{hotspots?.status || 'UNAVAILABLE'} · no verified hotspot rows</small>}

      <div className="analyst-batch-foot">Anomalies are detection-count deviations with a seven-day baseline. They are not forecasts or official danger rankings.</div>
    </aside>
  </div>
}
