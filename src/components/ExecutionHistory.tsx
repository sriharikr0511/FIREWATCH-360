import { useCallback, useEffect, useMemo, useState } from 'react'
import { Clock3, Download, History, RefreshCw, Search } from 'lucide-react'
import { API_BASE_URL } from '../services/api'
import { show } from '../services/format'

type Row = {
  technology: 'Pipeline' | 'Hadoop' | 'Pig' | 'Spark'
  id: string
  status: string
  started: string | null
  duration: number | null
  records: number | string | null
  detail: string
}

const technologies = ['All technologies', 'Pipeline', 'Hadoop', 'Pig', 'Spark'] as const

async function readJson(path: string, fallback: unknown) {
  try {
    const response = await fetch(`${API_BASE_URL}${path}`)
    if (!response.ok) return fallback
    return await response.json()
  } catch { return fallback }
}

export default function ExecutionHistory() {
  const [rows, setRows] = useState<Row[]>([])
  const [filter, setFilter] = useState<string>('All technologies')
  const [query, setQuery] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  const load = useCallback(async () => {
    setBusy(true); setError('')
    try {
      const [pipeline, pig, spark, hadoop] = await Promise.all([
        readJson('/pipeline/history', []),
        readJson('/bigdata/pig/results', { history: [] }),
        readJson('/bigdata/spark/results', { history: [] }),
        readJson('/bigdata/hadoop/results', { latest_run: null }),
      ])
      const collected: Row[] = []
      for (const run of (Array.isArray(pipeline) ? pipeline : [])) {
        collected.push({
          technology: 'Pipeline',
          id: run.run_id,
          status: run.overall_status || 'UNKNOWN',
          started: run.start_time || null,
          duration: run.duration_seconds ?? null,
          records: run.input_record_count ?? null,
          detail: run.current_stage ? `Stage ${String(run.current_stage).replaceAll('_', ' ')}` : 'Unified pipeline manifest',
        })
      }
      for (const run of (pig?.history || [])) {
        collected.push({
          technology: 'Pig',
          id: run.run_id || 'unknown',
          status: run.execution_status || 'UNKNOWN',
          started: run.start_time || null,
          duration: run.duration_seconds ?? null,
          records: run.valid_record_count ?? null,
          detail: `${run.execution_mode || 'local'} · ${run.invalid_record_count ?? 0} invalid`,
        })
      }
      for (const run of (spark?.history || [])) {
        collected.push({
          technology: 'Spark',
          id: run.run_id || 'unknown',
          status: run.execution_status || 'UNKNOWN',
          started: run.start_time || null,
          duration: run.duration_seconds ?? null,
          records: run.output_record_count ?? null,
          detail: run.spark_version || 'PySpark manifest',
        })
      }
      if (hadoop?.latest_run) {
        const run = hadoop.latest_run
        collected.push({
          technology: 'Hadoop',
          id: run.run_id || 'unknown',
          status: run.status || 'UNKNOWN',
          started: run.completed_at || null,
          duration: run.duration_seconds ?? null,
          records: run.output_records ? show(run.output_records, '—') : null,
          detail: run.hadoop_version || 'MapReduce manifest',
        })
      }
      collected.sort((a, b) => String(b.started || '').localeCompare(String(a.started || '')))
      setRows(collected)
      if (collected.length === 0) setError('No execution manifests are recorded yet. Run the pipeline or a technology runner to create one.')
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'Unable to load execution history')
    } finally { setBusy(false) }
  }, [])

  useEffect(() => { void load() }, [load])

  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase()
    return rows.filter(row => (filter === 'All technologies' || row.technology === filter)
      && (!needle || `${row.id} ${row.status} ${row.detail}`.toLowerCase().includes(needle)))
  }, [rows, filter, query])

  const exportCsv = () => {
    const header = 'technology,execution_id,status,started,duration_seconds,records,detail\n'
    const body = visible.map(row => [row.technology, row.id, row.status, row.started || '', row.duration ?? '', row.records ?? '', row.detail]
      .map(value => `"${String(value).replaceAll('"', '""')}"`).join(',')).join('\n')
    const url = URL.createObjectURL(new Blob([header + body], { type: 'text/csv' }))
    const anchor = document.createElement('a')
    anchor.href = url; anchor.download = 'firewatch-execution-history.csv'; anchor.click()
    URL.revokeObjectURL(url)
  }

  const successful = visible.filter(row => ['SUCCESS', 'SUCCEEDED'].includes(row.status)).length
  const failed = visible.filter(row => ['FAILED', 'PARTIALLY_COMPLETED'].includes(row.status)).length

  return <section className="bd-detail">
    <header className="bd-detail-head">
      <div>
        <span className="method-kicker"><History size={14}/> EXECUTION HISTORY</span>
        <h2>Recorded execution history</h2>
        <p>Every run is read from its technology manifest. Unrecorded stages are listed as absent, never estimated.</p>
      </div>
      <div className="bd-detail-actions">
        <button className="refresh-btn" onClick={() => void load()} disabled={busy}><RefreshCw size={15}/>{busy ? 'Refreshing' : 'Refresh'}</button>
        <button className="refresh-btn" onClick={exportCsv} disabled={!visible.length}><Download size={15}/>Export CSV</button>
      </div>
    </header>

    <div className="history-summary">
      <div><span>Recorded executions</span><b>{visible.length}</b></div>
      <div><span>Successful</span><b>{successful}</b></div>
      <div><span>Failed or partial</span><b>{failed}</b></div>
      <div><span>Technologies</span><b>{new Set(rows.map(row => row.technology)).size}</b></div>
    </div>

    <div className="history-tools">
      <div className="segmented small">{technologies.map(technology => <button key={technology} className={filter === technology ? 'active' : ''} onClick={() => setFilter(technology)}>{technology}</button>)}</div>
      <label className="search-box"><Search size={14}/><input value={query} onChange={event => setQuery(event.target.value)} placeholder="Search run ID, status or detail…"/></label>
    </div>

    {error && <div className="bd-alert">{error}</div>}

    <div className="history-table-wrap">
      <table>
        <thead><tr><th>Technology</th><th>Execution ID</th><th>Status</th><th>Started / completed</th><th>Duration</th><th>Records</th><th>Detail</th></tr></thead>
        <tbody>{visible.map(row => <tr key={`${row.technology}-${row.id}`}>
          <td><span className={`tech-badge ${row.technology.toLowerCase()}`}>{row.technology}</span></td>
          <td className="mono">{row.id}</td>
          <td><span className={`bd-state ${row.status.toLowerCase().replaceAll('_', '-')}`}>{row.status}</span></td>
          <td>{row.started ? new Date(row.started).toLocaleString() : '—'}</td>
          <td>{row.duration != null ? `${row.duration}s` : '—'}</td>
          <td>{row.records ?? '—'}</td>
          <td className="history-detail">{row.detail}</td>
        </tr>)}</tbody>
      </table>
      {!visible.length && !error && <div className="bd-empty"><Clock3 size={20}/><b>No executions match</b><span>Change the technology filter or clear the search.</span></div>}
    </div>
  </section>
}
