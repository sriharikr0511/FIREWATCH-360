import { useCallback, useEffect, useState } from 'react'
import { ArrowRight, Clock3, Download, GitBranch, RefreshCw, Workflow } from 'lucide-react'
import { API_BASE_URL } from '../services/api'

type Run = Record<string, any>
type Lineage = { run_id: string; status: string; nodes: Run[]; manifests: Record<string, string> }

const stageLabel: Record<string, string> = {
  nasa_ingestion: 'NASA FIRMS ingestion',
  hdfs: 'HDFS landing upload',
  mapreduce: 'Hadoop MapReduce',
  pig: 'Apache Pig',
  spark: 'Apache Spark',
}
const stateClass = (value?: string) => (value || 'NOT RUN').toLowerCase().replaceAll('_', '-')

export default function LineageExplorer() {
  const [history, setHistory] = useState<Run[]>([])
  const [runId, setRunId] = useState('')
  const [lineage, setLineage] = useState<Lineage | null>(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  const load = useCallback(async (wanted?: string) => {
    setBusy(true); setError('')
    try {
      const response = await fetch(`${API_BASE_URL}/pipeline/history`)
      if (!response.ok) throw new Error(`Pipeline history unavailable (${response.status})`)
      const runs = await response.json() as Run[]
      setHistory(runs)
      const target = wanted || runId || runs[0]?.run_id || ''
      setRunId(target)
      if (target) {
        const result = await fetch(`${API_BASE_URL}/pipeline/runs/${encodeURIComponent(target)}/lineage`)
        if (!result.ok) throw new Error(`Lineage unavailable (${result.status})`)
        setLineage(await result.json() as Lineage)
      } else {
        setLineage(null)
      }
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : 'Unable to load data lineage')
      setLineage(null)
    } finally { setBusy(false) }
  }, [runId])

  useEffect(() => { void load() }, []) // eslint-disable-line react-hooks/exhaustive-deps

  const download = () => {
    if (!lineage) return
    const url = URL.createObjectURL(new Blob([JSON.stringify(lineage, null, 2)], { type: 'application/json' }))
    const anchor = document.createElement('a')
    anchor.href = url; anchor.download = `firewatch-lineage-${lineage.run_id}.json`; anchor.click()
    URL.revokeObjectURL(url)
  }

  return <section className="bd-detail">
    <header className="bd-detail-head">
      <div>
        <span className="method-kicker"><GitBranch size={14}/> DATA LINEAGE</span>
        <h2>Pipeline and data lineage</h2>
        <p>Stage-by-stage provenance for a recorded run: inputs, outputs, records, versions and manifest paths.</p>
      </div>
      <div className="bd-detail-actions">
        <button className="refresh-btn" onClick={() => void load()} disabled={busy}><RefreshCw size={15}/>{busy ? 'Refreshing' : 'Refresh'}</button>
        <button className="refresh-btn" onClick={download} disabled={!lineage}><Download size={15}/>Lineage JSON</button>
      </div>
    </header>

    {error && <div className="bd-alert">{error}</div>}

    <div className="lineage-picker">
      <label>Recorded run
        <select value={runId} onChange={event => { setRunId(event.target.value); void load(event.target.value) }}>
          {history.map(run => <option key={run.run_id} value={run.run_id}>{run.run_id} · {run.overall_status}</option>)}
        </select>
      </label>
      {lineage && <span className={`bd-state ${stateClass(lineage.status)}`}>{lineage.status}</span>}
    </div>

    {!lineage && !error && <div className="bd-empty"><Workflow size={20}/><b>No pipeline run recorded</b><span>Start a run from the Pipeline tab. Lineage appears only after a manifest is written.</span></div>}

    {lineage && <>
      <div className="lineage-chain">
        {lineage.nodes.map((node, index) => <div className="lineage-node-wrap" key={node.stage}>
          <article className={`lineage-node ${stateClass(node.status)}`}>
            <header><span>{stageLabel[node.stage] || node.stage.replaceAll('_', ' ')}</span><b>{node.status}</b></header>
            <dl>
              <div><dt>Execution ID</dt><dd>{node.execution_id || '—'}</dd></div>
              <div><dt>Records</dt><dd>{node.record_count ?? '—'}</dd></div>
              <div><dt>Duration</dt><dd>{node.duration_seconds != null ? `${node.duration_seconds}s` : '—'}</dd></div>
              <div><dt>Version</dt><dd>{node.software_version || '—'}</dd></div>
              <div><dt>Input</dt><dd title={node.input_path || ''}>{node.input_path || '—'}</dd></div>
              <div><dt>Output</dt><dd title={typeof node.output_path === 'string' ? node.output_path : JSON.stringify(node.output_path || '')}>{typeof node.output_path === 'string' ? node.output_path : node.output_path ? JSON.stringify(node.output_path) : '—'}</dd></div>
              <div><dt>Completed</dt><dd>{node.processing_time ? new Date(node.processing_time).toLocaleString() : '—'}</dd></div>
            </dl>
          </article>
          {index < lineage.nodes.length - 1 && <ArrowRight className="lineage-arrow" size={16}/>}
        </div>)}
      </div>
      <div className="lineage-manifests">
        <h3><Clock3 size={15}/> Manifest references</h3>
        {Object.entries(lineage.manifests).map(([technology, path]) => <div key={technology}><b>{technology}</b><code>{path}</code></div>)}
      </div>
    </>}
  </section>
}
