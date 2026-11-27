import { Activity, Database, GitBranch, History, Layers3, Workflow } from 'lucide-react'
import { usePersistentState } from '../hooks/usePersistentState'
import HadoopPanel from './HadoopPanel'
import PigPanel from './PigPanel'
import SparkPanel from './SparkPanel'
import PipelinePanel from './PipelinePanel'
import LineageExplorer from './LineageExplorer'
import ExecutionHistory from './ExecutionHistory'

type Tab = 'pipeline' | 'hadoop' | 'pig' | 'spark' | 'lineage' | 'history'

const tabs: { id: Tab; label: string; sub: string; icon: typeof Workflow }[] = [
  { id: 'pipeline', label: 'Pipeline', sub: 'Run and monitor', icon: Activity },
  { id: 'hadoop', label: 'Hadoop MapReduce', sub: 'HDFS · YARN', icon: Database },
  { id: 'pig', label: 'Apache Pig', sub: 'Clean and transform', icon: Layers3 },
  { id: 'spark', label: 'Apache Spark', sub: 'PySpark analytics', icon: Workflow },
  { id: 'lineage', label: 'Data Lineage', sub: 'Inputs and outputs', icon: GitBranch },
  { id: 'history', label: 'Execution History', sub: 'Manifest records', icon: History },
]

export default function BigDataWorkspace() {
  const [tab, setTab] = usePersistentState<Tab>('firewatch.bigdata.tab', 'pipeline')
  return <div className="bd-workspace">
    <nav className="bd-subnav" aria-label="Big Data processing sections">
      {tabs.map(item => {
        const Icon = item.icon
        return <button key={item.id} className={tab === item.id ? 'active' : ''} onClick={() => setTab(item.id)}>
          <span className="bd-tab-icon"><Icon size={16}/></span>
          <span><b>{item.label}</b><small>{item.sub}</small></span>
        </button>
      })}
    </nav>

    <div className="bd-honesty">
      <span className="status-dot"/>
      <span><b>Manifest-backed only.</b> Hadoop, Pig and Spark results appear only from recorded executions. A stage that has not run is shown as NOT RUN or SKIPPED — never as sample metrics.</span>
    </div>

    {tab === 'pipeline' && <PipelinePanel/>}
    {tab === 'hadoop' && <section className="bd-page"><div className="bd-page-intro"><h2>Hadoop MapReduce</h2><p>Java MapReduce jobs aggregate the normalized FIRMS CSV landing data stored on HDFS. Results are read from the latest Hadoop manifest.</p></div><HadoopPanel/></section>}
    {tab === 'pig' && <section className="bd-page"><div className="bd-page-intro"><h2>Apache Pig</h2><p>Pig Latin cleans the dataset, filters high-confidence observations, builds FRP and day/night aggregates, and publishes the canonical input for Spark.</p></div><PigPanel/></section>}
    {tab === 'spark' && <section className="bd-page"><div className="bd-page-intro"><h2>Apache Spark</h2><p>PySpark performs temporal, hotspot, anomaly, satellite and activity-classification analytics on the verified Pig clean dataset.</p></div><SparkPanel/></section>}
    {tab === 'lineage' && <LineageExplorer/>}
    {tab === 'history' && <ExecutionHistory/>}
  </div>
}
