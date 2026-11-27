import { useEffect, useState } from 'react'
import { RefreshCw, Database, Workflow } from 'lucide-react'

const base=(import.meta.env.VITE_API_BASE_URL||'http://127.0.0.1:8901/api/v1').replace(/\/$/,'')
type Status={hdfs_status:string;hadoop_binary_available:boolean;yarn_binary_available:boolean;latest_run:any;jobs:Record<string,any>}
type Result={status:string;rows:Record<string,string>[];job:any}
const jobs=[['grid','Grid statistics'],['satellite','Satellite statistics'],['hourly','Hourly statistics']] as const
export default function HadoopPanel(){
 const [status,setStatus]=useState<Status|null>(null),[data,setData]=useState<Record<string,Result>>({}),[error,setError]=useState(''),[busy,setBusy]=useState(false)
 async function load(){setBusy(true);setError('');try{const s=await fetch(`${base}/bigdata/hadoop/status`).then(r=>{if(!r.ok)throw Error(`API returned ${r.status}`);return r.json()}) as Status;const pairs=await Promise.all(jobs.map(async([key])=>[key,await fetch(`${base}/bigdata/hadoop/${key}-statistics`).then(r=>r.json())] as const));setStatus(s);setData(Object.fromEntries(pairs))}catch(e){setError(e instanceof Error?e.message:'Unable to load Hadoop status')}finally{setBusy(false)}}
 useEffect(()=>{void load()},[])
 const run=status?.latest_run
 return <section className="hadoop-panel"><header className="hadoop-head"><div><span className="method-kicker"><Database size={14}/> APACHE HADOOP · YARN</span><h2>Batch processing results</h2><p>HDFS landing data aggregated by Java MapReduce.</p></div><button className="refresh-btn" onClick={()=>void load()} disabled={busy}><RefreshCw size={15}/> {busy?'Refreshing':'Refresh status'}</button></header>
 {error&&<div className="hadoop-alert">Backend status unavailable: {error}</div>}
 <div className="hadoop-summary"><div><span>HDFS</span><b>{status?.hdfs_status??'Loading…'}</b></div><div><span>YARN</span><b>{status?.yarn_binary_available?'Available':run?.status==='SUCCEEDED'?'Recorded via WSL':'Not detected'}</b></div><div><span>Latest run</span><b>{run?.status??'NOT RUN'}</b></div><div><span>Hadoop version</span><b>{run?.hadoop_version??'—'}</b></div><div><span>Input records</span><b>{run?.input_records??'—'}</b></div><div><span>Run duration</span><b>{run?.duration_seconds!=null?`${Number(run.duration_seconds).toFixed(1)} s`:'—'}</b></div><div><span>Completed</span><b>{run?.completed_at?new Date(run.completed_at).toLocaleString():'—'}</b></div></div>
 {!run&&<div className="hadoop-empty"><Workflow size={18}/><span>No Hadoop/YARN run is recorded. Configure the cluster and use the run instructions to produce results.</span></div>}
 <div className="hadoop-jobs">{jobs.map(([key,label])=>{const job=data[key]?.job;const rows=data[key]?.rows??[];return <article className="hadoop-job" key={key}><div className="hadoop-job-title"><h3>{label}</h3><span className={`job-state ${job?.status==='SUCCEEDED'?'ok':''}`}>{job?.status??'NOT RUN'}</span></div><p>{job?`${job.valid_records??0} valid · ${job.invalid_records??0} invalid · ${job.output_records??rows.length} output groups`: 'Waiting for an actual YARN job result.'}</p>{rows.length>0&&<div className="hadoop-table-wrap"><table><thead><tr>{Object.keys(rows[0]).map(k=><th key={k}>{k.replaceAll('_',' ')}</th>)}</tr></thead><tbody>{rows.slice(0,8).map((row,i)=><tr key={i}>{Object.values(row).map((v,j)=><td key={j}>{v||'—'}</td>)}</tr>)}</tbody></table>{rows.length>8&&<small>Showing 8 of {rows.length} result rows</small>}</div>}</article>})}</div>
 </section>
}
