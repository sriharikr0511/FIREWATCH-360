import { useEffect, useState } from 'react'
import { AlertTriangle, Download, Flame, RefreshCw, ShieldCheck, Workflow } from 'lucide-react'
import './IntelligencePanel.css'

const base=(import.meta.env.VITE_API_BASE_URL||'http://127.0.0.1:8901/api/v1').replace(/\/$/,'')
type Payload=Record<string,any>
const fmt=(v:unknown)=>v===null||v===undefined?'Unavailable':typeof v==='number'?new Intl.NumberFormat('en-US',{maximumFractionDigits:2}).format(v):String(v)
export default function IntelligencePanel(){
 const [data,setData]=useState<Payload|null>(null),[error,setError]=useState(''),[busy,setBusy]=useState(false)
 async function load(){setBusy(true);setError('');try{const r=await fetch(base+'/intelligence/overview');if(!r.ok)throw Error('Intelligence API returned '+r.status);setData(await r.json())}catch(e){setError(e instanceof Error?e.message:'Unable to load consolidated intelligence')}finally{setBusy(false)}}
 useEffect(()=>{void load()},[])
 const metrics=data?.metrics||{}
 const rows=(entry:any)=>entry?.rows||[]
 return <section className="intelligence-panel"><header className="intelligence-head"><div><span className="method-kicker"><Flame size={14}/> FIRE ACTIVITY INTELLIGENCE</span><h2>Consolidated analytical view</h2><p>Manifest-backed results from Hadoop MapReduce, Pig and Spark.</p></div><button className="refresh-btn" onClick={()=>void load()} disabled={busy}><RefreshCw size={15}/>{busy?'Refreshing':'Refresh'}</button></header>
  {error&&<div className="pipeline-alert">{error}</div>}<div className="intelligence-metrics">{[['Total observations',metrics.total_observations],['High-confidence detections',metrics.high_confidence_detections],['Average FRP · MW',metrics.average_frp_mw],['Latest successful processing',data?.latest_successful_processing_time]].map(([label,item]:any)=><article key={label}><span>{label}</span><b>{fmt(item?.value??item)}</b><small>{item?.status||'AVAILABLE'} · {item?.source||'pipeline manifest'}</small></article>)}</div>
  <div className="intelligence-grid"><section><h3><AlertTriangle size={15}/> Statistical activity anomalies</h3><p>Detection-count deviations with a seven-day baseline. These are not fire predictions.</p>{rows(data?.statistical_activity_anomalies).slice(0,8).map((r:any,i:number)=><div className="intelligence-row" key={i}><b>{r.grid_cell_id||r.grid_latitude+', '+r.grid_longitude}</b><span>{r.anomaly_status} · {r.current_count} detections · baseline {fmt(r.historical_mean)} · z {fmt(r.z_score)}</span></div>)}{!rows(data?.statistical_activity_anomalies).length&&<small>{data?.statistical_activity_anomalies?.status||'UNAVAILABLE'} · No verified anomaly rows.</small>}</section>
   <section><h3><ShieldCheck size={15}/> Persistent observed hotspots</h3><p>Ranked by active dates, detections and mean FRP; not an official danger ranking.</p>{rows(data?.persistent_hotspots).slice(0,8).map((r:any,i:number)=><div className="intelligence-row" key={i}><b>{r.grid_cell_id||'Grid '+(i+1)}</b><span>Rank {r.activity_rank} · {r.detection_count} detections · {r.active_days} active days · {fmt(r.average_frp_mw)} MW avg.</span></div>)}{!rows(data?.persistent_hotspots).length&&<small>{data?.persistent_hotspots?.status||'UNAVAILABLE'} · No verified hotspot rows.</small>}</section>
   <section><h3><Workflow size={15}/> Satellite distribution</h3><p>Counts summarize observations, not unique fires or proven sensor accuracy.</p>{rows(data?.satellite_distribution).map((r:any,i:number)=><div className="intelligence-row" key={i}><b>{r.source}</b><span>{r.detection_count} observations · high confidence {r.high_confidence_detections??'Unavailable'}</span></div>)}{!rows(data?.satellite_distribution).length&&<small>{data?.satellite_distribution?.status||'UNAVAILABLE'} · No verified satellite rows.</small>}</section>
  </div><div className="intelligence-report-links">{[['JSON','json'],['CSV','csv'],['PDF','pdf']].map(([label,format])=><a key={format} href={base+'/intelligence/report?format='+format} target="_blank" rel="noreferrer"><Download size={14}/>{label} report</a>)}</div><p className="intelligence-basis">{data?.basis||'No completed analytics are currently available.'}</p>
 </section>
}
