import { useEffect } from 'react'
import { CircleMarker, MapContainer, TileLayer, Tooltip, useMap } from 'react-leaflet'
import MarkerClusterGroup from 'react-leaflet-cluster'
import 'react-leaflet-cluster/dist/assets/MarkerCluster.css'
import 'react-leaflet-cluster/dist/assets/MarkerCluster.Default.css'
import '../map.css'
import type { FireDetection, Scope } from '../types/fire'

function View({scope}:{scope:Scope}) { const map=useMap(); useEffect(()=>{map.flyTo(scope==='India'?[22,79]:[12,12],scope==='India'?4:2,{duration:.8})},[scope,map]); return null }
function color(frp:number){return frp>80?'#ff5e3a':frp>40?'#ffa14a':'#f8ce64'}
export default function FireMap({data,scope,large=false,onSelect}:{data:FireDetection[];scope:Scope;large?:boolean;onSelect?:(d:FireDetection)=>void}) {
 return <MapContainer center={scope==='India'?[22,79]:[12,12]} zoom={scope==='India'?4:2} minZoom={2} scrollWheelZoom className={`fire-map ${large?'map-large':''}`}><TileLayer className="dark-tiles" attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors' url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"/><View scope={scope}/><MarkerClusterGroup chunkedLoading showCoverageOnHover={false}>{data.map(d=><CircleMarker key={d.id} center={[d.latitude,d.longitude]} radius={Math.min(10,4+d.frp/30)} pathOptions={{color:color(d.frp),fillColor:color(d.frp),fillOpacity:.76,weight:1.5}} eventHandlers={{click:()=>onSelect?.(d)}}><Tooltip direction="top"><strong>{d.region}</strong><br/>{d.confidence} · {d.frp} MW</Tooltip></CircleMarker>)}</MarkerClusterGroup></MapContainer>
}
