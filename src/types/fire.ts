export interface FireDetection {
  id: string
  latitude: number
  longitude: number
  brightness?: number | null
  scan?: number | null
  track?: number | null
  acq_date: string
  acq_time: string
  acquired_at?: string
  satellite: string
  confidence: 'low' | 'nominal' | 'high' | string
  version?: string
  bright_ti5?: number | null
  frp: number
  daynight: 'D' | 'N'
  instrument: string
  source?: string
  ingested_at?: string
  /** Demonstration records use a country label; live rows use a 1-degree grid cell label. */
  region: string
}
export type Scope = 'Global' | 'India'
export type TimeRange = '24h' | '7d' | '30d'
