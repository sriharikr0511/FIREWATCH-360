import type { FireDetection, Scope, TimeRange } from '../types/fire'

export const API_BASE_URL = (import.meta.env.VITE_API_BASE_URL || 'http://127.0.0.1:8901/api/v1').replace(/\/$/, '')

export interface BackendHealth {
  status: string
  nasa_map_key_configured: boolean
}
export interface SystemStatus {
  backend_status: string
  nasa_api_connection_status: 'not_configured' | 'configured' | 'connected' | 'error' | string
  nasa_map_key_configured: boolean
  last_collection_time: string | null
  next_scheduled_collection: string | null
  total_records_stored: number
  latest_collection_result: {
    run_id?: string
    status: string
    inserted_count: number
    existing_count: number
    error: string | null
    source_results?: SourceResult[]
  } | null
  configured_sources: string[]
  poll_interval_minutes: number
}
export interface SourceResult {
  source: string
  status: 'SUCCESS_WITH_RECORDS' | 'SUCCESS_EMPTY' | 'FAILED' | string
  records_returned: number
  inserted: number
  existing: number
  raw_file?: string | null
  error?: string
}
export interface Summary {
  total_detections: number
  high_confidence_detections: number
  average_frp: number
  maximum_frp: number
  active_grid_cells: number
  last_successful_ingestion: string | null
}
export interface HourlyPoint { hour: string; detections: number }
export interface DailyPoint { date: string; detections: number }
export interface SatellitePoint { source: string; satellite: string; detections: number }
export interface FrpPoint { band: string; detections: number }
export interface ConfidencePoint { confidence: string; detections: number }
export interface DayNightSummary { day: number; night: number }
export interface RegionPoint { grid_cell: string; latitude_cell: number; longitude_cell: number; detections: number }
export interface AnalyticsBundle {
  hourly: HourlyPoint[]
  daily: DailyPoint[]
  satellites: SatellitePoint[]
  frp: FrpPoint[]
  confidence: ConfidencePoint[]
  dayNight: DayNightSummary
  regions: RegionPoint[]
}
export interface DashboardData {
  status: SystemStatus
  detections: FireDetection[]
  summary: Summary
  analytics: AnalyticsBundle
}
export class ApiError extends Error {
  constructor(message: string, public readonly status?: number) { super(message); this.name = 'ApiError' }
}

async function request<T>(url: string): Promise<T> {
  const controller = new AbortController()
  const timeout = window.setTimeout(() => controller.abort(), 30000)
  try {
    const response = await fetch(url, { signal: controller.signal, headers: { Accept: 'application/json' } })
    if (!response.ok) {
      let reason = `API request failed (${response.status})`
      try {
        const payload = await response.json() as { detail?: unknown }
        if (typeof payload.detail === 'string') reason = payload.detail
        else if (Array.isArray(payload.detail)) reason = payload.detail.map((item: unknown) => typeof item === 'object' && item !== null && 'msg' in item ? String((item as { msg: unknown }).msg) : String(item)).join('; ')
      } catch { /* retain status text */ }
      throw new ApiError(reason, response.status)
    }
    return await response.json() as T
  } catch (error) {
    if (error instanceof ApiError) throw error
    if (error instanceof DOMException && error.name === 'AbortError') throw new ApiError('Backend request timed out')
    throw new ApiError('Backend is unavailable. Check that FastAPI is running on port 8901.')
  } finally { window.clearTimeout(timeout) }
}

function paramsFor(scope: Scope, range: TimeRange, source?: string, confidence?: string, daynight?: string) {
  const params = new URLSearchParams({ scope: scope.toLowerCase(), hours: range === '24h' ? '24' : range === '7d' ? '168' : '720' })
  if (source) params.set('source', source)
  if (confidence) params.set('confidence', confidence)
  if (daynight) params.set('daynight', daynight)
  return params
}

export async function getBackendHealth(): Promise<BackendHealth> {
  const base = API_BASE_URL.replace(/\/api\/v1$/, '')
  return request<BackendHealth>(`${base}/api/health`)
}

export async function getDashboardData(scope: Scope, range: TimeRange, source?: string, confidence?: string, daynight?: string): Promise<DashboardData> {
  const params = paramsFor(scope, range, source, confidence, daynight)
  const query = params.toString()
  const [status, detections, summary, hourly, daily, satellites, frp, confidencePoints, dayNight, regions] = await Promise.all([
    request<SystemStatus>(`${API_BASE_URL}/system/status`),
    request<FireDetection[]>(`${API_BASE_URL}/detections?${query}&limit=5000`),
    request<Summary>(`${API_BASE_URL}/summary?${query}`),
    request<HourlyPoint[]>(`${API_BASE_URL}/analytics/hourly?${query}`),
    request<DailyPoint[]>(`${API_BASE_URL}/analytics/daily?${query}`),
    request<SatellitePoint[]>(`${API_BASE_URL}/analytics/satellites?${query}`),
    request<FrpPoint[]>(`${API_BASE_URL}/analytics/frp?${query}`),
    request<ConfidencePoint[]>(`${API_BASE_URL}/analytics/confidence?${query}`),
    request<DayNightSummary>(`${API_BASE_URL}/analytics/day-night?${query}`),
    request<RegionPoint[]>(`${API_BASE_URL}/analytics/regions?${query}&limit=5`),
  ])
  const liveRows = detections.map(d => ({ ...d, region: `lat=${Math.floor(d.latitude)}, lon=${Math.floor(d.longitude)}`, confidence: String(d.confidence).toLowerCase() }))
  return { status, detections: liveRows, summary, analytics: { hourly, daily, satellites, frp, confidence: confidencePoints, dayNight, regions } }
}

export async function triggerIngestion(): Promise<{ status: string; inserted_count: number }> {
  const response = await fetch(`${API_BASE_URL}/ingestion/run`, { method: 'POST' })
  if (!response.ok) throw new ApiError(`Manual collection failed (${response.status})`, response.status)
  return response.json()
}
