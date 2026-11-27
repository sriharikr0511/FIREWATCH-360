import { useCallback, useEffect, useMemo, useState } from 'react'
import { API_BASE_URL, type SystemStatus } from '../services/api'
import { usePersistentState } from './usePersistentState'

export type NotificationTone = 'error' | 'warning' | 'success' | 'info'

export interface NotificationItem {
  id: string
  tone: NotificationTone
  title: string
  detail: string
  time: string | null
  /** Application page to open when the notification is selected. */
  page?: string
}

interface PipelineStatus {
  latest?: {
    run_id?: string
    overall_status?: string
    current_stage?: string
    completion_time?: string
    error_details?: { stage?: string; error?: string }[]
  } | null
  active?: boolean
}

function isStale(status: SystemStatus) {
  if (!status.last_collection_time) return false
  const age = Date.now() - new Date(status.last_collection_time).getTime()
  return age > Math.max(status.poll_interval_minutes, 15) * 2 * 60_000
}

export function buildNotifications(status: SystemStatus | null, pipeline: PipelineStatus | null, backendReachable: boolean): NotificationItem[] {
  const items: NotificationItem[] = []
  if (!backendReachable) {
    items.push({
      id: 'backend-unreachable',
      tone: 'error',
      title: 'Backend is not reachable',
      detail: `No healthy FastAPI service answered at ${API_BASE_URL}. Start the backend, then refresh.`,
      time: null,
      page: 'Help Centre',
    })
    return items
  }
  if (!status) return items

  if (!status.nasa_map_key_configured) {
    items.push({
      id: 'map-key-missing',
      tone: 'warning',
      title: 'NASA MAP_KEY is not configured',
      detail: 'The workspace runs on clearly labelled demonstration data until a backend-only FIRMS key is set in backend/.env.',
      time: null,
      page: 'Help Centre',
    })
  }

  const run = status.latest_collection_result
  if (run) {
    const runId = run.run_id || 'latest'
    if (run.status === 'failed') {
      items.push({ id: `ingest-${runId}-failed`, tone: 'error', title: 'NASA ingestion failed', detail: run.error || 'All configured FIRMS sources failed.', time: status.last_collection_time, page: 'Overview' })
    } else if (run.status === 'partial') {
      items.push({ id: `ingest-${runId}-partial`, tone: 'warning', title: 'NASA ingestion partially completed', detail: run.error || 'At least one source failed; stored observations are retained.', time: status.last_collection_time, page: 'Overview' })
    } else if (run.status === 'success' || run.status === 'running') {
      items.push({
        id: `ingest-${runId}-success`,
        tone: 'success',
        title: run.status === 'running' ? 'NASA ingestion in progress' : 'NASA ingestion completed',
        detail: `${run.inserted_count.toLocaleString()} new and ${run.existing_count.toLocaleString()} existing observations recorded.`,
        time: status.last_collection_time,
        page: 'Overview',
      })
    }
    for (const source of run.source_results || []) {
      if (source.status === 'FAILED') {
        items.push({ id: `source-${runId}-${source.source}`, tone: 'error', title: `${source.source} failed`, detail: source.error || 'The source returned no usable response.', time: status.last_collection_time, page: 'Overview' })
      } else if (source.status === 'SUCCESS_EMPTY') {
        items.push({ id: `source-empty-${runId}-${source.source}`, tone: 'info', title: `${source.source} returned no new rows`, detail: 'NASA answered successfully with an empty dataset for this window. This is not an error.', time: status.last_collection_time, page: 'Overview' })
      }
    }
  }

  if (status.nasa_map_key_configured && isStale(status)) {
    items.push({
      id: 'collection-stale',
      tone: 'warning',
      title: 'Stored NASA observations are stale',
      detail: `The newest successful collection is older than ${Math.max(status.poll_interval_minutes, 15) * 2} minutes. Check the scheduler and FIRMS quota.`,
      time: status.last_collection_time,
      page: 'Help Centre',
    })
  }

  if (pipeline?.latest) {
    const latest = pipeline.latest
    const pipelineId = latest.run_id || 'latest'
    if (latest.overall_status === 'FAILED' || latest.overall_status === 'PARTIALLY_COMPLETED') {
      const firstError = latest.error_details?.[0]?.error
      items.push({
        id: `pipeline-${pipelineId}-${latest.overall_status}`,
        tone: latest.overall_status === 'FAILED' ? 'error' : 'warning',
        title: `Pipeline ${latest.overall_status?.replaceAll('_', ' ').toLowerCase()}`,
        detail: firstError ? `${latest.current_stage || 'A stage'} — ${firstError}` : `Current stage: ${latest.current_stage?.replaceAll('_', ' ') || 'unknown'}.`,
        time: latest.completion_time || null,
        page: 'Big Data Processing',
      })
    } else if (latest.overall_status === 'RUNNING' || latest.overall_status === 'QUEUED') {
      items.push({ id: `pipeline-${pipelineId}-active`, tone: 'info', title: `Pipeline ${latest.overall_status?.toLowerCase()}`, detail: `Current stage: ${latest.current_stage?.replaceAll('_', ' ') || 'starting'}.`, time: null, page: 'Big Data Processing' })
    } else if (latest.overall_status === 'SUCCESS') {
      items.push({ id: `pipeline-${pipelineId}-success`, tone: 'success', title: 'Pipeline completed', detail: 'All recorded stages succeeded or were reused from a verified run.', time: latest.completion_time || null, page: 'Big Data Processing' })
    }
  }

  return items
}

export function useNotificationFeed() {
  const [status, setStatus] = useState<SystemStatus | null>(null)
  const [pipeline, setPipeline] = useState<PipelineStatus | null>(null)
  const [reachable, setReachable] = useState(false)
  const [readIds, setReadIds] = usePersistentState<string[]>('firewatch.notifications.read', [])
  const [dismissedIds, setDismissedIds] = usePersistentState<string[]>('firewatch.notifications.dismissed', [])

  const refresh = useCallback(async () => {
    try {
      const [statusResponse, pipelineResponse] = await Promise.all([
        fetch(`${API_BASE_URL}/system/status`, { headers: { Accept: 'application/json' } }),
        fetch(`${API_BASE_URL}/pipeline/status`, { headers: { Accept: 'application/json' } }),
      ])
      if (!statusResponse.ok) throw new Error(`status ${statusResponse.status}`)
      setStatus(await statusResponse.json() as SystemStatus)
      setPipeline(pipelineResponse.ok ? await pipelineResponse.json() as PipelineStatus : null)
      setReachable(true)
    } catch {
      setStatus(null)
      setPipeline(null)
      setReachable(false)
    }
  }, [])

  useEffect(() => {
    void refresh()
    const timer = window.setInterval(() => void refresh(), 60_000)
    return () => window.clearInterval(timer)
  }, [refresh])

  const items = useMemo(
    () => buildNotifications(status, pipeline, reachable).filter(item => !dismissedIds.includes(item.id)),
    [status, pipeline, reachable, dismissedIds],
  )
  const unread = items.filter(item => !readIds.includes(item.id)).length
  const markRead = useCallback((id: string) => setReadIds(current => [...new Set([...current, id])]), [setReadIds])
  const markAllRead = useCallback(() => setReadIds(current => [...new Set([...current, ...items.map(item => item.id)])]), [items, setReadIds])
  const dismiss = useCallback((id: string) => setDismissedIds(current => [...new Set([...current, id])]), [setDismissedIds])
  const clearDismissed = useCallback(() => setDismissedIds([]), [setDismissedIds])

  return { items, unread, readIds, refresh, markRead, markAllRead, dismiss, clearDismissed }
}

export type NotificationFeed = ReturnType<typeof useNotificationFeed>
