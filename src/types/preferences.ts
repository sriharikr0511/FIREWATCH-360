import type { Scope, TimeRange } from './fire'

export interface Preferences {
  density: 'comfortable' | 'compact'
  autoRefreshSeconds: number
  defaultScope: Scope
  defaultRange: TimeRange
  showStatusBanners: boolean
  reduceMotion: boolean
}

export const defaultPreferences: Preferences = {
  density: 'comfortable',
  autoRefreshSeconds: 60,
  defaultScope: 'Global',
  defaultRange: '24h',
  showStatusBanners: true,
  reduceMotion: false,
}

export type DataEnvironment = 'auto' | 'live' | 'demo'
