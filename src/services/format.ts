/** Text for a recorded pipeline value, which may be a number, a list or a per-job object. */
export function show(value: unknown, fallback = 'Unavailable'): string {
  if (value === null || value === undefined || value === '') return fallback
  if (Array.isArray(value)) return value.length ? value.map(item => show(item, fallback)).join(', ') : fallback
  if (typeof value === 'object') {
    const parts = Object.entries(value).map(([key, item]) => `${key}: ${show(item, fallback)}`)
    return parts.length ? parts.join(', ') : fallback
  }
  return String(value)
}
