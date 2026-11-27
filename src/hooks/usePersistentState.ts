import { useEffect, useState } from 'react'

/** State that survives reloads. Falls back silently if storage is unavailable. */
export function usePersistentState<T>(key: string, initial: T) {
  const [value, setValue] = useState<T>(() => {
    try {
      const raw = window.localStorage.getItem(key)
      return raw === null ? initial : (JSON.parse(raw) as T)
    } catch {
      return initial
    }
  })

  useEffect(() => {
    try {
      window.localStorage.setItem(key, JSON.stringify(value))
    } catch {
      /* private mode or storage full: keep in-memory state */
    }
  }, [key, value])

  return [value, setValue] as const
}
