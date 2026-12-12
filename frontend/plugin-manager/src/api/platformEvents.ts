import { API_BASE_URL } from '@/utils/constants'

/** Payload-free invalidations. Reconnect belongs to SSE, not a status polling timer. */
export function subscribePlatformChanges(onChange: () => void): () => void {
  const source = new EventSource(`${API_BASE_URL.replace(/\/$/, '')}/console/platform-adapters/events`)
  let closed = false
  const changed = () => {
    if (!closed && document.visibilityState !== 'hidden') onChange()
  }
  source.addEventListener('changed', changed)
  window.addEventListener('focus', changed)
  document.addEventListener('visibilitychange', changed)
  return () => {
    closed = true
    source.removeEventListener('changed', changed)
    source.close()
    window.removeEventListener('focus', changed)
    document.removeEventListener('visibilitychange', changed)
  }
}
