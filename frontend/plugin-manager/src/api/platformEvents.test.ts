// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { subscribePlatformChanges } from './platformEvents'

class Source extends EventTarget {
  static instances: Source[] = []
  close = vi.fn()
  constructor(readonly url: string) { super(); Source.instances.push(this) }
}
let unsubscribe: (() => void) | undefined

afterEach(() => {
  unsubscribe?.()
  unsubscribe = undefined
  vi.useRealTimers()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  Source.instances = []
})

describe('platform state invalidations', () => {
  it('parks without timers and refreshes only on events, focus or visibility', () => {
    vi.useFakeTimers()
    vi.stubGlobal('EventSource', Source)
    vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible')
    const changed = vi.fn()
    unsubscribe = subscribePlatformChanges(changed)
    expect(Source.instances[0]?.url).toMatch(/\/console\/platform-adapters\/events$/)
    vi.advanceTimersByTime(60_000)
    expect(changed).not.toHaveBeenCalled()
    expect(vi.getTimerCount()).toBe(0)
    Source.instances[0]!.dispatchEvent(new Event('changed'))
    window.dispatchEvent(new Event('focus'))
    document.dispatchEvent(new Event('visibilitychange'))
    expect(changed).toHaveBeenCalledTimes(3)
  })

  it('ignores hidden changes and detaches everything on unmount', () => {
    vi.stubGlobal('EventSource', Source)
    const visibility = vi.spyOn(document, 'visibilityState', 'get').mockReturnValue('hidden')
    const changed = vi.fn()
    unsubscribe = subscribePlatformChanges(changed)
    const source = Source.instances[0]!
    source.dispatchEvent(new Event('changed'))
    expect(changed).not.toHaveBeenCalled()
    visibility.mockReturnValue('visible')
    document.dispatchEvent(new Event('visibilitychange'))
    expect(changed).toHaveBeenCalledTimes(1)
    unsubscribe()
    source.dispatchEvent(new Event('changed'))
    window.dispatchEvent(new Event('focus'))
    document.dispatchEvent(new Event('visibilitychange'))
    expect(changed).toHaveBeenCalledTimes(1)
    expect(source.close).toHaveBeenCalledTimes(1)
    unsubscribe = undefined
  })
})
