import type {
  FieldMeta,
  Frame,
  SessionListener,
  SessionState,
  SyncedSessionEngineLike,
  SyncedSessionOptions,
  SyncTransport,
  SyncTransportFactory,
} from './types'
import { createBroadcastChannelTransport } from './transport'

function createPageId(): string {
  return `page-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`
}

function cloneState(state: SessionState): SessionState {
  return { ...state }
}

function isFrame(value: unknown): value is Frame {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as Frame).type === 'string' &&
    typeof (value as Frame).origin === 'string'
  )
}

export class SyncedSessionEngine implements SyncedSessionEngineLike {
  public readonly id: string

  private readonly channelName: string
  private readonly transport: SyncTransport
  private readonly resyncTimeout: number
  private readonly joinTimeout: number
  private readonly listeners = new Set<SessionListener>()

  private state: SessionState
  /** Per-field version/origin of the frame that last wrote the field. */
  private fieldMeta: Record<string, FieldMeta> = {}
  /** Lamport clock: the highest version this page has observed. */
  private clock = 0
  /** This page's own outgoing sequence number. */
  private ownSeq = 0
  /** Highest seq observed from each origin, including this page. */
  private watermark: Record<string, number> = {}
  /** Frames that arrived before the initial alignment finished. */
  private pendingFrames: Frame[] = []
  private alignedNow = false
  private joinTimer: ReturnType<typeof setTimeout> | null = null
  private resyncTimer: ReturnType<typeof setTimeout> | null = null
  private destroyed = false

  constructor(initialState: SessionState = {}, options: SyncedSessionOptions = {}) {
    this.id = options.origin ?? createPageId()
    this.channelName = options.channel ?? 'kea-synced-session'
    this.resyncTimeout = options.resyncTimeout ?? 1000
    this.joinTimeout = options.joinTimeout ?? 100
    this.state = cloneState(initialState)
    this.watermark[this.id] = 0
    for (const key of Object.keys(this.state)) {
      this.fieldMeta[key] = { version: 0, origin: this.id }
    }

    const transportOption = options.transport
    if (transportOption) {
      this.transport =
        typeof transportOption === 'function'
          ? (transportOption as SyncTransportFactory)(this.channelName)
          : transportOption
    } else {
      this.transport = createBroadcastChannelTransport(this.channelName)
    }
    this.transport.onMessage((frame) => this.receive(frame))

    // Announce ourselves and wait for the page with the highest version to
    // send a full snapshot before accepting any incremental frames.
    this.send({ type: 'hello', origin: this.id })
    this.joinTimer = setTimeout(() => this.finishJoin(), this.joinTimeout)
  }

  get version(): number {
    return this.clock
  }

  get aligned(): boolean {
    return this.alignedNow
  }

  getState(): SessionState {
    return this.state
  }

  subscribe(listener: SessionListener): () => void {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  /**
   * Apply a local edit. The change gets a fresh monotonic version and is
   * broadcast to the other pages. The local state is updated directly, so the
   * frame is never routed back through the receive path.
   */
  update(changes: SessionState): void {
    if (this.destroyed) {
      return
    }
    const keys = Object.keys(changes)
    if (keys.length === 0) {
      return
    }
    this.clock += 1
    this.ownSeq += 1
    const version = this.clock
    const seq = this.ownSeq
    this.watermark[this.id] = seq

    let changed = false
    for (const key of keys) {
      if (this.shouldWrite(key, version, this.id)) {
        this.state[key] = changes[key]
        this.fieldMeta[key] = { version, origin: this.id }
        changed = true
      }
    }
    if (changed) {
      this.emit()
    }
    this.send({ type: 'delta', origin: this.id, version, seq, changes })
  }

  destroy(): void {
    if (this.destroyed) {
      return
    }
    this.destroyed = true
    if (this.joinTimer) {
      clearTimeout(this.joinTimer)
      this.joinTimer = null
    }
    if (this.resyncTimer) {
      clearTimeout(this.resyncTimer)
      this.resyncTimer = null
    }
    this.listeners.clear()
    this.transport.close()
  }

  private send(frame: Frame): void {
    if (!this.destroyed) {
      this.transport.postMessage(frame)
    }
  }

  private emit(): void {
    for (const listener of Array.from(this.listeners)) {
      listener(this.state, this)
    }
  }

  /**
   * Field-level last-writer-wins: the frame carrying the highest version wins;
   * a frame whose version is not newer than the field's current version is
   * stale and discarded. Origin breaks a tie deterministically.
   */
  private shouldWrite(key: string, version: number, origin: string): boolean {
    const current = this.fieldMeta[key]
    if (!current) {
      return true
    }
    if (version > current.version) {
      return true
    }
    if (version < current.version) {
      return false
    }
    return origin !== current.origin && origin > current.origin
  }

  private receive(rawFrame: unknown): void {
    if (this.destroyed || !isFrame(rawFrame)) {
      return
    }
    const frame = rawFrame
    // Frames this page sent must never loop back into its own state.
    if (frame.origin === this.id) {
      return
    }

    // Targeted snapshots answer one specific page's hello/request; everybody
    // else must wait for an answer addressed to them.
    if (frame.type === 'snapshot' && frame.target && frame.target !== this.id) {
      return
    }

    if (!this.alignedNow) {
      if (frame.type === 'snapshot') {
        this.applySnapshot(frame)
        this.finishJoin()
        this.drainPendingFrames()
      } else {
        // Hold increments until alignment so nothing missed before the
        // snapshot is applied out of order.
        this.pendingFrames.push(frame)
        if (frame.type === 'delta') {
          this.observeClock(frame)
        }
      }
      return
    }

    this.handleFrame(frame)
  }

  private handleFrame(frame: Frame): void {
    if (frame.type === 'hello') {
      // A new page joined: hand it our full state so it aligns on the
      // highest-version page it can reach.
      this.send({
        type: 'snapshot',
        origin: this.id,
        target: frame.origin,
        version: this.clock,
        changes: cloneState(this.state),
        meta: { ...this.fieldMeta },
        watermark: { ...this.watermark },
      })
      return
    }

    if (frame.type === 'snapshot-request') {
      this.send({
        type: 'snapshot',
        origin: this.id,
        target: frame.origin,
        version: this.clock,
        changes: cloneState(this.state),
        meta: { ...this.fieldMeta },
        watermark: { ...this.watermark },
      })
      return
    }

    if (frame.type === 'snapshot') {
      this.applySnapshot(frame)
      return
    }

    if (frame.type === 'delta') {
      this.handleDelta(frame)
    }
  }

  private handleDelta(frame: Frame): void {
    const { origin, version, seq, changes } = frame
    if (typeof version !== 'number' || typeof seq !== 'number' || !changes) {
      return
    }

    // Continuity check on the origin's sequence. A skipped value means frames
    // were merged/dropped in transit, so incremental state can no longer be
    // trusted: ask a peer for a full snapshot.
    if (!(origin in this.watermark)) {
      // First frame ever seen from this origin; its stream starts here.
      this.watermark[origin] = 0
    }
    const expected = this.watermark[origin] + 1
    if (seq > expected) {
      this.scheduleResync()
      return
    }
    // Duplicate / already applied frame: drop it.
    if (seq < expected) {
      this.observeClock(frame)
      return
    }
    this.watermark[origin] = seq

    this.observeClock(frame)
    let changed = false
    for (const key of Object.keys(changes)) {
      if (this.shouldWrite(key, version, origin)) {
        this.state[key] = changes[key]
        this.fieldMeta[key] = { version, origin }
        changed = true
      }
    }
    if (changed) {
      this.emit()
    }
  }

  private observeClock(frame: Frame): void {
    if (typeof frame.version === 'number' && frame.version > this.clock) {
      this.clock = frame.version
    }
  }

  private applySnapshot(frame: Frame): void {
    if (typeof frame.version !== 'number' || !frame.changes) {
      return
    }
    // A snapshot older than everything we already know cannot teach us
    // anything; keep the higher-version state.
    if (this.alignedNow && frame.version < this.clock) {
      return
    }

    const nextMeta: Record<string, FieldMeta> = frame.meta ? { ...frame.meta } : {}
    const nextState: SessionState = {}
    for (const key of Object.keys(frame.changes)) {
      const meta = nextMeta[key] ?? { version: frame.version, origin: frame.origin }
      if (this.shouldWrite(key, meta.version, meta.origin)) {
        nextState[key] = frame.changes[key]
        nextMeta[key] = meta
      } else {
        nextState[key] = this.state[key]
        nextMeta[key] = this.fieldMeta[key]
      }
    }

    this.state = nextState
    this.fieldMeta = nextMeta
    this.observeClock(frame)

    if (frame.watermark) {
      for (const origin of Object.keys(frame.watermark)) {
        const seen = this.watermark[origin] ?? 0
        if (frame.watermark[origin] > seen) {
          this.watermark[origin] = frame.watermark[origin]
        }
      }
    }

    if (this.resyncTimer) {
      clearTimeout(this.resyncTimer)
      this.resyncTimer = null
    }
    this.emit()
  }

  private scheduleResync(): void {
    if (this.resyncTimer) {
      return
    }
    this.send({ type: 'snapshot-request', origin: this.id })
    this.resyncTimer = setTimeout(() => {
      this.resyncTimer = null
      // No answer yet: ask again.
      this.scheduleResync()
    }, this.resyncTimeout)
  }

  private finishJoin(): void {
    if (this.alignedNow) {
      return
    }
    this.alignedNow = true
    if (this.joinTimer) {
      clearTimeout(this.joinTimer)
      this.joinTimer = null
    }
  }

  private drainPendingFrames(): void {
    const frames = this.pendingFrames
    this.pendingFrames = []
    for (const frame of frames) {
      if (frame.origin === this.id) {
        continue
      }
      this.handleFrame(frame)
    }
  }
}
