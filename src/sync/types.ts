/**
 * Cross-tab session-state synchronization.
 *
 * Every state change carries a monotonically increasing version (a Lamport
 * timestamp). Each frame is also stamped with a per-origin sequence number so
 * a stream can be checked for continuity even when a proxy merges broadcasts.
 */

export type SessionState = Record<string, unknown>

export interface FieldMeta {
  /** Version of the frame that last wrote this field. */
  version: number
  /** Origin of the frame that last wrote this field. */
  origin: string
}

export type FrameType = 'hello' | 'delta' | 'snapshot-request' | 'snapshot'

export interface Frame {
  type: FrameType
  /** Originating page id. */
  origin: string
  /**
   * Monotonic Lamport version of the change. Every change bumps the version,
   * and a frame's version is always larger than every version its origin had
   * seen when it produced the change.
   */
  version?: number
  /** Per-origin strictly increasing sequence number, used for gap detection. */
  seq?: number
  /** Changed fields (delta and snapshot frames). */
  changes?: SessionState
  /** Last-writer metadata per field (snapshot frames). */
  meta?: Record<string, FieldMeta>
  /**
   * Highest sequence the origin has observed from every origin, including
   * itself (snapshot frames).
   */
  watermark?: Record<string, number>
  /** Page that asked for the snapshot (snapshot frames). */
  target?: string
}

export interface SyncTransport {
  postMessage(frame: Frame): void
  onMessage(handler: (frame: Frame) => void): void
  close(): void
}

export type SyncTransportFactory = (channelName: string) => SyncTransport

export interface SyncedSessionOptions {
  /** Channel name; tabs sharing a name synchronize the same session. */
  channel?: string
  /** Fixed page id (mainly for tests). A random one is generated otherwise. */
  origin?: string
  /** Override the transport, e.g. an in-memory bus in tests. */
  transport?: SyncTransport | SyncTransportFactory
  /**
   * Time to wait for a snapshot after detecting a gap or joining a channel
   * before asking again. Defaults to 1000ms.
   */
  resyncTimeout?: number
  /**
   * Time a freshly joined page waits for peers to answer its hello before it
   * considers itself aligned on its own state. Defaults to 100ms.
   */
  joinTimeout?: number
}

export type SessionListener = (state: SessionState, engine: SyncedSessionEngineLike) => void

export interface SyncedSessionEngineLike {
  readonly id: string
  readonly version: number
  readonly aligned: boolean
  getState(): SessionState
  update(changes: SessionState): void
  subscribe(listener: SessionListener): () => void
  destroy(): void
}
