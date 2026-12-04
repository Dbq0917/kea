import type { Frame, SyncTransport, SyncTransportFactory } from './types'

/**
 * Default transport: a BroadcastChannel. Messages posted by a page are never
 * delivered back to the same BroadcastChannel instance by the browser, so the
 * engine still defensively filters echoes on top of this guarantee.
 */
export class BroadcastChannelTransport implements SyncTransport {
  private channel: BroadcastChannel

  constructor(channelName: string) {
    this.channel = new BroadcastChannel(channelName)
  }

  postMessage(frame: Frame): void {
    this.channel.postMessage(frame)
  }

  onMessage(handler: (frame: Frame) => void): void {
    this.channel.onmessage = (event: MessageEvent) => handler(event.data as Frame)
  }

  close(): void {
    this.channel.close()
  }
}

export const createBroadcastChannelTransport: SyncTransportFactory = (channelName) =>
  new BroadcastChannelTransport(channelName)

/**
 * In-memory pub/sub bus for tests. Every transport created by the same bus
 * reaches every other transport, including optional loopback delivery so the
 * echo-filtering logic can be exercised.
 */
export class InMemoryTransportBus {
  private transports = new Set<InMemoryTransport>()
  public loopback = false

  createTransport(): InMemoryTransport {
    const transport = new InMemoryTransport(this)
    this.transports.add(transport)
    return transport
  }

  release(transport: InMemoryTransport): void {
    this.transports.delete(transport)
  }

  publish(frame: Frame, from: InMemoryTransport): void {
    for (const transport of Array.from(this.transports)) {
      if (transport === from && !this.loopback) {
        continue
      }
      if (transport.closed) {
        continue
      }
      transport.deliver(frame)
    }
  }
}

export class InMemoryTransport implements SyncTransport {
  private handlers = new Set<(frame: Frame) => void>()
  public closed = false

  constructor(private readonly bus: InMemoryTransportBus) {}

  postMessage(frame: Frame): void {
    if (!this.closed) {
      this.bus.publish(frame, this)
    }
  }

  onMessage(handler: (frame: Frame) => void): void {
    this.handlers.add(handler)
  }

  deliver(frame: Frame): void {
    if (!this.closed) {
      for (const handler of Array.from(this.handlers)) {
        handler(frame)
      }
    }
  }

  close(): void {
    this.closed = true
    this.handlers.clear()
    this.bus.release(this)
  }
}
