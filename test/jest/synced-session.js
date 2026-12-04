import { SyncedSessionEngine, InMemoryTransportBus, BroadcastChannelTransport } from '../../src'

describe('SyncedSessionEngine', () => {
  let bus

  beforeEach(() => {
    jest.useFakeTimers('modern')
    bus = new InMemoryTransportBus()
  })

  afterEach(() => {
    jest.clearAllTimers()
    jest.useRealTimers()
  })

  const create = (id, initialState, options = {}) =>
    new SyncedSessionEngine(initialState, {
      origin: id,
      transport: () => bus.createTransport(),
      joinTimeout: 10,
      resyncTimeout: 50,
      ...options,
    })

  const flush = (ms = 20) => {
    jest.advanceTimersByTime(ms)
  }

  const watermark = (engine) => engine.watermark

  test('increments the version on every local change', () => {
    const page = create('page-a', {})
    expect(page.version).toBe(0)

    page.update({ status: 'pending' })
    expect(page.version).toBe(1)

    page.update({ status: 'followed' })
    expect(page.version).toBe(2)

    page.update({ owner: 'agent-1' })
    expect(page.version).toBe(3)
    page.destroy()
  })

  test('propagates a change from one tab to the others', async () => {
    const pageA = create('page-a', { status: 'pending' })
    const pageB = create('page-b', { status: 'pending' })
    await flush()

    pageA.update({ status: 'followed' })
    await flush()

    expect(pageB.getState().status).toBe('followed')
    expect(pageB.version).toBe(pageA.version)

    pageA.destroy()
    pageB.destroy()
  })

  test('notifies subscribers of both local and remote changes', async () => {
    const pageA = create('page-a', {})
    const pageB = create('page-b', {})
    await flush()

    const eventsA = []
    const eventsB = []
    pageA.subscribe((state) => eventsA.push({ ...state }))
    pageB.subscribe((state) => eventsB.push({ ...state }))

    pageA.update({ status: 'pending' })
    await flush()
    expect(eventsA).toHaveLength(1)
    expect(eventsB).toHaveLength(1)

    pageB.update({ status: 'done' })
    await flush()
    expect(eventsA[1].status).toBe('done')
    expect(eventsB[1].status).toBe('done')

    pageA.destroy()
    pageB.destroy()
  })

  test('a joining tab aligns on the highest-version page first', async () => {
    const pageA = create('page-a', { status: 'pending', owner: 'none' })
    await flush()
    pageA.update({ status: 'followed' })
    pageA.update({ owner: 'agent-7' })
    await flush()

    // Tab C opens later; it must not keep the stale state it opened with.
    const pageC = create('page-c', { status: 'stale', owner: 'stale' })
    await flush()

    expect(pageC.aligned).toBe(true)
    expect(pageC.getState()).toEqual({ status: 'followed', owner: 'agent-7' })
    expect(pageC.version).toBe(pageA.version)

    // Increments after alignment keep flowing.
    pageA.update({ status: 'closed' })
    await flush()
    expect(pageC.getState().status).toBe('closed')

    pageA.destroy()
    pageC.destroy()
  })

  test('increments queued before the snapshot are replayed after alignment', async () => {
    const pageA = create('page-a', { status: 'pending' })
    await flush()
    pageA.update({ status: 'followed' })

    // Page C's transport holds incoming frames until we release it, so its
    // hello cannot be answered synchronously: deltas genuinely queue up while
    // it is still unaligned.
    let holding = true
    const held = []
    const heldTransport = bus.createTransport()
    const originalOnMessage = heldTransport.onMessage.bind(heldTransport)
    heldTransport.onMessage = (handler) => {
      originalOnMessage((frame) => {
        if (holding) {
          held.push(frame)
        } else {
          handler(frame)
        }
      })
    }
    const pageC = new SyncedSessionEngine(
      { status: 'pending' },
      {
        origin: 'page-c',
        transport: heldTransport,
        joinTimeout: 10,
        resyncTimeout: 50,
      },
    )

    pageA.update({ owner: 'agent-2' })
    await flush(1)
    expect(pageC.aligned).toBe(false)

    holding = false
    for (const frame of held) {
      heldTransport.deliver(frame)
    }
    await flush()

    expect(pageC.getState().status).toBe('followed')
    expect(pageC.getState().owner).toBe('agent-2')

    pageA.destroy()
    pageC.destroy()
  })

  test('same-field conflict is resolved by highest version, stale frame dropped', async () => {
    const pageA = create('page-a', { status: 'pending' })
    const pageB = create('page-b', { status: 'pending' })
    await flush()

    // A's frame is v1, then B's local edit becomes v2 because B observed v1.
    pageA.update({ status: 'v1' })
    await flush()
    pageB.update({ status: 'v2' })
    await flush()

    expect(pageA.getState().status).toBe('v2')
    expect(pageB.getState().status).toBe('v2')

    // A late-arriving copy of the older frame must not overwrite the winner.
    pageA.transport.deliver({ type: 'delta', origin: 'page-a', version: 1, seq: 1, changes: { status: 'v1' } })
    expect(pageB.getState().status).toBe('v2')

    pageA.destroy()
    pageB.destroy()
  })

  test('a sequence gap triggers a full-state resync instead of applying a jump', async () => {
    const pageA = create('page-a', { status: 'pending' })
    // B's transport drops the intermediate frame and holds snapshot answers,
    // so the resync handshake stays observable instead of completing inside
    // the same synchronous delivery.
    const rawTransport = bus.createTransport()
    const heldSnapshots = []
    let skipped = false
    let releaseSnapshots = false
    const bTransport = {
      postMessage: (frame) => rawTransport.postMessage(frame),
      onMessage: (handler) => {
        rawTransport.onMessage((frame) => {
          if (!skipped && frame.type === 'delta' && frame.seq === 2) {
            skipped = true
            return
          }
          if (frame.type === 'snapshot' && !releaseSnapshots) {
            heldSnapshots.push(frame)
            return
          }
          handler(frame)
        })
      },
      close: () => rawTransport.close(),
    }
    const pageB = new SyncedSessionEngine(
      { status: 'pending' },
      {
        origin: 'page-b',
        transport: bTransport,
        joinTimeout: 10,
        resyncTimeout: 50,
      },
    )
    await flush()

    pageA.update({ status: 'one' })
    expect(pageB.getState().status).toBe('one')

    // The proxy merges two broadcasts: B sees seq 3 right after seq 1.
    pageA.update({ status: 'two' })
    pageA.update({ status: 'three' })

    // The jump frame is not applied; instead B asked for a full snapshot.
    expect(pageB.getState().status).toBe('one')
    expect(heldSnapshots).toHaveLength(1)

    // A's snapshot answer closes the gap with the whole current state.
    releaseSnapshots = true
    for (const frame of heldSnapshots) {
      rawTransport.deliver(frame)
    }

    expect(pageB.getState().status).toBe('three')
    expect(watermark(pageB)['page-a']).toBe(3)

    pageA.destroy()
    pageB.destroy()
  })

  test('after resync, following increments are applied continuously', async () => {
    const pageA = create('page-a', { n: 0 })
    const pageB = create('page-b', { n: 0 })
    await flush()

    pageA.update({ n: 1 })
    await flush()

    let skipped = false
    const originalDeliver = pageB.transport.deliver.bind(pageB.transport)
    pageB.transport.deliver = (frame) => {
      if (!skipped && frame.type === 'delta' && frame.seq === 2) {
        skipped = true
        return
      }
      originalDeliver(frame)
    }
    pageA.update({ n: 2 })
    pageA.update({ n: 3 })
    await flush()
    await flush(60)
    expect(pageB.getState().n).toBe(3)

    pageB.transport.deliver = originalDeliver
    pageA.update({ n: 4 })
    await flush()
    expect(pageB.getState().n).toBe(4)

    pageA.destroy()
    pageB.destroy()
  })

  test('frames broadcast by this page never loop back into its own state', () => {
    bus.loopback = true
    const page = create('page-a', { status: 'pending' })
    const events = []
    page.subscribe((state) => events.push({ ...state }))

    page.update({ status: 'followed' })

    // Only the local application happened; the echoed frame was ignored, so the
    // version and listener count did not advance a second time.
    expect(page.version).toBe(1)
    expect(events).toHaveLength(1)
    expect(page.getState().status).toBe('followed')
    page.destroy()
  })

  test('duplicate frames are dropped without extra state steps', async () => {
    const pageA = create('page-a', { status: 'pending' })
    const pageB = create('page-b', { status: 'pending' })
    await flush()

    pageA.update({ status: 'once' })
    await flush()
    const events = []
    pageB.subscribe((state) => events.push({ ...state }))

    pageA.transport.deliver({
      type: 'delta',
      origin: 'page-a',
      version: 1,
      seq: 1,
      changes: { status: 'once' },
    })
    expect(events).toHaveLength(0)
    expect(pageB.getState().status).toBe('once')

    pageA.destroy()
    pageB.destroy()
  })

  test('re-entering the workspace trusts the highest-version peer', async () => {
    const pageA = create('page-a', { status: 'pending' })
    const pageB = create('page-b', { status: 'pending' })
    await flush()
    pageA.update({ status: 'followed' })
    pageB.update({ note: 'call back' })
    await flush()

    // The tab is closed and reopened with an empty, stale local copy.
    const reopened = create('page-reopen', { status: 'stale' })
    await flush()

    expect(reopened.aligned).toBe(true)
    expect(reopened.getState().status).toBe('followed')
    expect(reopened.getState().note).toBe('call back')

    pageA.destroy()
    pageB.destroy()
    reopened.destroy()
  })

  test('three open tabs converge on the same state', async () => {
    const pageA = create('page-a', { status: 'pending' })
    const pageB = create('page-b', { status: 'pending' })
    const pageC = create('page-c', { status: 'pending' })
    await flush()

    pageA.update({ status: 'followed' })
    await flush()
    expect(pageB.getState().status).toBe('followed')
    expect(pageC.getState().status).toBe('followed')

    pageB.update({ owner: 'agent-3' })
    await flush()
    expect(pageA.getState().owner).toBe('agent-3')
    expect(pageC.getState().owner).toBe('agent-3')

    pageC.update({ note: 'escalate' })
    await flush()
    expect(pageA.getState().note).toBe('escalate')
    expect(pageB.getState().note).toBe('escalate')

    pageA.destroy()
    pageB.destroy()
    pageC.destroy()
  })

  test('a later lower-version snapshot cannot roll back newer fields', async () => {
    const pageA = create('page-a', {})
    const pageB = create('page-b', {})
    await flush()

    pageA.update({ status: 'v3' })
    pageA.update({ status: 'v4' })
    await flush()
    expect(pageB.version).toBe(2)

    // A stale full-state copy from a slow peer arrives after alignment.
    pageB.transport.deliver({
      type: 'snapshot',
      origin: 'slow-peer',
      version: 1,
      changes: { status: 'v1' },
      meta: { status: { version: 1, origin: 'slow-peer' } },
      watermark: {},
    })
    expect(pageB.getState().status).toBe('v4')
    expect(pageB.version).toBe(2)

    pageA.destroy()
    pageB.destroy()
  })

  test('a lone tab considers itself aligned after the join window', async () => {
    const page = create('solo', { status: 'pending' })
    expect(page.aligned).toBe(false)
    await flush()
    expect(page.aligned).toBe(true)
    page.update({ status: 'followed' })
    expect(page.getState().status).toBe('followed')
    page.destroy()
  })

  test('a tab joining while another tab is mid-join still converges', async () => {
    // pageB never answers pageA's hello (its inbound frames are held), so A
    // is still unaligned when pageC joins and says hello.
    const rawA = bus.createTransport()
    const held = []
    const aTransport = {
      postMessage: (frame) => rawA.postMessage(frame),
      onMessage: (handler) => rawA.onMessage((frame) => held.push([frame, handler])),
      close: () => rawA.close(),
    }
    const pageA = new SyncedSessionEngine(
      { status: 'pending' },
      {
        origin: 'page-a',
        transport: aTransport,
        joinTimeout: 10,
        resyncTimeout: 50,
      },
    )
    expect(pageA.aligned).toBe(false)

    const pageC = create('page-c', { status: 'stale' })
    await flush(1)
    // pageA now processes pageC's hello and answers with a snapshot; C then
    // aligns and A's own queued hello is answered by C in return.
    for (const [frame, handler] of held.splice(0)) {
      handler(frame)
    }
    await flush()

    expect(pageA.aligned).toBe(true)
    expect(pageC.aligned).toBe(true)

    pageA.update({ status: 'followed' })
    await flush()
    expect(pageC.getState().status).toBe('followed')

    pageA.destroy()
    pageC.destroy()
  })

  test('unsubscribe stops further notifications', async () => {
    const pageA = create('page-a', {})
    const pageB = create('page-b', {})
    await flush()

    const events = []
    const unsubscribe = pageB.subscribe((state) => events.push({ ...state }))
    pageA.update({ status: 'one' })
    await flush()
    unsubscribe()
    pageA.update({ status: 'two' })
    await flush()

    expect(events).toHaveLength(1)
    pageA.destroy()
    pageB.destroy()
  })

  test('BroadcastChannelTransport posts and receives frames through the channel', () => {
    const handlers = []
    const posted = []
    class FakeChannel {
      constructor(name) {
        this.name = name
      }
      postMessage(frame) {
        posted.push(frame)
      }
      set onmessage(handler) {
        handlers.push(handler)
      }
      close() {
        this.closed = true
      }
    }
    const original = global.BroadcastChannel
    global.BroadcastChannel = FakeChannel
    try {
      const transport = new BroadcastChannelTransport('test-channel')
      const frame = { type: 'delta', origin: 'x', version: 1, seq: 1, changes: { a: 1 } }
      transport.postMessage(frame)
      expect(posted).toEqual([frame])

      const received = []
      transport.onMessage((message) => received.push(message))
      handlers[0]({ data: frame })
      expect(received).toEqual([frame])

      transport.close()
      expect(transport.channel.closed).toBe(true)
    } finally {
      global.BroadcastChannel = original
    }
  })
})
