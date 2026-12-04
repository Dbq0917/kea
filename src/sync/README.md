# Cross-tab session synchronization

`SyncedSessionEngine` keeps one session state consistent across the open
workbench tabs. It combines three concerns that previously lived apart: the
local session state, cross-tab broadcasts, and alignment when a tab joins.

## Protocol

### Monotonic version on every change

Every change carries a Lamport timestamp called `version`. A local edit bumps
the local clock, and any received frame first advances the clock to
`max(local, frame.version)`. Versions therefore never move backwards, and a
frame produced later always has a larger version than every frame its origin
had seen.

Each origin also stamps its frames with a per-origin, strictly increasing
`seq`, so receivers can check stream continuity independently of the shared
Lamport clock.

### Ordered frames and gap recovery

For every origin the receiver remembers the highest `seq` it applied (its
watermark). A frame must arrive as `watermark + 1`:

- a smaller `seq` is a duplicate and is dropped;
- a larger `seq` means broadcasts were merged or lost, so the incremental
  stream can no longer be trusted. The tab broadcasts a `snapshot-request`
  and waits for a peer's full `snapshot` instead of applying the jump.

### Field-level last-writer-wins

Each field records the `version`/`origin` of the frame that last wrote it.
An incoming write wins only when its version is larger; an out-of-date frame
is discarded field by field, so two tabs editing the same field cannot let a
late frame overwrite the newer value. Origin breaks an equal-version tie
deterministically.

### No self loopback

Frames whose `origin` equals the receiving page id are ignored. The local
state is updated directly inside `update()`, so a page's own broadcast never
advances its state a second time even if the transport echoes it.

### Join alignment before increments

A freshly opened tab broadcasts `hello` and stays unaligned for a short join
window. Every peer answers with a full `snapshot`; the tab adopts the
highest-version answer it receives. Incremental frames that arrive before
alignment are queued and replayed only after the snapshot is in place, so
changes missed while joining are filled in instead of being applied out of
order. If no peer answers, the tab aligns on its own state once the window
elapses.

## Usage

```ts
import { SyncedSessionEngine } from 'kea'

const session = new SyncedSessionEngine({ status: 'pending' }, { channel: 'customer-42' })

const unsubscribe = session.subscribe((state) => render(state))
session.update({ status: 'followed' })

// tab closes
unsubscribe()
session.destroy()
```

The default transport is a `BroadcastChannel`. Tests can inject any
`SyncTransport` (the package also exports an `InMemoryTransportBus`).
