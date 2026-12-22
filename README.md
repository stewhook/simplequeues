# simplequeues

Bounded lock-free queues with one `Producer` / `Consumer` shape.

One producer and one consumer, including a realtime thread, get a wait-free ring. Many producers or many consumers get a bounded MPMC queue. Both speak the same names: `push` gives an item back when the queue is full, `pop` returns immediately, and dropping the last producer is observable. The `async` feature adds task parking that runs on any executor and is absent from the default build.

[API reference](https://docs.rs/simplequeues) · [Repository](https://github.com/stewhook/simplequeues)

**0.2.1** · MSRV 1.85 · MIT

## Install

```toml
[dependencies]
simplequeues = "0.2.1"
```

Async waiting:

```toml
[dependencies]
simplequeues = { version = "0.2.1", features = ["async"] }
```

Default features are empty. Without `async`, the crate depends only on `rtrb` and `crossbeam-queue`.

## Pick a queue

| You have | Call | Handles | A call... |
| --- | --- | --- | --- |
| One producer thread, one consumer thread | `spsc::bounded(n)` | `&mut self`, not `Clone` | finishes in a bounded number of its own steps (wait-free) |
| Many producers, many consumers, or both | `mpmc::bounded(n)` | `Clone`, `&self` | returns immediately. A peer paused mid-`push` can stall the slot it claimed |
| Either split, and a task should sleep until the queue changes | `spsc::bounded_async(n)` or `mpmc::bounded_async(n)` | same rules as the sync pair | parks the task. Requires the `async` feature |

The async types are separate. Sync `push` never registers a waker.

`mpmc::bounded` panics if `capacity` is 0. `spsc::bounded(0)` does not panic, and it can never store an item, so use 1 or more there too.

Handles are `Send` when `T: Send`. MPMC handles are also `Sync`. Cloning a handle does not require `T: Clone` and does not clone items.

## One producer, one consumer

```rust
use simplequeues::spsc;

let (mut tx, mut rx) = spsc::bounded(256);

tx.push(1).unwrap();
tx.push_batch([2, 3, 4]).unwrap();

assert_eq!(rx.pop(), Some(1));
assert_eq!(rx.pop_exact(3).unwrap().collect::<Vec<_>>(), vec![2, 3, 4]);
```

`push_batch` is all-or-nothing. `push_batch_partial` writes the prefix that fits. `pop_exact` is the matching read for a fixed frame. `pop_batch` takes up to `max` and leaves the rest queued.

Slots from an SPSC pop iterator become free when the iterator is dropped, not when `next` yields. Collect the batch, or finish the loop, before the producer needs that space.

This is the queue to hold on a realtime thread.

## Many producers or many consumers

```rust
use simplequeues::mpmc;

let (tx, rx) = mpmc::bounded(8);
let tx_b = tx.clone();
let rx_b = rx.clone();

tx.push("a").unwrap();
tx_b.push("b").unwrap();

assert!(rx.pop().is_some());
assert!(rx_b.pop().is_some());
```

Each item is delivered once, in the order pushes commit. `push_iter` stops when the iterator ends or the queue fills, and it can stop halfway because another producer took the rest of the slots. `len`, `is_empty`, and `free_slots` are approximate: another handle can change them before the next line runs.

## Wait inside `select!`

`recv` waits for one item. `ready` waits until the queue is non-empty and removes nothing, which is the hook for a batch drain. Both are cancel-safe.

```rust
// Sketch. `Command`, `handle`, and `heartbeat` belong to the application.
// Tokio supplies `select!` and the timer; the queue does not depend on it.
use simplequeues::mpmc::AsyncConsumer;
use std::time::Duration;

async fn actor(commands: AsyncConsumer<Command>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            open = commands.ready() => {
                if !open {
                    break; // every producer is gone and the queue is empty
                }
                for cmd in commands.pop_batch(64) {
                    handle(cmd);
                }
            }
            _ = tick.tick() => heartbeat(),
        }
    }
}
```

Tokio is only in that snippet. The queue does not depend on it. `examples/async_actor.rs` is the same shape with threads and no runtime dependency:

```text
cargo run --example async_actor --features async
```

On an MPMC consumer, `recv` and `ready` are the methods that belong in `select!`. `poll_pop` keeps its registration on the handle. Leaving that poll half-finished can absorb a wakeup another consumer was waiting for.

### `send` drops the item if you cancel it

`send` waits until the item is queued. The future owns the item, so a lost `select!` branch drops it. `Ok` means the item is in the queue, not that a consumer has taken it.

`wait_for_space` and `push` are cancel-safe. The item stays with the caller:

```rust
// Sketch. `tx` is an `mpmc::AsyncProducer`, `job` is the value to send.
use simplequeues::Full;

let mut item = job;
loop {
    if !tx.wait_for_space().await {
        // every consumer is gone; `item` is still ours
        break;
    }
    match tx.push(item) {
        Ok(()) => break,
        Err(Full(back)) => item = back, // another producer took the slot
    }
}
```

SPSC has the same loop. There the handle is `&mut`, and a single producer does not lose the slot to anyone else.

`AsyncConsumer` implements `futures_core::Stream` and is `Unpin`. `StreamExt` combinators come from the `futures` crate, which this library does not pull in.

## Rules that keep items from disappearing

**A full push gives the item back.** `Err(Full(item))` means the queue did not take `item`. [`Full`](https://docs.rs/simplequeues/latest/simplequeues/struct.Full.html) and [`Closed`](https://docs.rs/simplequeues/latest/simplequeues/struct.Closed.html) implement `Error` even when `T` does not implement `Debug`.

**Empty is not closed.** `pop() == None` means nothing is queued right now. [`PopError`](https://docs.rs/simplequeues/latest/simplequeues/enum.PopError.html) separates that from "every producer is gone":

```rust
use simplequeues::{mpmc, PopError};

let (tx, rx) = mpmc::bounded(4);
tx.push(1).unwrap();
drop(tx);

assert_eq!(rx.try_pop(), Ok(1));
assert_eq!(rx.try_pop(), Err(PopError::Disconnected));
```

SPSC has no `try_pop`. After `is_abandoned` becomes true, pop once more. The producer can push and drop in the gap after an empty pop, and that extra pop is what sees the item. The loop is in the [`spsc` module docs](https://docs.rs/simplequeues/latest/simplequeues/spsc/index.html).

**After the consumers are gone, sync `push` still fills the queue.** Those items are dropped when the last producer drops. Async `send` returns `Err(Closed(item))` when it sees that no consumer is left, and the item is yours again.

## Allocation

| Path | After construction |
| --- | --- |
| Sync `push` / `pop`, either queue | No allocation |
| Async SPSC, every method | No allocation. A wake still enters the executor, which may lock |
| Async MPMC `push`, `pop`, `recv`, `ready`, `send`, `wait_for_space` | No allocation, including while waiting |
| Async MPMC `poll_pop`, `poll_ready`, `Stream::poll_next` | Allocates a small listener if the task actually sleeps |

Construction is the allocation. `T` may allocate inside its own `Drop` or constructors; the queue does not add an allocation per item.

## Upgrading from 0.1

0.1 exposed the multi-consumer queue as `simplequeues::mpsc`. It was always multi-consumer: both handles were `Clone`. 0.2 names it `mpmc`. The old path is gone. Sync method signatures are otherwise unchanged.

0.2 adds `Closed<T>` and, behind the `async` feature, `spsc::bounded_async` and `mpmc::bounded_async`. The default dependency set does not grow.

## Working on the crate

```text
cargo test
cargo test --all-features
cargo test --doc --all-features
cargo run --example async_actor --features async
cargo doc --all-features --no-deps
```

`docs/architecture.md` is the map of the four handles, the register-then-check wait, and the drop order the async queues depend on. Read it before changing a wake path.

## License

MIT. See [LICENSE](LICENSE).
