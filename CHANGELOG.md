# Changelog

## 0.2.0

### Breaking

- The multi-consumer queue moved from `simplequeues::mpsc` to `simplequeues::mpmc`.
  Both handles were already `Clone`. The `mpsc` path is removed. Sync method
  signatures are otherwise unchanged.

### Added

- `async` feature. Default builds do not depend on `atomic-waker`,
  `event-listener`, or `futures-core`.
- `spsc::bounded_async` and `mpmc::bounded_async`, with `AsyncProducer`,
  `AsyncConsumer`, and `PopBatch`. Waiting parks the task and does not require
  a particular executor.
- `Closed<T>`, returned by async `send` when every consumer is gone. The item
  comes back with the error. The type is available without the `async` feature.
- `Stream` for both async consumers (`futures_core`). Both consumers are `Unpin`.
- `recv`, `ready`, `send`, and `wait_for_space` on the async handles.
  `recv` and `ready` are cancel-safe. `send` is not: cancelling it drops the item.

## 0.1.2

Sync SPSC and MPMC queues. The multi-consumer queue was named `mpsc`.
