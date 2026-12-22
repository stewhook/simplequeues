//! Failures from push and pop.
//!
//! [`Full`] and [`Closed`] carry the item that did not enter the queue, and they
//! implement [`Debug`](core::fmt::Debug), [`Display`](core::fmt::Display), and
//! [`Error`](core::error::Error) for every `T`. `T` does not have to implement
//! `Debug`, so `.unwrap()` still works when the queued type cannot be printed.
//! Both errors print without showing the item (`Full(..)`, `Closed(..)`).

use core::fmt;

/// A push did not run because the queue was full.
///
/// The rejected item is the public field. [`into_inner`](Self::into_inner)
/// returns the same value. The queue is unchanged.
///
/// ```
/// use simplequeues::{Full, spsc};
///
/// let (mut tx, _rx) = spsc::bounded(1);
/// tx.push(10).unwrap();
/// let Full(rejected) = tx.push(20).unwrap_err();
/// assert_eq!(rejected, 20);
/// ```
pub struct Full<T>(
    /// The item that was not pushed.
    pub T,
);

impl<T> Full<T> {
    /// Recover the item that was not pushed.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> fmt::Debug for Full<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Full(..)")
    }
}
impl<T> fmt::Display for Full<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("queue is full")
    }
}
impl<T> core::error::Error for Full<T> {}

/// An async send did not queue the item because every consumer is gone.
///
/// Returned by `AsyncProducer::send`. The item is the public field, so the
/// caller still has it. Dropping a `send` future does not produce `Closed`:
/// the item is dropped with the future. See the cancel-safety note on `send`.
///
/// This type is always available. Code that names the error does not need the
/// `async` feature.
///
/// ```
/// use simplequeues::Closed;
///
/// let err = Closed(String::from("kept"));
/// assert_eq!(err.into_inner(), "kept");
/// ```
pub struct Closed<T>(
    /// The item that was not queued.
    pub T,
);

impl<T> Closed<T> {
    /// Recover the item that was not queued.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> fmt::Debug for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Closed(..)")
    }
}
impl<T> fmt::Display for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Closed")
    }
}
impl<T> core::error::Error for Closed<T> {}

/// Why a non-blocking pop returned nothing.
///
/// The enum is [`non_exhaustive`](https://doc.rust-lang.org/reference/attributes/type_system.html#the-non_exhaustive-attribute),
/// so a `match` needs a wildcard arm.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PopError {
    /// Nothing is queued, and at least one producer still exists.
    ///
    /// A later push can still succeed. This is the ordinary empty queue.
    Empty,
    /// Nothing is queued, and every producer has been dropped.
    ///
    /// Further pops stay empty. Items that were queued before the last producer
    /// dropped are returned as `Ok` before this variant is.
    Disconnected,
}

impl fmt::Display for PopError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            PopError::Empty => "queue is empty",
            PopError::Disconnected => "queue is empty and all producers are gone",
        })
    }
}
impl core::error::Error for PopError {}
