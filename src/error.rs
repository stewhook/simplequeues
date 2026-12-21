use core::fmt;

/// The queue was full. Contains the item that couldn't be pushed.
pub struct Full<T>(pub T);
impl<T> Full<T> {
    pub fn into_inner(self) -> T { self.0 }
}
// Manual impls so that `.unwrap()` / `?` work even when `T: !Debug`.
impl<T> fmt::Debug for Full<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("Full(..)") }
}
impl<T> fmt::Display for Full<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("queue is full") }
}
impl<T> core::error::Error for Full<T> {}

pub struct Closed<T>(pub T);
impl<T> Closed<T> {
    pub fn into_inner(self) -> T { self.0 }
}
impl<T> fmt::Debug for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("Closed(..)") }
}
impl<T> fmt::Display for Closed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("Closed") }
}
impl<T> core::error::Error for Closed<T> {}

/// Why a pop returned nothing.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PopError {
    /// Nothing available right now; producers still exist.
    Empty,
    /// Nothing available, and every producer is gone. Nothing more will ever arrive.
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