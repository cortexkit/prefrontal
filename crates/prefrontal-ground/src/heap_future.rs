//! Keeping child futures out of an async caller's stack frame.
//!
//! An unoptimized build (the dev and test profiles, which the real-daemon E2E
//! suite runs) gives every async function's poll function one stack slot per
//! child future it constructs, sized like that child, and the slots are not
//! shared between call sites. The whole frame stays on the stack while any
//! child is polled. A function that awaits many large children in turn, such
//! as a drain pass, therefore reserves roughly the sum of its children's sizes
//! on every poll, and those frames nest down the call chain onto one Tokio
//! worker stack (2 MiB by default).
//!
//! `Box::pin(child()).await` does not help the caller: the child is still
//! constructed in the caller's frame before it is moved to the heap.
//! [`heap_future`] constructs the child inside its own short-lived frame, so
//! the caller keeps only the box pointer.

use std::future::Future;
use std::pin::Pin;

/// Builds the future that `make` returns and moves it to the heap, leaving
/// only the box in the caller's frame. Use it as `heap_future(|| self.child(now)).await`.
#[inline(never)]
pub fn heap_future<F: Future>(make: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(make())
}
