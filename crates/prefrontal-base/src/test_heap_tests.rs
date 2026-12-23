//! Heap accounting for the library's unit-test binary.
//!
//! The build's allocator is wrapped so a test can measure the peak growth of
//! heap bytes held by the calling thread while an operation runs. That lets a test
//! assert that memory stays bounded however large the input is. Counting is
//! per thread and switched on only inside [`peak_heap_bytes`], so tests running
//! in parallel on other threads neither disturb nor pay for a measurement.

#[cfg(not(feature = "heap-profile"))]
use std::alloc::System as Backend;
use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
#[cfg(feature = "heap-profile")]
use tikv_jemallocator::Jemalloc as Backend;

struct ThreadCountingAllocator;

thread_local! {
    static MEASURING: Cell<bool> = const { Cell::new(false) };
    static LIVE_BYTES: Cell<isize> = const { Cell::new(0) };
    static PEAK_BYTES: Cell<isize> = const { Cell::new(0) };
}

fn record(delta: isize) {
    // `try_with` because the allocator also runs while a thread's locals are
    // being torn down; those allocations are simply not counted.
    let _ = MEASURING.try_with(|measuring| {
        if !measuring.get() {
            return;
        }
        let live = LIVE_BYTES.with(|live| {
            let now = live.get() + delta;
            live.set(now);
            now
        });
        PEAK_BYTES.with(|peak| peak.set(peak.get().max(live)));
    });
}

unsafe impl GlobalAlloc for ThreadCountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { Backend.alloc(layout) };
        if !pointer.is_null() {
            record(layout.size() as isize);
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { Backend.alloc_zeroed(layout) };
        if !pointer.is_null() {
            record(layout.size() as isize);
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { Backend.dealloc(pointer, layout) };
        record(-(layout.size() as isize));
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { Backend.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            record(new_size as isize - layout.size() as isize);
        }
        moved
    }
}

#[global_allocator]
static ALLOCATOR: ThreadCountingAllocator = ThreadCountingAllocator;

/// Run `operation` and return its result together with the largest number of
/// heap bytes this thread held at any moment during it, counted from zero at
/// the start. Memory freed during the operation but allocated before it can
/// only lower the count, so the figure never overstates what the operation
/// itself needed.
pub fn peak_heap_bytes<T>(operation: impl FnOnce() -> T) -> (T, usize) {
    let (result, peak, _) = measure_heap_bytes(operation);
    (result, peak)
}

/// Run `operation` and measure the net heap growth when it returns, not the
/// temporary allocations it used to produce its result.
pub fn retained_heap_bytes<T>(operation: impl FnOnce() -> T) -> (T, usize) {
    let (result, _, live) = measure_heap_bytes(operation);
    (result, live)
}

fn measure_heap_bytes<T>(operation: impl FnOnce() -> T) -> (T, usize, usize) {
    LIVE_BYTES.with(|live| live.set(0));
    PEAK_BYTES.with(|peak| peak.set(0));
    MEASURING.with(|measuring| measuring.set(true));
    let result = operation();
    MEASURING.with(|measuring| measuring.set(false));
    let peak = PEAK_BYTES.with(Cell::get);
    let live = LIVE_BYTES.with(Cell::get);
    (
        result,
        usize::try_from(peak).unwrap_or(0),
        usize::try_from(live).unwrap_or(0),
    )
}
