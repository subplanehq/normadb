//! A counting wrapper around the system allocator, for tests that hold a
//! code path to a peak heap ceiling (law 7, bounded by construction).
//!
//! A test binary installs it with `#[global_allocator]`, calls
//! [`CountingAlloc::reset_peak`] before the measured work, and reads
//! [`CountingAlloc::peak`] after it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

/// [`System`] with a count of live heap bytes and their high-water mark.
#[derive(Debug, Default)]
pub struct CountingAlloc {
    live: AtomicUsize,
    peak: AtomicUsize,
}

impl CountingAlloc {
    /// A counter at zero.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            live: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }

    /// Heap bytes allocated through this allocator and not yet freed.
    #[must_use]
    #[inline]
    pub fn live(&self) -> usize {
        self.live.load(Ordering::Relaxed)
    }

    /// The most live bytes seen since the last [`CountingAlloc::reset_peak`].
    #[must_use]
    #[inline]
    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    /// Restarts the high-water mark at the current live bytes, which it
    /// returns: the baseline to subtract from a later [`CountingAlloc::peak`].
    pub fn reset_peak(&self) -> usize {
        let live = self.live();
        self.peak.store(live, Ordering::Relaxed);
        live
    }

    #[inline]
    fn grew(&self, bytes: usize) {
        let live = self.live.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak.fetch_max(live, Ordering::Relaxed);
    }

    #[inline]
    fn shrank(&self, bytes: usize) {
        self.live.fetch_sub(bytes, Ordering::Relaxed);
    }
}

#[expect(
    unsafe_code,
    reason = "GlobalAlloc is an unsafe trait; the impl forwards to System"
)]
// SAFETY: every method forwards to `System` with the caller's arguments
// unchanged, so `System` upholds the `GlobalAlloc` contract; the counters
// only observe sizes and never touch the memory.
unsafe impl GlobalAlloc for CountingAlloc {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds `GlobalAlloc::alloc`'s contract for
        // `layout`, which is passed through unchanged.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            self.grew(layout.size());
        }
        ptr
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: as `alloc`.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            self.grew(layout.size());
        }
        ptr
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller guarantees `ptr` was allocated by this
        // allocator, hence by `System`, with `layout`.
        unsafe { System.dealloc(ptr, layout) };
        self.shrank(layout.size());
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller guarantees `ptr` was allocated by `System`
        // with `layout` and that `new_size` is valid for its alignment.
        let moved = unsafe { System.realloc(ptr, layout, new_size) };
        if !moved.is_null() {
            let old = layout.size();
            if new_size >= old {
                self.grew(new_size - old);
            } else {
                self.shrank(old - new_size);
            }
        }
        moved
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[expect(
        unsafe_code,
        reason = "drives the allocator directly, as the global allocator would"
    )]
    fn counts_live_bytes_and_their_peak() {
        let heap = CountingAlloc::new();
        let small = Layout::from_size_align(64, 8).unwrap();
        let big = Layout::from_size_align(4096, 16).unwrap();
        // SAFETY: both layouts have a non-zero size; every pointer is freed
        // or reallocated once, with the layout it currently has.
        unsafe {
            let a = heap.alloc(small);
            assert!(!a.is_null());
            let b = heap.alloc_zeroed(big);
            assert!(!b.is_null());
            assert_eq!(*b, 0);
            assert_eq!(heap.live(), 64 + 4096);
            assert_eq!(heap.peak(), 64 + 4096);
            heap.dealloc(b, big);
            assert_eq!(heap.live(), 64);
            assert_eq!(heap.peak(), 64 + 4096);
            assert_eq!(heap.reset_peak(), 64);
            assert_eq!(heap.peak(), 64);
            let a = heap.realloc(a, small, 1024);
            assert!(!a.is_null());
            assert_eq!((heap.live(), heap.peak()), (1024, 1024));
            let grown = Layout::from_size_align(1024, 8).unwrap();
            let a = heap.realloc(a, grown, 16);
            assert!(!a.is_null());
            assert_eq!((heap.live(), heap.peak()), (16, 1024));
            let shrunk = Layout::from_size_align(16, 8).unwrap();
            heap.dealloc(a, shrunk);
        }
        assert_eq!(heap.live(), 0);
    }
}
