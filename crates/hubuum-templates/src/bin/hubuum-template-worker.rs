//! Dedicated process: allocation failure must never terminate the server.
mod sandbox;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use hubuum_templates::{MAX_WORKER_EXECUTION_TIME, MAX_WORKER_HEAP_BYTES};

struct BudgetAllocator;
static PEAK: AtomicUsize = AtomicUsize::new(0);
static ALLOCATED: AtomicUsize = AtomicUsize::new(0);

fn reserve(size: usize) -> bool {
    ALLOCATED
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            current
                .checked_add(size)
                .filter(|next| *next <= MAX_WORKER_HEAP_BYTES)
        })
        .map(|previous| {
            PEAK.fetch_max(previous + size, Ordering::Relaxed);
        })
        .is_ok()
}

// SAFETY: allocation and deallocation always use System with the original
// layout. Accounting reserves capacity before System can allocate, and releases
// it only after deallocation; realloc reserves only positive growth. Failed
// allocation rolls back its reservation and follows GlobalAlloc's null contract.
unsafe impl GlobalAlloc for BudgetAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !reserve(layout.size()) {
            // Deliberate budget exhaustion exits without an abort/core dump.
            std::process::exit(70);
        }
        // SAFETY: caller supplies GlobalAlloc's valid layout.
        let pointer = unsafe { System.alloc(layout) };
        if pointer.is_null() {
            ALLOCATED.fetch_sub(layout.size(), Ordering::Relaxed);
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: this allocator delegates every successful allocation to System.
        unsafe { System.dealloc(pointer, layout) };
        ALLOCATED.fetch_sub(layout.size(), Ordering::Relaxed);
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let growth = new_size.saturating_sub(layout.size());
        if !reserve(growth) {
            std::process::exit(70);
        }
        // SAFETY: pointer/layout are the original System allocation and new_size
        // satisfies the caller's GlobalAlloc realloc contract.
        let resized = unsafe { System.realloc(pointer, layout, new_size) };
        if resized.is_null() {
            ALLOCATED.fetch_sub(growth, Ordering::Relaxed);
        } else if new_size < layout.size() {
            ALLOCATED.fetch_sub(layout.size() - new_size, Ordering::Relaxed);
        }
        resized
    }
}

#[global_allocator]
static ALLOCATOR: BudgetAllocator = BudgetAllocator;

fn main() {
    if std::env::args()
        .nth(1)
        .is_some_and(|value| value == "--version" || value == "--help")
    {
        println!(
            "hubuum-template-worker {}: bounded template execution protocol",
            env!("CARGO_PKG_VERSION")
        );
        return;
    }
    #[cfg(windows)]
    if std::env::args().nth(1).as_deref() == Some("--prepare-sandbox") {
        if let Err(error) = sandbox::prepare() {
            eprintln!("Could not provision template worker access: {error}");
            std::process::exit(1);
        }
        return;
    }
    // The child also expires if its supervising process exits.
    #[cfg(unix)]
    extern "C" fn deadline(_: libc::c_int) {
        // SAFETY: _exit is async-signal-safe and never runs destructors.
        unsafe { libc::_exit(71) }
    }
    #[cfg(unix)]
    // SAFETY: the handler has the POSIX signal ABI and lives for the process lifetime.
    unsafe {
        if libc::signal(libc::SIGALRM, deadline as *const () as libc::sighandler_t) == libc::SIG_ERR
        {
            std::process::exit(71);
        }
        libc::alarm(MAX_WORKER_EXECUTION_TIME.as_secs() as libc::c_uint);
    }
    #[cfg(not(unix))]
    std::thread::spawn(|| {
        std::thread::sleep(MAX_WORKER_EXECUTION_TIME);
        std::process::exit(71);
    });
    match sandbox::enter() {
        Ok(sandbox::Worker::Render) => {}
        #[cfg(windows)]
        Ok(sandbox::Worker::BrokerFinished) => return,
        Err(error) => {
            eprintln!("Could not isolate template worker: {error:?}");
            std::process::exit(sandbox::ISOLATION_FAILED);
        }
    }
    if hubuum_templates::serve_template_worker(|| PEAK.load(Ordering::Relaxed)).is_err() {
        std::process::exit(1);
    }
}
