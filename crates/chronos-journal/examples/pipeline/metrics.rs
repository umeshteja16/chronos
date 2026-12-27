use std::{
    alloc::{GlobalAlloc, Layout, System},
    mem::MaybeUninit,
    sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    time::Duration,
};

struct CountingAllocator;

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;
pub static COUNTING: AtomicBool = AtomicBool::new(false);
pub static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
pub static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);

fn count(size: usize) {
    if COUNTING.load(Relaxed) {
        ALLOCATIONS.fetch_add(1, Relaxed);
        ALLOCATED_BYTES.fetch_add(size as u64, Relaxed);
    }
}

// SAFETY: All allocation operations delegate unchanged to the system allocator.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: The caller supplies the layout required by GlobalAlloc.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            count(layout.size());
        }
        pointer
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The pointer and layout are the pair supplied by the caller.
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: The caller supplies the layout required by GlobalAlloc.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            count(layout.size());
        }
        pointer
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: The caller supplies the existing allocation and requested size.
        let pointer = unsafe { System.realloc(ptr, layout, new_size) };
        if !pointer.is_null() {
            count(new_size);
        }
        pointer
    }
}

pub struct Resources {
    pub cpu_seconds: f64,
    pub peak_rss_kib: libc::c_long,
}

#[allow(unsafe_code)]
pub fn resources() -> std::io::Result<Resources> {
    let mut value = MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: The pointer is writable for a full rusage and is read only on success.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, value.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: A successful getrusage initializes the struct.
    let value = unsafe { value.assume_init() };
    let seconds = |time: libc::timeval| time.tv_sec as f64 + time.tv_usec as f64 / 1_000_000.0;
    Ok(Resources {
        cpu_seconds: seconds(value.ru_utime) + seconds(value.ru_stime),
        peak_rss_kib: value.ru_maxrss,
    })
}

const MAX_US: usize = 100_000;

pub struct Latency {
    bins: Vec<u64>,
    pub max: Duration,
}

impl Latency {
    pub fn new() -> Self {
        Self {
            bins: vec![0; MAX_US + 1],
            max: Duration::ZERO,
        }
    }

    pub fn record(&mut self, elapsed: Duration, count: usize) {
        self.max = self.max.max(elapsed);
        self.bins[elapsed.as_micros().min(MAX_US as u128) as usize] += count as u64;
    }

    pub fn percentile(&self, count: u64, percentile: u64) -> String {
        let rank = (count * percentile).div_ceil(100);
        let mut seen = 0;
        for (micros, amount) in self.bins.iter().enumerate() {
            seen += amount;
            if seen >= rank {
                if micros == MAX_US {
                    return format!(">={MAX_US}");
                }
                return micros.to_string();
            }
        }
        unreachable!("there was a latency sample for every recorded event");
    }
}
