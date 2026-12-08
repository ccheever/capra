//! Lock-free per-worker VM & GC telemetry exposed on `GET /_debug/vm`.

use ibex_vm::Vm;
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerTelemetrySnapshot {
    pub worker_id: usize,
    pub draining: bool,
    pub charged_bytes: u64,
    pub bound_callbacks: u64,
    pub minor_gc_count: u64,
    pub minor_gc_max_us: u64,
    pub major_gc_count: u64,
    pub major_gc_max_us: u64,
    pub drain_gc_count: u64,
    pub drain_gc_total_us: u64,
    pub drain_gc_max_us: u64,
    pub in_flight_major_gc_count: u64,
    pub recoveries: u64,
}

#[derive(Default)]
pub(crate) struct WorkerTelemetryAtomics {
    charged_bytes: AtomicU64,
    bound_callbacks: AtomicU64,
    minor_gc_count: AtomicU64,
    minor_gc_max_us: AtomicU64,
    major_gc_count: AtomicU64,
    major_gc_max_us: AtomicU64,
    drain_gc_count: AtomicU64,
    drain_gc_total_us: AtomicU64,
    drain_gc_max_us: AtomicU64,
    pub(crate) recoveries: AtomicU64,
}

impl WorkerTelemetryAtomics {
    pub(crate) fn update_from_vm(&self, vm: &Vm) {
        let st = vm.heap_stats();
        self.charged_bytes
            .store(vm.heap.charged_bytes() as u64, Ordering::Relaxed);
        self.bound_callbacks
            .store(vm.roots.bound_callbacks.len() as u64, Ordering::Relaxed);
        self.minor_gc_count
            .store(st.minor_gc_count, Ordering::Relaxed);
        self.minor_gc_max_us
            .store(st.minor_gc_max_us, Ordering::Relaxed);
        self.major_gc_count
            .store(st.major_gc_count, Ordering::Relaxed);
        self.major_gc_max_us
            .store(st.major_gc_max_us, Ordering::Relaxed);
    }

    pub(crate) fn record_drain_gc(&self, elapsed_us: u64) {
        self.drain_gc_count.fetch_add(1, Ordering::Relaxed);
        self.drain_gc_total_us
            .fetch_add(elapsed_us, Ordering::Relaxed);
        self.drain_gc_max_us.fetch_max(elapsed_us, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self, worker_id: usize, draining: bool) -> WorkerTelemetrySnapshot {
        let major = self.major_gc_count.load(Ordering::Relaxed);
        let drain = self.drain_gc_count.load(Ordering::Relaxed);
        WorkerTelemetrySnapshot {
            worker_id,
            draining,
            charged_bytes: self.charged_bytes.load(Ordering::Relaxed),
            bound_callbacks: self.bound_callbacks.load(Ordering::Relaxed),
            minor_gc_count: self.minor_gc_count.load(Ordering::Relaxed),
            minor_gc_max_us: self.minor_gc_max_us.load(Ordering::Relaxed),
            major_gc_count: major,
            major_gc_max_us: self.major_gc_max_us.load(Ordering::Relaxed),
            drain_gc_count: drain,
            drain_gc_total_us: self.drain_gc_total_us.load(Ordering::Relaxed),
            drain_gc_max_us: self.drain_gc_max_us.load(Ordering::Relaxed),
            in_flight_major_gc_count: major.saturating_sub(drain),
            recoveries: self.recoveries.load(Ordering::Relaxed),
        }
    }
}
