//! Tokio-bridged pool of warm, multiplexed `ibex-vm` worker threads.
//!
//! Architecture highlights:
//! - One locked-down `RealmTemplate` captures `ibex-web-core` (`URL`, `TextEncoder`,
//!   `crypto.randomUUID`), bundled `@expo/entity` + `graphql-js`, and the pre-constructed
//!   `GraphQLSchema` ONCE at startup (with `setImmediate` prelude capability for `DataLoader`).
//! - Each OS worker thread keeps its `Vm` warm across requests (`0 µs` reset on the hot path,
//!   retaining `RealmTemplate` for instant sub-millisecond OOM/fault recovery) and multiplexes
//!   many concurrent requests over ONE unified `WorkerMsg` channel so slow DB/network I/O never
//!   stalls other requests on the same worker.
//! - Host capabilities are minted ONCE per worker onto a frozen `host` object (zero ambient
//!   globals, O(1) `CapTable` slots across unlimited requests), while every GraphQL request
//!   creates its own fresh `ViewerContext` and per-request `DataLoader`s.

use crate::db::{ProjectRecord, SqliteDb, UpdateRecord};
use crate::kernels;
use crate::vm_telemetry::WorkerTelemetryAtomics;
pub use crate::vm_telemetry::WorkerTelemetrySnapshot;
use ibex_seam::serde_bridge::{from_js, to_js};
use ibex_seam::{get_plain_prop, new_plain_object, set_plain_prop};
use ibex_value::Value;
use ibex_vm::cap_table::CapSlot;
use ibex_vm::{HostPromise, HostRoot, RealmTemplate, RunOutcome, Vm, VmConfig, VmError};
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue};
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

const API_IBC: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/api.ibc"));

#[cfg(feature = "aot")]
unsafe extern "C" {
    static capra_api_aot_fns: ibex_vm::abi::IbexAotFn;
    static capra_api_aot_num_fns: usize;
    static capra_api_aot_ibc_hash: u64;
}

#[derive(Clone, Debug)]
pub struct VmPoolConfig {
    pub worker_count: usize,
    pub max_heap_bytes: usize,
    pub turn_fuel_budget: u64,
    pub request_timeout: Duration,
    /// Enable rotating worker drain + off-path major GC (`Vm::clear_weak_refs()`) so major GC
    /// runs while a worker has zero active requests instead of pausing live traffic.
    pub rotating_drain_gc: bool,
    /// Heap occupancy threshold (percent of `max_heap_bytes`) to start draining a worker.
    pub drain_heap_pct: usize,
    /// `bound_callbacks` count threshold to start draining a worker before mid-turn compaction.
    pub drain_cb_threshold: usize,
}

impl Default for VmPoolConfig {
    fn default() -> Self {
        let cores = thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .clamp(2, 8);
        Self {
            worker_count: cores,
            max_heap_bytes: 32 * 1024 * 1024,
            turn_fuel_budget: 50_000_000,
            request_timeout: Duration::from_secs(3),
            rotating_drain_gc: false,
            drain_heap_pct: 55,
            drain_cb_threshold: 16_384,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectSummaryRequest {
    pub slug: String,
    pub device_id: String,
    pub runtime_version: String,
    pub base_url: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvaluatedUpdate {
    pub id: String,
    pub channel: String,
    pub runtime_version: String,
    pub rollout_pct: i32,
    pub decision: String,
    pub bucket: i32,
    pub manifest_url: String,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectSummaryResponse {
    pub found: bool,
    pub slug: String,
    pub project: Option<ProjectRecord>,
    pub eligible_update_id: Option<String>,
    pub updates: Vec<EvaluatedUpdate>,
}

#[derive(Clone, Debug)]
pub struct GraphqlRawRequest {
    pub raw_body: String,
    pub viewer_user_id: Option<String>,
    pub base_url: String,
}

#[derive(Clone, Debug)]
pub struct ExecutionMetrics {
    pub exec_us: u64,
    pub fuel_spent: u64,
    pub template_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct Executed<T> {
    pub response: T,
    pub metrics: ExecutionMetrics,
}

#[derive(Debug)]
pub enum VmPoolError {
    Overloaded,
    Timeout,
    OutOfFuel,
    JsException(String),
    Internal(String),
}

impl std::fmt::Display for VmPoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Overloaded => write!(f, "vm worker queue full"),
            Self::Timeout => write!(f, "handler timed out"),
            Self::OutOfFuel => write!(f, "handler exceeded fuel budget"),
            Self::JsException(msg) => write!(f, "js exception: {msg}"),
            Self::Internal(msg) => write!(f, "internal vm error: {msg}"),
        }
    }
}

impl std::error::Error for VmPoolError {}

enum Job {
    ProjectSummary {
        req: ProjectSummaryRequest,
        reply: oneshot::Sender<Result<Executed<ProjectSummaryResponse>, VmPoolError>>,
    },
    GraphqlRaw {
        req: GraphqlRawRequest,
        reply: oneshot::Sender<Result<Executed<String>, VmPoolError>>,
    },
}

enum HostCompletionPayload {
    Project(Result<Option<ProjectRecord>, String>),
    Updates(Result<Vec<UpdateRecord>, String>),
    SqlRows(Result<Vec<JsonMap<String, JsonValue>>, String>),
    SqlCount(Result<usize, String>),
}

struct HostCompletion {
    op_id: u32,
    payload: HostCompletionPayload,
}

enum WorkerMsg {
    NewJob(Job),
    HostDone(HostCompletion),
}

enum ActiveReply {
    Summary(oneshot::Sender<Result<Executed<ProjectSummaryResponse>, VmPoolError>>),
    Graphql(oneshot::Sender<Result<Executed<String>, VmPoolError>>),
}

struct ActiveRequest {
    reply: ActiveReply,
    started: Instant,
    deadline: Instant,
    fuel_at_start: u64,
}

enum SettledPayload {
    Summary(Result<ProjectSummaryResponse, VmPoolError>),
    Graphql(Result<String, VmPoolError>),
}

#[derive(Serialize)]
struct RolloutEvalJs {
    decision: &'static str,
    bucket: i32,
}

struct WorkerSlot {
    tx: mpsc::Sender<WorkerMsg>,
    draining: Arc<AtomicBool>,
    telemetry: Arc<WorkerTelemetryAtomics>,
}

#[derive(Clone)]
pub struct VmPool {
    workers: Arc<Vec<WorkerSlot>>,
    next_worker: Arc<AtomicUsize>,
    template_bytes: usize,
    rotating_drain_gc: bool,
}

impl VmPool {
    pub fn start(
        config: VmPoolConfig,
        db: SqliteDb,
        tokio_handle: tokio::runtime::Handle,
    ) -> Result<Self, String> {
        let (template, set_imm_slot) = build_realm_template(config.max_heap_bytes)?;
        let template_bytes = template.template_bytes_len() + template.old_bytes_len();
        let template = Arc::new(template);
        let worker_count = config.worker_count.max(1);
        let max_concurrent_drains = if worker_count <= 1 {
            0
        } else {
            (worker_count / 4).max(1)
        };
        let draining_count = Arc::new(AtomicUsize::new(0));
        let mut workers = Vec::with_capacity(worker_count);

        for idx in 0..worker_count {
            let (tx, rx) = mpsc::channel::<WorkerMsg>();
            let tx_worker = tx.clone();
            let tmpl = Arc::clone(&template);
            let db_worker = db.clone();
            let rt = tokio_handle.clone();
            let cfg = config.clone();
            let draining = Arc::new(AtomicBool::new(false));
            let draining_w = Arc::clone(&draining);
            let draining_cnt_w = Arc::clone(&draining_count);
            let telemetry = Arc::new(WorkerTelemetryAtomics::default());
            let telemetry_w = Arc::clone(&telemetry);

            thread::Builder::new()
                .name(format!("capra-vm-{idx}"))
                .spawn(move || {
                    worker_loop(
                        tmpl,
                        set_imm_slot,
                        template_bytes,
                        cfg,
                        db_worker,
                        rt,
                        tx_worker,
                        rx,
                        draining_w,
                        draining_cnt_w,
                        max_concurrent_drains,
                        telemetry_w,
                    )
                })
                .map_err(|e| format!("failed to spawn vm worker {idx}: {e}"))?;

            workers.push(WorkerSlot {
                tx,
                draining,
                telemetry,
            });
        }

        Ok(Self {
            workers: Arc::new(workers),
            next_worker: Arc::new(AtomicUsize::new(0)),
            template_bytes,
            rotating_drain_gc: config.rotating_drain_gc,
        })
    }

    pub fn template_bytes(&self) -> usize {
        self.template_bytes
    }

    pub fn rotating_drain_gc(&self) -> bool {
        self.rotating_drain_gc
    }

    pub fn telemetry(&self) -> Vec<WorkerTelemetrySnapshot> {
        self.workers
            .iter()
            .enumerate()
            .map(|(i, w)| w.telemetry.snapshot(i, w.draining.load(Ordering::Relaxed)))
            .collect()
    }

    fn pick_worker(&self) -> usize {
        let n = self.workers.len();
        let start = self.next_worker.fetch_add(1, Ordering::Relaxed) % n;
        for offset in 0..n {
            let idx = (start + offset) % n;
            if !self.workers[idx].draining.load(Ordering::Acquire) {
                return idx;
            }
        }
        start
    }

    pub async fn project_summary(
        &self,
        req: ProjectSummaryRequest,
    ) -> Result<Executed<ProjectSummaryResponse>, VmPoolError> {
        let idx = self.pick_worker();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.workers[idx]
            .tx
            .send(WorkerMsg::NewJob(Job::ProjectSummary {
                req,
                reply: reply_tx,
            }))
            .map_err(|_| VmPoolError::Overloaded)?;

        reply_rx
            .await
            .map_err(|_| VmPoolError::Internal("vm worker exited".into()))?
    }

    pub async fn graphql_raw(
        &self,
        req: GraphqlRawRequest,
    ) -> Result<Executed<String>, VmPoolError> {
        let idx = self.pick_worker();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.workers[idx]
            .tx
            .send(WorkerMsg::NewJob(Job::GraphqlRaw {
                req,
                reply: reply_tx,
            }))
            .map_err(|_| VmPoolError::Overloaded)?;

        reply_rx
            .await
            .map_err(|_| VmPoolError::Internal("vm worker exited".into()))?
    }
}

fn build_realm_template(max_heap_bytes: usize) -> Result<(RealmTemplate, CapSlot), String> {
    let mut vm = Vm::new(VmConfig {
        max_heap_bytes,
        lockdown: false,
        ..Default::default()
    })
    .map_err(|e| format!("Vm::new failed: {e}"))?;

    ibex_web_core::install_subtle_crypto(&mut vm)
        .map_err(|e| format!("ibex_web_core::install_subtle_crypto failed: {e}"))?;

    let (set_imm_fn, set_imm_slot) = vm
        .mint_host_cap(
            "setImmediate",
            Box::new(|vm, _slot, _args| {
                Err(vm.make_type_error("setImmediate is unavailable during template capture"))
            }),
        )
        .map_err(|e| format!("mint setImmediate prelude cap: {e}"))?;
    vm.set_global("setImmediate", set_imm_fn)
        .map_err(|e| format!("set global setImmediate: {e}"))?;

    vm.lockdown_intrinsics();

    vm.load_module(API_IBC.to_vec())
        .map_err(|e| format!("loading api.ibc failed: {e}"))?;

    #[cfg(feature = "aot")]
    unsafe {
        let ptr = (&raw const capra_api_aot_fns) as *const Option<ibex_vm::abi::IbexAotFn>;
        let slice = core::slice::from_raw_parts(ptr, capra_api_aot_num_fns);
        vm.register_aot_functions(
            capra_api_aot_ibc_hash,
            ibex_vm::abi::IBEX_AOT_ABI_VERSION,
            slice,
        )
        .map_err(|e| format!("register_aot_functions failed: {e}"))?;
    }

    let exports = match vm
        .run_loaded_module_stepped()
        .map_err(|e| format!("running api.ibc failed: {e}"))?
    {
        RunOutcome::Completed(v) => v,
        RunOutcome::OutOfFuel => return Err("api.ibc module init exceeded fuel".into()),
    };

    let tmpl = vm
        .capture_realm_template_with_prelude_caps(exports, &[set_imm_slot])
        .map_err(|e| format!("capture_realm_template_with_prelude_caps failed: {e}"))?;

    Ok((tmpl, set_imm_slot))
}

struct WarmVmState {
    vm: Vm,
    dispatch_summary_root: HostRoot,
    dispatch_graphql_root: HostRoot,
    host_obj_root: HostRoot,
    immediates: Rc<RefCell<Vec<HostRoot>>>,
    pending_ops: Rc<RefCell<HashMap<u32, HostPromise>>>,
    next_op_id: Rc<RefCell<u32>>,
    settled_queue: Rc<RefCell<Vec<(u64, SettledPayload)>>>,
    request_kinds: Rc<RefCell<HashMap<u64, bool>>>, // true = Graphql, false = Summary
}

impl WarmVmState {
    fn init(
        template: &RealmTemplate,
        set_imm_slot: CapSlot,
        config: &VmPoolConfig,
        db: &SqliteDb,
        tokio_handle: &tokio::runtime::Handle,
        msg_tx: &mpsc::Sender<WorkerMsg>,
    ) -> Result<Self, String> {
        let mut vm = Vm::new(VmConfig {
            max_heap_bytes: config.max_heap_bytes,
            callback_gc_threshold: config.drain_cb_threshold.saturating_mul(2).max(16_384),
            lockdown: false,
            ..Default::default()
        })
        .map_err(|e| format!("worker Vm::new: {e}"))?;

        Self::init_into(
            &mut vm,
            template,
            set_imm_slot,
            db,
            tokio_handle,
            msg_tx,
        )
        .map(|parts| Self {
            vm,
            dispatch_summary_root: parts.0,
            dispatch_graphql_root: parts.1,
            host_obj_root: parts.2,
            immediates: parts.3,
            pending_ops: parts.4,
            next_op_id: parts.5,
            settled_queue: parts.6,
            request_kinds: parts.7,
        })
    }

    #[allow(clippy::type_complexity)]
    fn init_into(
        vm: &mut Vm,
        template: &RealmTemplate,
        set_imm_slot: CapSlot,
        db: &SqliteDb,
        tokio_handle: &tokio::runtime::Handle,
        msg_tx: &mpsc::Sender<WorkerMsg>,
    ) -> Result<
        (
            HostRoot,
            HostRoot,
            HostRoot,
            Rc<RefCell<Vec<HostRoot>>>,
            Rc<RefCell<HashMap<u32, HostPromise>>>,
            Rc<RefCell<u32>>,
            Rc<RefCell<Vec<(u64, SettledPayload)>>>,
            Rc<RefCell<HashMap<u64, bool>>>,
        ),
        String,
    > {
        let immediates: Rc<RefCell<Vec<HostRoot>>> = Rc::new(RefCell::new(Vec::new()));
        let imm_cb = Rc::clone(&immediates);

        let exports_val = vm
            .reset_from_template_with_caps(
                template,
                vec![(
                    set_imm_slot,
                    Box::new(move |vm, _slot, args| {
                        let cb = args.first().copied().unwrap_or(Value::UNDEFINED);
                        let root = vm.pin_host_root(cb, 0);
                        imm_cb.borrow_mut().push(root);
                        Ok(Value::UNDEFINED)
                    }),
                )],
            )
            .map_err(|e| format!("reset_from_template_with_caps: {e}"))?;

        let pending_ops: Rc<RefCell<HashMap<u32, HostPromise>>> =
            Rc::new(RefCell::new(HashMap::new()));
        let next_op_id = Rc::new(RefCell::new(1u32));
        let settled_queue: Rc<RefCell<Vec<(u64, SettledPayload)>>> =
            Rc::new(RefCell::new(Vec::new()));
        let request_kinds: Rc<RefCell<HashMap<u64, bool>>> = Rc::new(RefCell::new(HashMap::new()));

        let (dispatch_summary_root, dispatch_graphql_root, host_obj_root) = {
            let mut scope = vm.root_scope();
            let h_exports = scope.root(exports_val);

            let summary_fn = {
                let exp = scope.get(h_exports);
                get_plain_prop(scope.vm(), exp, "dispatchProjectSummary")
                    .map_err(|e| format!("missing dispatchProjectSummary: {e}"))?
            };
            let h_summary = scope.root(summary_fn);

            let graphql_fn = {
                let exp = scope.get(h_exports);
                get_plain_prop(scope.vm(), exp, "dispatchGraphqlRaw")
                    .map_err(|e| format!("missing dispatchGraphqlRaw: {e}"))?
            };
            let h_graphql = scope.root(graphql_fn);

            let host_obj = new_plain_object(scope.vm(), 12)
                .map_err(|e| format!("new_plain_object(host): {e}"))?;
            let h_host = scope.root(host_obj);

            install_worker_host_caps(
                &mut scope,
                h_host,
                &pending_ops,
                &next_op_id,
                &settled_queue,
                &request_kinds,
                db,
                tokio_handle,
                msg_tx,
            )?;

            let s_val = scope.get(h_summary);
            let g_val = scope.get(h_graphql);
            let h_val = scope.get(h_host);
            let r_s = scope.vm().pin_host_root(s_val, 0);
            let r_g = scope.vm().pin_host_root(g_val, 0);
            let r_h = scope.vm().pin_host_root(h_val, 0);
            (r_s, r_g, r_h)
        };

        Ok((
            dispatch_summary_root,
            dispatch_graphql_root,
            host_obj_root,
            immediates,
            pending_ops,
            next_op_id,
            settled_queue,
            request_kinds,
        ))
    }

    fn reset_from_template(
        &mut self,
        template: &RealmTemplate,
        set_imm_slot: CapSlot,
        db: &SqliteDb,
        tokio_handle: &tokio::runtime::Handle,
        msg_tx: &mpsc::Sender<WorkerMsg>,
    ) -> Result<(), String> {
        let parts = Self::init_into(
            &mut self.vm,
            template,
            set_imm_slot,
            db,
            tokio_handle,
            msg_tx,
        )?;
        self.dispatch_summary_root = parts.0;
        self.dispatch_graphql_root = parts.1;
        self.host_obj_root = parts.2;
        self.immediates = parts.3;
        self.pending_ops = parts.4;
        self.next_op_id = parts.5;
        self.settled_queue = parts.6;
        self.request_kinds = parts.7;
        Ok(())
    }
}

fn try_acquire_drain_permit(counter: &AtomicUsize, limit: usize) -> bool {
    if limit == 0 {
        return false;
    }
    let mut cur = counter.load(Ordering::Acquire);
    while cur < limit {
        match counter.compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => cur = actual,
        }
    }
    false
}

#[allow(clippy::too_many_arguments)]
fn worker_loop(
    template: Arc<RealmTemplate>,
    set_imm_slot: CapSlot,
    template_bytes: usize,
    config: VmPoolConfig,
    db: SqliteDb,
    tokio_handle: tokio::runtime::Handle,
    msg_tx: mpsc::Sender<WorkerMsg>,
    msg_rx: mpsc::Receiver<WorkerMsg>,
    draining_flag: Arc<AtomicBool>,
    draining_count: Arc<AtomicUsize>,
    max_concurrent_drains: usize,
    telemetry: Arc<WorkerTelemetryAtomics>,
) {
    let mut state = WarmVmState::init(
        &template,
        set_imm_slot,
        &config,
        &db,
        &tokio_handle,
        &msg_tx,
    )
    .expect("worker WarmVmState::init");
    telemetry.update_from_vm(&state.vm);

    let mut active: HashMap<u64, ActiveRequest> = HashMap::new();
    let mut next_req_id: u64 = 1;
    let mut is_draining = false;
    let drain_heap_bytes = (config.max_heap_bytes * config.drain_heap_pct.clamp(10, 90)) / 100;

    loop {
        let first_msg = if active.is_empty() {
            match msg_rx.recv() {
                Ok(m) => Some(m),
                Err(_) => break,
            }
        } else {
            let now = Instant::now();
            let min_deadline = active
                .values()
                .map(|r| r.deadline)
                .min()
                .unwrap_or(now);
            let wait = min_deadline.saturating_duration_since(now);
            match msg_rx.recv_timeout(wait) {
                Ok(m) => Some(m),
                Err(mpsc::RecvTimeoutError::Timeout) => None,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        };

        // Drain the waking message plus any already-queued arrivals/DB completions in one batch.
        let mut batch = Vec::new();
        if let Some(m) = first_msg {
            batch.push(m);
        }
        while let Ok(m) = msg_rx.try_recv() {
            batch.push(m);
        }

        let mut needs_recovery = false;
        let mut fault_msg: Option<String> = None;

        for msg in batch {
            match msg {
                WorkerMsg::NewJob(job) => {
                    let req_id = next_req_id;
                    next_req_id = next_req_id.wrapping_add(1).max(1);
                    if let Err(err) = start_job(&mut state, &config, &mut active, req_id, job)
                        && matches!(err, VmPoolError::Internal(_))
                        && state.vm.heap.is_poisoned()
                    {
                        fault_msg = Some(format!("start_job: {err}"));
                        needs_recovery = true;
                        break;
                    }
                }
                WorkerMsg::HostDone(comp) => {
                    let hp_opt = state.pending_ops.borrow_mut().remove(&comp.op_id);
                    if let Some(hp) = hp_opt
                        && let Err(err) = settle_host_completion(&mut state.vm, &hp, comp.payload)
                        && (state.vm.heap.is_poisoned() || matches!(err, VmPoolError::Internal(_)))
                    {
                        fault_msg = Some(format!("settle_host_completion: {err}"));
                        needs_recovery = true;
                        break;
                    }
                }
            }
        }

        if !needs_recovery
            && !active.is_empty()
            && let Err(err) = drive_quiescent_turn(&mut state, &config, active.len())
            && (state.vm.heap.is_poisoned()
                || matches!(
                    err,
                    VmPoolError::OutOfFuel | VmPoolError::Timeout | VmPoolError::Internal(_)
                ))
        {
            fault_msg = Some(format!("drive_quiescent_turn: {err}"));
            needs_recovery = true;
        }

        // Deliver every settled response immediately.
        let settled: Vec<(u64, SettledPayload)> = state.settled_queue.borrow_mut().drain(..).collect();
        for (req_id, payload) in settled {
            state.request_kinds.borrow_mut().remove(&req_id);
            let Some(act) = active.remove(&req_id) else {
                continue;
            };
            let metrics = ExecutionMetrics {
                exec_us: act.started.elapsed().as_micros() as u64,
                fuel_spent: state.vm.fuel_spent().saturating_sub(act.fuel_at_start),
                template_bytes,
            };
            match (act.reply, payload) {
                (ActiveReply::Summary(tx), SettledPayload::Summary(res)) => {
                    let _ = tx.send(res.map(|response| Executed { response, metrics }));
                }
                (ActiveReply::Graphql(tx), SettledPayload::Graphql(res)) => {
                    let _ = tx.send(res.map(|response| Executed { response, metrics }));
                }
                (ActiveReply::Summary(tx), _) => {
                    let _ = tx.send(Err(VmPoolError::Internal("mismatched reply kind".into())));
                }
                (ActiveReply::Graphql(tx), _) => {
                    let _ = tx.send(Err(VmPoolError::Internal("mismatched reply kind".into())));
                }
            }
        }

        // Expire any timed-out requests.
        let now = Instant::now();
        let expired_ids: Vec<u64> = active
            .iter()
            .filter(|(_, r)| now >= r.deadline)
            .map(|(&id, _)| id)
            .collect();
        for id in expired_ids {
            state.request_kinds.borrow_mut().remove(&id);
            if let Some(act) = active.remove(&id) {
                fail_active_reply(act.reply, VmPoolError::Timeout);
            }
        }

        // Sub-millisecond `RealmTemplate` fault recovery if heap poisoned or turn failed fatally.
        if needs_recovery {
            telemetry.recoveries.fetch_add(1, Ordering::Relaxed);
            if let Some(msg) = fault_msg {
                eprintln!(
                    "[capra] vm worker recovery ({msg}; poisoned={}, charged={}, cb={}, active={})",
                    state.vm.heap.is_poisoned(),
                    state.vm.heap.charged_bytes(),
                    state.vm.roots.bound_callbacks.len(),
                    active.len(),
                );
            }
            for (_, act) in active.drain() {
                fail_active_reply(act.reply, VmPoolError::Internal("vm recovered from fault".into()));
            }
            let _ = state.reset_from_template(
                &template,
                set_imm_slot,
                &db,
                &tokio_handle,
                &msg_tx,
            );
            if is_draining {
                draining_flag.store(false, Ordering::Release);
                draining_count.fetch_sub(1, Ordering::AcqRel);
                is_draining = false;
            }
        } else if config.rotating_drain_gc {
            let over_threshold = state.vm.heap.charged_bytes() >= drain_heap_bytes
                || state.vm.roots.bound_callbacks.len() >= config.drain_cb_threshold;

            if !is_draining
                && over_threshold
                && max_concurrent_drains > 0
                && try_acquire_drain_permit(&draining_count, max_concurrent_drains)
            {
                draining_flag.store(true, Ordering::Release);
                is_draining = true;
            }

            if active.is_empty() && (is_draining || (max_concurrent_drains == 0 && over_threshold))
            {
                let gc_t0 = Instant::now();
                let _ = state.vm.collect_major();
                telemetry.record_drain_gc(gc_t0.elapsed().as_micros() as u64);
                if is_draining {
                    draining_flag.store(false, Ordering::Release);
                    draining_count.fetch_sub(1, Ordering::AcqRel);
                    is_draining = false;
                }
            }
        } else if active.is_empty()
            && (state.vm.heap.charged_bytes() >= drain_heap_bytes
                || state.vm.roots.bound_callbacks.len() >= config.drain_cb_threshold)
        {
            // Free idle-gap cleanup: worker is already quiescent with 0 active requests.
            let gc_t0 = Instant::now();
            let _ = state.vm.collect_major();
            telemetry.record_drain_gc(gc_t0.elapsed().as_micros() as u64);
        }

        telemetry.update_from_vm(&state.vm);
    }

    if is_draining {
        draining_flag.store(false, Ordering::Release);
        draining_count.fetch_sub(1, Ordering::AcqRel);
    }
}

fn fail_active_reply(reply: ActiveReply, err: VmPoolError) {
    match reply {
        ActiveReply::Summary(tx) => {
            let _ = tx.send(Err(err));
        }
        ActiveReply::Graphql(tx) => {
            let _ = tx.send(Err(err));
        }
    }
}

fn start_job(
    state: &mut WarmVmState,
    config: &VmPoolConfig,
    active: &mut HashMap<u64, ActiveRequest>,
    req_id: u64,
    job: Job,
) -> Result<(), VmPoolError> {
    let started = Instant::now();
    let deadline = started + config.request_timeout;
    let fuel_at_start = state.vm.fuel_spent();
    state.vm.set_fuel_budget(config.turn_fuel_budget);
    state.vm.set_deadline(Some(Instant::now() + config.request_timeout));

    let host_val = state
        .vm
        .read_host_root(&state.host_obj_root)
        .ok_or_else(|| VmPoolError::Internal("missing pinned host_obj_root".into()))?;

    let call_res = match job {
        Job::ProjectSummary { req, reply } => {
            state.request_kinds.borrow_mut().insert(req_id, false);
            active.insert(
                req_id,
                ActiveRequest {
                    reply: ActiveReply::Summary(reply),
                    started,
                    deadline,
                    fuel_at_start,
                },
            );
            let dispatch_fn = state
                .vm
                .read_host_root(&state.dispatch_summary_root)
                .ok_or_else(|| VmPoolError::Internal("missing dispatchProjectSummary".into()))?;

            let mut scope = state.vm.root_scope();
            let h_fn = scope.root(dispatch_fn);
            let h_host = scope.root(host_val);
            let req_val = to_js(scope.vm(), &req)
                .map_err(|e| VmPoolError::Internal(format!("to_js(summary req): {e}")))?;
            let h_req = scope.root(req_val);
            let f = scope.get(h_fn);
            let a_req = scope.get(h_req);
            let a_host = scope.get(h_host);
            scope
                .vm()
                .call_value(f, Value::UNDEFINED, &[Value::from_f64(req_id as f64), a_req, a_host])
                .map_err(|exc| VmPoolError::JsException(scope.vm().format_value(exc)))
        }
        Job::GraphqlRaw { req, reply } => {
            state.request_kinds.borrow_mut().insert(req_id, true);
            active.insert(
                req_id,
                ActiveRequest {
                    reply: ActiveReply::Graphql(reply),
                    started,
                    deadline,
                    fuel_at_start,
                },
            );
            let dispatch_fn = state
                .vm
                .read_host_root(&state.dispatch_graphql_root)
                .ok_or_else(|| VmPoolError::Internal("missing dispatchGraphqlRaw".into()))?;

            let mut scope = state.vm.root_scope();
            let h_fn = scope.root(dispatch_fn);
            let h_host = scope.root(host_val);
            let raw_ptr = scope
                .vm()
                .alloc_str(&req.raw_body)
                .map_err(|_| VmPoolError::Internal("OOM allocating raw body".into()))?;
            let h_raw = scope.root(Value::from_string(raw_ptr));

            let viewer_val = match &req.viewer_user_id {
                Some(uid) => {
                    let p = scope
                        .vm()
                        .alloc_str(uid)
                        .map_err(|_| VmPoolError::Internal("OOM allocating viewer id".into()))?;
                    Value::from_string(p)
                }
                None => Value::NULL,
            };
            let h_viewer = scope.root(viewer_val);

            let base_ptr = scope
                .vm()
                .alloc_str(&req.base_url)
                .map_err(|_| VmPoolError::Internal("OOM allocating baseUrl".into()))?;
            let h_base = scope.root(Value::from_string(base_ptr));

            let f = scope.get(h_fn);
            let a_raw = scope.get(h_raw);
            let a_viewer = scope.get(h_viewer);
            let a_base = scope.get(h_base);
            let a_host = scope.get(h_host);
            scope
                .vm()
                .call_value(
                    f,
                    Value::UNDEFINED,
                    &[Value::from_f64(req_id as f64), a_raw, a_viewer, a_base, a_host],
                )
                .map_err(|exc| VmPoolError::JsException(scope.vm().format_value(exc)))
        }
    };

    state.vm.set_deadline(None);
    if let Err(err) = call_res {
        state.request_kinds.borrow_mut().remove(&req_id);
        if let Some(act) = active.remove(&req_id) {
            fail_active_reply(act.reply, err);
        }
    }
    Ok(())
}

fn drive_quiescent_turn(
    state: &mut WarmVmState,
    config: &VmPoolConfig,
    active_count: usize,
) -> Result<(), VmPoolError> {
    let turn_deadline = Instant::now() + config.request_timeout;
    let scaled_fuel = config
        .turn_fuel_budget
        .saturating_mul(active_count.max(1) as u64);
    state.vm.set_fuel_budget(scaled_fuel);
    state.vm.set_deadline(Some(turn_deadline));

    let res = (|| -> Result<(), VmPoolError> {
        loop {
            let remaining = state.vm.fuel_remaining();
            match state.vm.drain_microtasks_stepped_with_fuel(remaining) {
                Ok(RunOutcome::Completed(_)) => {}
                Ok(RunOutcome::OutOfFuel) => {
                    if Instant::now() >= turn_deadline {
                        return Err(VmPoolError::Timeout);
                    }
                    return Err(VmPoolError::OutOfFuel);
                }
                Err(e) => return Err(map_vm_err(e)),
            }

            if !state.immediates.borrow().is_empty() {
                let batch: Vec<HostRoot> = state.immediates.borrow_mut().drain(..).collect();
                for root in batch {
                    let cb_opt = state.vm.read_host_root(&root);
                    state.vm.unpin_host_root(root);
                    if let Some(cb) = cb_opt {
                        state
                            .vm
                            .call_value(cb, Value::UNDEFINED, &[])
                            .map_err(|exc| VmPoolError::JsException(state.vm.format_value(exc)))?;
                    }
                }
                continue;
            }
            return Ok(());
        }
    })();

    state.vm.set_deadline(None);
    res
}

fn settle_host_completion(
    vm: &mut Vm,
    hp: &HostPromise,
    payload: HostCompletionPayload,
) -> Result<(), VmPoolError> {
    match payload {
        HostCompletionPayload::Project(Ok(project)) => {
            let v = to_js(vm, &project)
                .map_err(|e| VmPoolError::Internal(format!("to_js(project): {e}")))?;
            vm.resolve_host_promise(hp, v).map_err(map_vm_err)
        }
        HostCompletionPayload::Updates(Ok(updates)) => {
            let v = to_js(vm, &updates)
                .map_err(|e| VmPoolError::Internal(format!("to_js(updates): {e}")))?;
            vm.resolve_host_promise(hp, v).map_err(map_vm_err)
        }
        HostCompletionPayload::SqlRows(Ok(rows)) => {
            let v = to_js(vm, &rows)
                .map_err(|e| VmPoolError::Internal(format!("to_js(sql rows): {e}")))?;
            vm.resolve_host_promise(hp, v).map_err(map_vm_err)
        }
        HostCompletionPayload::SqlCount(Ok(n)) => vm
            .resolve_host_promise(hp, Value::from_f64(n as f64))
            .map_err(map_vm_err),
        HostCompletionPayload::Project(Err(msg))
        | HostCompletionPayload::Updates(Err(msg))
        | HostCompletionPayload::SqlRows(Err(msg))
        | HostCompletionPayload::SqlCount(Err(msg)) => {
            let err = vm.make_type_error(&msg);
            vm.reject_host_promise(hp, err).map_err(map_vm_err)
        }
    }
}

fn next_op(id_ctr: &Rc<RefCell<u32>>) -> u32 {
    let mut id = id_ctr.borrow_mut();
    let cur = *id;
    *id = cur.wrapping_add(1).max(1);
    cur
}

#[allow(clippy::too_many_arguments)]
fn install_worker_host_caps(
    scope: &mut ibex_vm::RootScope<'_>,
    h_host: ibex_vm::Handle<'_>,
    pending: &Rc<RefCell<HashMap<u32, HostPromise>>>,
    next_op_id: &Rc<RefCell<u32>>,
    settled_queue: &Rc<RefCell<Vec<(u64, SettledPayload)>>>,
    request_kinds: &Rc<RefCell<HashMap<u64, bool>>>,
    db: &SqliteDb,
    tokio_handle: &tokio::runtime::Handle,
    msg_tx: &mpsc::Sender<WorkerMsg>,
) -> Result<(), String> {
    // 1. settle(reqId, ok, payload)
    {
        let sq = Rc::clone(settled_queue);
        let rk = Rc::clone(request_kinds);
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "settle",
                Box::new(move |vm, _slot, args| {
                    let req_id = args.first().and_then(|v| v.as_f64()).unwrap_or(0.0) as u64;
                    let ok = args.get(1).and_then(|v| v.as_bool()).unwrap_or(false);
                    let val = args.get(2).copied().unwrap_or(Value::UNDEFINED);
                    let is_graphql = rk.borrow().get(&req_id).copied().unwrap_or(false);

                    let payload = if !ok {
                        let msg = ibex_seam::views::as_str_cow(vm, val)
                            .map(|c| c.into_owned())
                            .unwrap_or_else(|| vm.format_value(val));
                        if is_graphql {
                            SettledPayload::Graphql(Err(VmPoolError::JsException(msg)))
                        } else {
                            SettledPayload::Summary(Err(VmPoolError::JsException(msg)))
                        }
                    } else if is_graphql {
                        let json = ibex_seam::views::as_str_cow(vm, val)
                            .map(|c| c.into_owned())
                            .ok_or_else(|| vm.make_type_error("expected string JSON result"))?;
                        SettledPayload::Graphql(Ok(json))
                    } else {
                        let parsed = from_js::<ProjectSummaryResponse>(vm, val)
                            .map_err(|e| VmPoolError::Internal(format!("from_js(summary): {e}")));
                        SettledPayload::Summary(parsed)
                    };
                    sq.borrow_mut().push((req_id, payload));
                    Ok(Value::UNDEFINED)
                }),
            )
            .map_err(|e| format!("mint settle: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "settle", cap_fn).map_err(|e| format!("set settle: {e}"))?;
    }

    // 2. evaluateRollout(...) -> direct certified `.ibx.ts` C11 kernel
    {
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "evaluateRollout",
                Box::new(move |vm, _slot, args| {
                    let device_id = args
                        .first()
                        .copied()
                        .and_then(|v| ibex_seam::views::as_str_cow(vm, v).map(|c| c.into_owned()))
                        .unwrap_or_default();
                    let runtime_ver = args
                        .get(1)
                        .copied()
                        .and_then(|v| ibex_seam::views::as_str_cow(vm, v).map(|c| c.into_owned()))
                        .unwrap_or_default();
                    let target_ver = args
                        .get(2)
                        .copied()
                        .and_then(|v| ibex_seam::views::as_str_cow(vm, v).map(|c| c.into_owned()))
                        .unwrap_or_default();
                    let rollout_pct = args.get(3).and_then(|v| v.as_f64()).unwrap_or(0.0) as i32;

                    match kernels::evaluate_rollout(&device_id, &runtime_ver, &target_ver, rollout_pct)
                    {
                        Ok((decision, bucket)) => to_js(
                            vm,
                            &RolloutEvalJs {
                                decision: decision.as_str(),
                                bucket,
                            },
                        )
                        .map_err(|e| vm.make_type_error(&format!("to_js(rollout): {e}"))),
                        Err(msg) => Err(vm.make_type_error(&msg)),
                    }
                }),
            )
            .map_err(|e| format!("mint evaluateRollout: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "evaluateRollout", cap_fn)
            .map_err(|e| format!("set evaluateRollout: {e}"))?;
    }

    // 3-4. REST summary SQLite lookups
    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = msg_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "dbGetProject",
                Box::new(move |vm, _slot, args| {
                    let slug = args
                        .first()
                        .copied()
                        .and_then(|v| ibex_seam::views::as_str_cow(vm, v).map(|c| c.into_owned()))
                        .unwrap_or_default();
                    let op_id = next_op(&id_ctr);
                    let (p_val, hp) = vm
                        .create_host_promise(op_id)
                        .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                    p_map.borrow_mut().insert(op_id, hp);
                    let tx_task = tx.clone();
                    let db_task = db.clone();
                    rt.spawn(async move {
                        let res = db_task.get_project_by_slug(slug).await;
                        let _ = tx_task.send(WorkerMsg::HostDone(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::Project(res),
                        }));
                    });
                    Ok(p_val)
                }),
            )
            .map_err(|e| format!("mint dbGetProject: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "dbGetProject", cap_fn)
            .map_err(|e| format!("set dbGetProject: {e}"))?;
    }

    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = msg_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "dbListUpdates",
                Box::new(move |vm, _slot, args| {
                    let slug = args
                        .first()
                        .copied()
                        .and_then(|v| ibex_seam::views::as_str_cow(vm, v).map(|c| c.into_owned()))
                        .unwrap_or_default();
                    let op_id = next_op(&id_ctr);
                    let (p_val, hp) = vm
                        .create_host_promise(op_id)
                        .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                    p_map.borrow_mut().insert(op_id, hp);
                    let tx_task = tx.clone();
                    let db_task = db.clone();
                    rt.spawn(async move {
                        let res = db_task.list_updates_by_slug(slug).await;
                        let _ = tx_task.send(WorkerMsg::HostDone(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::Updates(res),
                        }));
                    });
                    Ok(p_val)
                }),
            )
            .map_err(|e| format!("mint dbListUpdates: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "dbListUpdates", cap_fn)
            .map_err(|e| format!("set dbListUpdates: {e}"))?;
    }

    // 5-8. `@expo/entity` parameterized SQLite capabilities
    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = msg_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "sqlFetchManyWhere",
                Box::new(move |vm, _slot, args| {
                    let table: String =
                        from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("table arg: {e}")))?;
                    let columns: Vec<String> =
                        from_js(vm, args.get(1).copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("columns arg: {e}")))?;
                    let tuples: Vec<Vec<JsonValue>> =
                        from_js(vm, args.get(2).copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("tuples arg: {e}")))?;
                    let op_id = next_op(&id_ctr);
                    let (p_val, hp) = vm
                        .create_host_promise(op_id)
                        .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                    p_map.borrow_mut().insert(op_id, hp);
                    let tx_task = tx.clone();
                    let db_task = db.clone();
                    rt.spawn(async move {
                        let res = db_task.entity_fetch_many_where(table, columns, tuples).await;
                        let _ = tx_task.send(WorkerMsg::HostDone(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::SqlRows(res),
                        }));
                    });
                    Ok(p_val)
                }),
            )
            .map_err(|e| format!("mint sqlFetchManyWhere: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "sqlFetchManyWhere", cap_fn)
            .map_err(|e| format!("set sqlFetchManyWhere: {e}"))?;
    }

    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = msg_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "sqlInsert",
                Box::new(move |vm, _slot, args| {
                    let table: String =
                        from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("table arg: {e}")))?;
                    let row: JsonMap<String, JsonValue> =
                        from_js(vm, args.get(1).copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("row arg: {e}")))?;
                    let op_id = next_op(&id_ctr);
                    let (p_val, hp) = vm
                        .create_host_promise(op_id)
                        .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                    p_map.borrow_mut().insert(op_id, hp);
                    let tx_task = tx.clone();
                    let db_task = db.clone();
                    rt.spawn(async move {
                        let res = db_task.entity_insert(table, row).await;
                        let _ = tx_task.send(WorkerMsg::HostDone(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::SqlRows(res),
                        }));
                    });
                    Ok(p_val)
                }),
            )
            .map_err(|e| format!("mint sqlInsert: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "sqlInsert", cap_fn)
            .map_err(|e| format!("set sqlInsert: {e}"))?;
    }

    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = msg_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "sqlUpdate",
                Box::new(move |vm, _slot, args| {
                    let table: String =
                        from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("table arg: {e}")))?;
                    let id_col: String =
                        from_js(vm, args.get(1).copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("idCol arg: {e}")))?;
                    let id_val: JsonValue =
                        from_js(vm, args.get(2).copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("idVal arg: {e}")))?;
                    let patch: JsonMap<String, JsonValue> =
                        from_js(vm, args.get(3).copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("patch arg: {e}")))?;
                    let op_id = next_op(&id_ctr);
                    let (p_val, hp) = vm
                        .create_host_promise(op_id)
                        .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                    p_map.borrow_mut().insert(op_id, hp);
                    let tx_task = tx.clone();
                    let db_task = db.clone();
                    rt.spawn(async move {
                        let res = db_task.entity_update(table, id_col, id_val, patch).await;
                        let _ = tx_task.send(WorkerMsg::HostDone(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::SqlCount(res),
                        }));
                    });
                    Ok(p_val)
                }),
            )
            .map_err(|e| format!("mint sqlUpdate: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "sqlUpdate", cap_fn)
            .map_err(|e| format!("set sqlUpdate: {e}"))?;
    }

    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = msg_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "sqlDelete",
                Box::new(move |vm, _slot, args| {
                    let table: String =
                        from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("table arg: {e}")))?;
                    let id_col: String =
                        from_js(vm, args.get(1).copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("idCol arg: {e}")))?;
                    let id_val: JsonValue =
                        from_js(vm, args.get(2).copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("idVal arg: {e}")))?;
                    let op_id = next_op(&id_ctr);
                    let (p_val, hp) = vm
                        .create_host_promise(op_id)
                        .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                    p_map.borrow_mut().insert(op_id, hp);
                    let tx_task = tx.clone();
                    let db_task = db.clone();
                    rt.spawn(async move {
                        let res = db_task.entity_delete(table, id_col, id_val).await;
                        let _ = tx_task.send(WorkerMsg::HostDone(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::SqlCount(res),
                        }));
                    });
                    Ok(p_val)
                }),
            )
            .map_err(|e| format!("mint sqlDelete: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "sqlDelete", cap_fn)
            .map_err(|e| format!("set sqlDelete: {e}"))?;
    }

    // 9-11. Shared read-through entity cache capabilities
    {
        let db = db.clone();
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "cacheLoadMany",
                Box::new(move |vm, _slot, args| {
                    let keys: Vec<String> =
                        from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("cache keys: {e}")))?;
                    let results = db.cache_load_many(&keys);
                    to_js(vm, &results).map_err(|e| vm.make_type_error(&format!("to_js cache: {e}")))
                }),
            )
            .map_err(|e| format!("mint cacheLoadMany: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "cacheLoadMany", cap_fn)
            .map_err(|e| format!("set cacheLoadMany: {e}"))?;
    }

    {
        let db = db.clone();
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "cacheSetMany",
                Box::new(move |vm, _slot, args| {
                    let entries: Vec<(String, Option<JsonValue>)> =
                        from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("cache entries: {e}")))?;
                    db.cache_set_many(entries);
                    Ok(Value::UNDEFINED)
                }),
            )
            .map_err(|e| format!("mint cacheSetMany: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "cacheSetMany", cap_fn)
            .map_err(|e| format!("set cacheSetMany: {e}"))?;
    }

    {
        let db = db.clone();
        let (cap_fn, _) = scope
            .vm()
            .mint_host_cap(
                "cacheInvalidateMany",
                Box::new(move |vm, _slot, args| {
                    let keys: Vec<String> =
                        from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
                            .map_err(|e| vm.make_type_error(&format!("cache invalidate: {e}")))?;
                    db.cache_invalidate_many(&keys);
                    Ok(Value::UNDEFINED)
                }),
            )
            .map_err(|e| format!("mint cacheInvalidateMany: {e}"))?;
        let host = scope.get(h_host);
        set_plain_prop(scope.vm(), host, "cacheInvalidateMany", cap_fn)
            .map_err(|e| format!("set cacheInvalidateMany: {e}"))?;
    }

    Ok(())
}

fn map_vm_err(err: VmError) -> VmPoolError {
    match err {
        VmError::BudgetExceeded => VmPoolError::OutOfFuel,
        VmError::Thrown(msg) => VmPoolError::JsException(msg),
        other => VmPoolError::Internal(other.to_string()),
    }
}
