//! Tokio-bridged pool of dedicated `ibex-vm` worker threads.
//!
//! Each worker owns a single-threaded `Vm` shell reset in-place (~20–35 µs zero-`mmap`)
//! from a locked-down `RealmTemplate` pre-warmed with `handlers/api.ibc` and `ibex-web-core`.
//!
//! Inside a request:
//! - Every host power (`dbGetProject`, `dbListUpdates`, `evaluateRollout`) is minted as a
//!   per-request `CapTable` capability on `ctx` (zero ambient globals) and unconditionally
//!   revoked when the request finishes.
//! - Async host calls create real `HostPromise`s, spawn Tokio tasks on the runtime handle,
//!   and settle them back on the VM thread as completions arrive — enabling `Promise.all`
//!   concurrent I/O fan-out with fuel and wall-clock deadline containment.

use crate::kernels;
use crate::store::{ProjectRecord, Store, UpdateRecord};
use ibex_seam::serde_bridge::{from_js, to_js};
use ibex_seam::{get_plain_prop, new_plain_object, set_plain_prop};
use ibex_value::Value;
use ibex_vm::cap_table::CapSlot;
use ibex_vm::promise::{alloc_promise, is_promise, perform_promise_then};
use ibex_vm::{HostPromise, RealmTemplate, RunOutcome, Vm, VmConfig, VmError};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

const API_IBC: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/api.ibc"));

#[derive(Clone, Debug)]
pub struct VmPoolConfig {
    pub worker_count: usize,
    pub max_heap_bytes: usize,
    pub fuel_budget: u64,
    pub request_timeout: Duration,
}

impl Default for VmPoolConfig {
    fn default() -> Self {
        Self {
            worker_count: 4,
            max_heap_bytes: 16 * 1024 * 1024,
            fuel_budget: 2_000_000,
            request_timeout: Duration::from_secs(2),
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
pub struct ExecutionMetrics {
    pub reset_us: u64,
    pub exec_us: u64,
    pub fuel_spent: u64,
}

#[derive(Clone, Debug)]
pub struct SummaryExecution {
    pub response: ProjectSummaryResponse,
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

struct Job {
    req: ProjectSummaryRequest,
    reply: oneshot::Sender<Result<SummaryExecution, VmPoolError>>,
}

enum HostCompletionPayload {
    Project(Option<ProjectRecord>),
    Updates(Vec<UpdateRecord>),
}

struct HostCompletion {
    op_id: u32,
    payload: HostCompletionPayload,
}

#[derive(Serialize)]
struct RolloutEvalJs {
    decision: &'static str,
    bucket: i32,
}

#[derive(Clone)]
pub struct VmPool {
    workers: Arc<Vec<mpsc::SyncSender<Job>>>,
    next_worker: Arc<AtomicUsize>,
}

impl VmPool {
    /// Build one locked-down `RealmTemplate` with `ibex-web-core` + `handlers/api.ibc`
    /// and spawn dedicated OS worker threads bridged to the current Tokio runtime.
    pub fn start(
        config: VmPoolConfig,
        store: Store,
        tokio_handle: tokio::runtime::Handle,
    ) -> Result<Self, String> {
        let template = Arc::new(build_realm_template(config.max_heap_bytes)?);
        let worker_count = config.worker_count.max(1);
        let mut workers = Vec::with_capacity(worker_count);

        for idx in 0..worker_count {
            let (tx, rx) = mpsc::sync_channel::<Job>(128);
            let tmpl = Arc::clone(&template);
            let st = store.clone();
            let rt = tokio_handle.clone();
            let cfg = config.clone();

            thread::Builder::new()
                .name(format!("capra-vm-{idx}"))
                .spawn(move || worker_loop(tmpl, cfg, st, rt, rx))
                .map_err(|e| format!("failed to spawn vm worker {idx}: {e}"))?;

            workers.push(tx);
        }

        Ok(Self {
            workers: Arc::new(workers),
            next_worker: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub async fn project_summary(
        &self,
        req: ProjectSummaryRequest,
    ) -> Result<SummaryExecution, VmPoolError> {
        let idx = self.next_worker.fetch_add(1, Ordering::Relaxed) % self.workers.len();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.workers[idx]
            .try_send(Job {
                req,
                reply: reply_tx,
            })
            .map_err(|_| VmPoolError::Overloaded)?;

        reply_rx
            .await
            .map_err(|_| VmPoolError::Internal("vm worker exited".into()))?
    }
}

fn build_realm_template(max_heap_bytes: usize) -> Result<RealmTemplate, String> {
    let mut vm = Vm::new(VmConfig {
        max_heap_bytes,
        lockdown: false,
        ..Default::default()
    })
    .map_err(|e| format!("Vm::new failed: {e}"))?;

    ibex_web_core::install(&mut vm).map_err(|e| format!("ibex_web_core::install failed: {e}"))?;
    vm.lockdown_intrinsics();

    let exports = vm
        .run_module(API_IBC.to_vec())
        .map_err(|e| format!("loading api.ibc failed: {e}"))?;

    vm.capture_realm_template_with_root(exports)
        .map_err(|e| format!("capture_realm_template_with_root failed: {e}"))
}

fn worker_loop(
    template: Arc<RealmTemplate>,
    config: VmPoolConfig,
    store: Store,
    tokio_handle: tokio::runtime::Handle,
    rx: mpsc::Receiver<Job>,
) {
    let mut vm = Vm::new(VmConfig {
        max_heap_bytes: config.max_heap_bytes,
        lockdown: false,
        ..Default::default()
    })
    .expect("worker Vm::new");

    while let Ok(job) = rx.recv() {
        let res = execute_project_summary(&mut vm, &template, &config, &store, &tokio_handle, job.req);
        let _ = job.reply.send(res);
    }
}

fn execute_project_summary(
    vm: &mut Vm,
    template: &RealmTemplate,
    config: &VmPoolConfig,
    store: &Store,
    tokio_handle: &tokio::runtime::Handle,
    req: ProjectSummaryRequest,
) -> Result<SummaryExecution, VmPoolError> {
    let t_reset = Instant::now();
    let exports_val = vm
        .reset_from_template_with_root(template)
        .map_err(|e| VmPoolError::Internal(format!("reset_from_template failed: {e}")))?;
    let reset_us = t_reset.elapsed().as_micros() as u64;

    let t_exec = Instant::now();
    let deadline = Instant::now() + config.request_timeout;
    vm.set_fuel_budget(config.fuel_budget);
    vm.set_deadline(Some(deadline));

    let pending: Rc<RefCell<HashMap<u32, HostPromise>>> = Rc::new(RefCell::new(HashMap::new()));
    let next_op_id = Rc::new(RefCell::new(1u32));
    let (done_tx, done_rx) = mpsc::channel::<HostCompletion>();
    let mut minted_slots: Vec<CapSlot> = Vec::with_capacity(5);

    let outcome = run_scoped_turn(
        vm,
        exports_val,
        req,
        store,
        tokio_handle,
        deadline,
        &pending,
        &next_op_id,
        &done_tx,
        &done_rx,
        &mut minted_slots,
    );

    // Unconditionally revoke every capability minted for this request (even if stashed).
    for slot in minted_slots {
        vm.revoke_cap(slot);
    }
    vm.set_deadline(None);

    let response = outcome?;
    Ok(SummaryExecution {
        response,
        metrics: ExecutionMetrics {
            reset_us,
            exec_us: t_exec.elapsed().as_micros() as u64,
            fuel_spent: vm.fuel_spent(),
        },
    })
}

#[allow(clippy::too_many_arguments)]
fn run_scoped_turn(
    vm: &mut Vm,
    exports_val: Value,
    req: ProjectSummaryRequest,
    store: &Store,
    tokio_handle: &tokio::runtime::Handle,
    deadline: Instant,
    pending: &Rc<RefCell<HashMap<u32, HostPromise>>>,
    next_op_id: &Rc<RefCell<u32>>,
    done_tx: &mpsc::Sender<HostCompletion>,
    done_rx: &mpsc::Receiver<HostCompletion>,
    minted_slots: &mut Vec<CapSlot>,
) -> Result<ProjectSummaryResponse, VmPoolError> {
    let settled: Rc<RefCell<Option<Result<ProjectSummaryResponse, VmPoolError>>>> =
        Rc::new(RefCell::new(None));

    // Mint per-request capabilities and invoke `exports.handleProjectSummary(req, ctx)`
    // under a `RootScope` so no GC-managed `Value` is ever held unrooted across allocations.
    {
        let mut scope = vm.root_scope();
        let h_exports = scope.root(exports_val);

        let handler_fn = {
            let exp = scope.get(h_exports);
            get_plain_prop(scope.vm(), exp, "handleProjectSummary")
                .map_err(|e| VmPoolError::Internal(format!("missing export `handleProjectSummary`: {e}")))?
        };
        let h_handler = scope.root(handler_fn);

        let req_val = to_js(scope.vm(), &req)
            .map_err(|e| VmPoolError::Internal(format!("to_js(req): {e}")))?;
        let h_req = scope.root(req_val);

        let ctx_val = new_plain_object(scope.vm(), 4)
            .map_err(|e| VmPoolError::Internal(format!("new_plain_object: {e}")))?;
        let h_ctx = scope.root(ctx_val);

        // 1. dbGetProject(slug) -> HostPromise<ProjectRecord | null>
        {
            let p_map = Rc::clone(pending);
            let id_ctr = Rc::clone(next_op_id);
            let tx = done_tx.clone();
            let st = store.clone();
            let rt = tokio_handle.clone();
            let (cap_fn, slot) = scope
                .vm()
                .mint_host_cap(
                    "dbGetProject",
                    Box::new(move |vm, _slot, args| {
                        let slug = args
                            .first()
                            .copied()
                            .and_then(|v| ibex_seam::views::as_str_cow(vm, v).map(|c| c.into_owned()))
                            .unwrap_or_default();
                        let op_id = {
                            let mut id = id_ctr.borrow_mut();
                            let cur = *id;
                            *id += 1;
                            cur
                        };
                        let (p_val, hp) = vm
                            .create_host_promise(op_id)
                            .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                        p_map.borrow_mut().insert(op_id, hp);
                        let tx_task = tx.clone();
                        let st_task = st.clone();
                        rt.spawn(async move {
                            let project = st_task.get_project(&slug).await;
                            let _ = tx_task.send(HostCompletion {
                                op_id,
                                payload: HostCompletionPayload::Project(project),
                            });
                        });
                        Ok(p_val)
                    }),
                )
                .map_err(map_vm_err)?;
            minted_slots.push(slot);
            let ctx = scope.get(h_ctx);
            set_plain_prop(scope.vm(), ctx, "dbGetProject", cap_fn)
                .map_err(|e| VmPoolError::Internal(format!("set dbGetProject: {e}")))?;
        }

        // 2. dbListUpdates(slug) -> HostPromise<UpdateRecord[]>
        {
            let p_map = Rc::clone(pending);
            let id_ctr = Rc::clone(next_op_id);
            let tx = done_tx.clone();
            let st = store.clone();
            let rt = tokio_handle.clone();
            let (cap_fn, slot) = scope
                .vm()
                .mint_host_cap(
                    "dbListUpdates",
                    Box::new(move |vm, _slot, args| {
                        let slug = args
                            .first()
                            .copied()
                            .and_then(|v| ibex_seam::views::as_str_cow(vm, v).map(|c| c.into_owned()))
                            .unwrap_or_default();
                        let op_id = {
                            let mut id = id_ctr.borrow_mut();
                            let cur = *id;
                            *id += 1;
                            cur
                        };
                        let (p_val, hp) = vm
                            .create_host_promise(op_id)
                            .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                        p_map.borrow_mut().insert(op_id, hp);
                        let tx_task = tx.clone();
                        let st_task = st.clone();
                        rt.spawn(async move {
                            let updates = st_task.list_updates(&slug).await;
                            let _ = tx_task.send(HostCompletion {
                                op_id,
                                payload: HostCompletionPayload::Updates(updates),
                            });
                        });
                        Ok(p_val)
                    }),
                )
                .map_err(map_vm_err)?;
            minted_slots.push(slot);
            let ctx = scope.get(h_ctx);
            set_plain_prop(scope.vm(), ctx, "dbListUpdates", cap_fn)
                .map_err(|e| VmPoolError::Internal(format!("set dbListUpdates: {e}")))?;
        }

        // 3. evaluateRollout(...) -> synchronous call directly into our certified `.ibx.ts` C11 kernel!
        {
            let (cap_fn, slot) = scope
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
                        let rollout_pct =
                            args.get(3).and_then(|v| v.as_f64()).unwrap_or(0.0) as i32;

                        match kernels::evaluate_rollout(
                            &device_id,
                            &runtime_ver,
                            &target_ver,
                            rollout_pct,
                        ) {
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
                .map_err(map_vm_err)?;
            minted_slots.push(slot);
            let ctx = scope.get(h_ctx);
            set_plain_prop(scope.vm(), ctx, "evaluateRollout", cap_fn)
                .map_err(|e| VmPoolError::Internal(format!("set evaluateRollout: {e}")))?;
        }

        // Invoke `handleProjectSummary(req, ctx)`.
        let callee = scope.get(h_handler);
        let arg_req = scope.get(h_req);
        let arg_ctx = scope.get(h_ctx);
        let ret = scope
            .vm()
            .call_value(callee, Value::UNDEFINED, &[arg_req, arg_ctx])
            .map_err(|exc| VmPoolError::JsException(scope.vm().format_value(exc)))?;
        let h_ret = scope.root(ret);

        let ret_val = scope.get(h_ret);
        if is_promise(scope.vm(), ret_val) {
            let settled_ok = Rc::clone(&settled);
            let (on_ok, ok_slot) = scope
                .vm()
                .mint_host_cap(
                    "__capra_on_fulfill",
                    Box::new(move |vm, _slot, args| {
                        let val = args.first().copied().unwrap_or(Value::UNDEFINED);
                        let parsed = from_js::<ProjectSummaryResponse>(vm, val)
                            .map_err(|e| VmPoolError::Internal(format!("from_js(response): {e}")));
                        *settled_ok.borrow_mut() = Some(parsed);
                        Ok(Value::UNDEFINED)
                    }),
                )
                .map_err(map_vm_err)?;
            minted_slots.push(ok_slot);
            let h_ok = scope.root(on_ok);

            let settled_err = Rc::clone(&settled);
            let (on_err, err_slot) = scope
                .vm()
                .mint_host_cap(
                    "__capra_on_reject",
                    Box::new(move |vm, _slot, args| {
                        let err = args.first().copied().unwrap_or(Value::UNDEFINED);
                        let msg = vm.format_value(err);
                        *settled_err.borrow_mut() = Some(Err(VmPoolError::JsException(msg)));
                        Ok(Value::UNDEFINED)
                    }),
                )
                .map_err(map_vm_err)?;
            minted_slots.push(err_slot);
            let h_err = scope.root(on_err);

            let child = alloc_promise(scope.vm())
                .map_err(|_| VmPoolError::Internal("OOM allocating child promise".into()))?;
            let promise_ptr = scope
                .get(h_ret)
                .as_ptr()
                .ok_or_else(|| VmPoolError::Internal("expected Promise pointer".into()))?;
            let ok_fn = scope.get(h_ok);
            let err_fn = scope.get(h_err);
            perform_promise_then(scope.vm(), promise_ptr, ok_fn, err_fn, child)
                .map_err(|_| VmPoolError::Internal("OOM attaching promise reaction".into()))?;
        } else {
            let ret_val = scope.get(h_ret);
            let parsed = from_js::<ProjectSummaryResponse>(scope.vm(), ret_val)
                .map_err(|e| VmPoolError::Internal(format!("from_js(response): {e}")))?;
            *settled.borrow_mut() = Some(Ok(parsed));
        }
    }

    // Async turn loop: drain microtasks, await Tokio completions, settle HostPromises.
    loop {
        let remaining_fuel = vm.fuel_remaining();
        match vm.drain_microtasks_stepped_with_fuel(remaining_fuel) {
            Ok(RunOutcome::Completed(_)) => {}
            Ok(RunOutcome::OutOfFuel) => {
                if Instant::now() >= deadline {
                    return Err(VmPoolError::Timeout);
                }
                return Err(VmPoolError::OutOfFuel);
            }
            Err(e) => return Err(map_vm_err(e)),
        }

        if let Some(result) = settled.borrow_mut().take() {
            return result;
        }

        if pending.borrow().is_empty() {
            return Err(VmPoolError::Internal(
                "handler Promise remained unsettled with no pending host operations".into(),
            ));
        }

        let now = Instant::now();
        if now >= deadline {
            return Err(VmPoolError::Timeout);
        }
        let wait = deadline.saturating_duration_since(now);
        let first = done_rx
            .recv_timeout(wait)
            .map_err(|_| VmPoolError::Timeout)?;

        // Batch-drain any other completions already ready before re-entering the VM.
        let mut ready = vec![first];
        while let Ok(more) = done_rx.try_recv() {
            ready.push(more);
        }

        for comp in ready {
            let Some(hp) = pending.borrow_mut().remove(&comp.op_id) else {
                continue;
            };
            let js_val = match comp.payload {
                HostCompletionPayload::Project(project) => to_js(vm, &project)
                    .map_err(|e| VmPoolError::Internal(format!("to_js(project): {e}")))?,
                HostCompletionPayload::Updates(updates) => to_js(vm, &updates)
                    .map_err(|e| VmPoolError::Internal(format!("to_js(updates): {e}")))?,
            };
            vm.resolve_host_promise(&hp, js_val).map_err(map_vm_err)?;
        }
    }
}

fn map_vm_err(err: VmError) -> VmPoolError {
    match err {
        VmError::BudgetExceeded => VmPoolError::OutOfFuel,
        VmError::Thrown(msg) => VmPoolError::JsException(msg),
        other => VmPoolError::Internal(other.to_string()),
    }
}
