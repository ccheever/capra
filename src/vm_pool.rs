//! Tokio-bridged pool of dedicated `ibex-vm` worker threads running both REST and
//! GraphQL + `@expo/entity` async TypeScript handlers.
//!
//! Architecture highlights:
//! - One locked-down `RealmTemplate` captures `ibex-web-core` (`URL`, `TextEncoder`,
//!   `crypto.randomUUID`), the bundled `@expo/entity` + `graphql-js` runtime, and the
//!   pre-constructed `GraphQLSchema` ONCE at startup, with a single declared `setImmediate`
//!   prelude capability rebound per request for `DataLoader` turn-boundary batching.
//! - Every SQLite and cache capability is minted per request onto `ctx` (zero ambient
//!   authority), executes asynchronously on Tokio via `HostPromise`, and is unconditionally
//!   revoked when the request completes.

use crate::db::{ProjectRecord, SqliteDb, UpdateRecord};
use crate::kernels;
use ibex_seam::serde_bridge::{from_js, to_js};
use ibex_seam::{get_plain_prop, new_plain_object, set_plain_prop};
use ibex_value::Value;
use ibex_vm::cap_table::CapSlot;
use ibex_vm::promise::{alloc_promise, is_promise, perform_promise_then};
use ibex_vm::{HostPromise, HostRoot, RealmTemplate, RunOutcome, Vm, VmConfig, VmError};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue};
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
            max_heap_bytes: 32 * 1024 * 1024,
            fuel_budget: 20_000_000,
            request_timeout: Duration::from_secs(3),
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

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GraphqlRequestPayload {
    pub query: String,
    pub operation_name: Option<String>,
    pub variables: Option<JsonMap<String, JsonValue>>,
    pub viewer_user_id: Option<String>,
    pub base_url: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GraphqlErrorEntry {
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<Vec<JsonValue>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GraphqlResponsePayload {
    pub data: JsonValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub errors: Option<Vec<GraphqlErrorEntry>>,
}

#[derive(Clone, Debug)]
pub struct ExecutionMetrics {
    pub reset_us: u64,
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
    Graphql {
        req: GraphqlRequestPayload,
        reply: oneshot::Sender<Result<Executed<GraphqlResponsePayload>, VmPoolError>>,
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

#[derive(Serialize)]
struct RolloutEvalJs {
    decision: &'static str,
    bucket: i32,
}

#[derive(Clone)]
pub struct VmPool {
    workers: Arc<Vec<mpsc::SyncSender<Job>>>,
    next_worker: Arc<AtomicUsize>,
    template_bytes: usize,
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
        let mut workers = Vec::with_capacity(worker_count);

        for idx in 0..worker_count {
            let (tx, rx) = mpsc::sync_channel::<Job>(128);
            let tmpl = Arc::clone(&template);
            let db_worker = db.clone();
            let rt = tokio_handle.clone();
            let cfg = config.clone();

            thread::Builder::new()
                .name(format!("capra-vm-{idx}"))
                .spawn(move || {
                    worker_loop(tmpl, set_imm_slot, template_bytes, cfg, db_worker, rt, rx)
                })
                .map_err(|e| format!("failed to spawn vm worker {idx}: {e}"))?;

            workers.push(tx);
        }

        Ok(Self {
            workers: Arc::new(workers),
            next_worker: Arc::new(AtomicUsize::new(0)),
            template_bytes,
        })
    }

    pub fn template_bytes(&self) -> usize {
        self.template_bytes
    }

    pub async fn project_summary(
        &self,
        req: ProjectSummaryRequest,
    ) -> Result<Executed<ProjectSummaryResponse>, VmPoolError> {
        let idx = self.next_worker.fetch_add(1, Ordering::Relaxed) % self.workers.len();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.workers[idx]
            .try_send(Job::ProjectSummary {
                req,
                reply: reply_tx,
            })
            .map_err(|_| VmPoolError::Overloaded)?;

        reply_rx
            .await
            .map_err(|_| VmPoolError::Internal("vm worker exited".into()))?
    }

    pub async fn graphql(
        &self,
        req: GraphqlRequestPayload,
    ) -> Result<Executed<GraphqlResponsePayload>, VmPoolError> {
        let idx = self.next_worker.fetch_add(1, Ordering::Relaxed) % self.workers.len();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.workers[idx]
            .try_send(Job::Graphql {
                req,
                reply: reply_tx,
            })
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

    // Prelude capability for `DataLoader`'s turn-boundary batch scheduling (`setImmediate`).
    // Declared in `capture_realm_template_with_prelude_caps` and rebound on every request reset.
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

    let exports = vm
        .run_module(API_IBC.to_vec())
        .map_err(|e| format!("loading api.ibc failed: {e}"))?;

    let tmpl = vm
        .capture_realm_template_with_prelude_caps(exports, &[set_imm_slot])
        .map_err(|e| format!("capture_realm_template_with_prelude_caps failed: {e}"))?;

    Ok((tmpl, set_imm_slot))
}

fn worker_loop(
    template: Arc<RealmTemplate>,
    set_imm_slot: CapSlot,
    template_bytes: usize,
    config: VmPoolConfig,
    db: SqliteDb,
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
        match job {
            Job::ProjectSummary { req, reply } => {
                let res = execute_handler(
                    &mut vm,
                    &template,
                    set_imm_slot,
                    template_bytes,
                    &config,
                    "handleProjectSummary",
                    &req,
                    |scope, ctx_handle, minted, pending, next_op_id, done_tx| {
                        install_summary_caps(
                            scope,
                            ctx_handle,
                            minted,
                            pending,
                            next_op_id,
                            done_tx,
                            &db,
                            &tokio_handle,
                        )
                    },
                );
                let _ = reply.send(res);
            }
            Job::Graphql { req, reply } => {
                let res = execute_handler(
                    &mut vm,
                    &template,
                    set_imm_slot,
                    template_bytes,
                    &config,
                    "handleGraphql",
                    &req,
                    |scope, ctx_handle, minted, pending, next_op_id, done_tx| {
                        install_graphql_caps(
                            scope,
                            ctx_handle,
                            minted,
                            pending,
                            next_op_id,
                            done_tx,
                            &db,
                            &tokio_handle,
                        )
                    },
                );
                let _ = reply.send(res);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_handler<Req, Resp, F>(
    vm: &mut Vm,
    template: &RealmTemplate,
    set_imm_slot: CapSlot,
    template_bytes: usize,
    config: &VmPoolConfig,
    export_name: &str,
    req: &Req,
    install_caps: F,
) -> Result<Executed<Resp>, VmPoolError>
where
    Req: Serialize,
    Resp: DeserializeOwned + 'static,
    F: FnOnce(
        &mut ibex_vm::RootScope<'_>,
        ibex_vm::Handle<'_>,
        &mut Vec<CapSlot>,
        &Rc<RefCell<HashMap<u32, HostPromise>>>,
        &Rc<RefCell<u32>>,
        &mpsc::Sender<HostCompletion>,
    ) -> Result<(), VmPoolError>,
{
    let immediates: Rc<RefCell<Vec<HostRoot>>> = Rc::new(RefCell::new(Vec::new()));
    let imm_for_cb = Rc::clone(&immediates);

    let t_reset = Instant::now();
    let exports_val = vm
        .reset_from_template_with_caps(
            template,
            vec![(
                set_imm_slot,
                Box::new(move |vm, _slot, args| {
                    let cb = args.first().copied().unwrap_or(Value::UNDEFINED);
                    let root = vm.pin_host_root(cb, 0);
                    imm_for_cb.borrow_mut().push(root);
                    Ok(Value::UNDEFINED)
                }),
            )],
        )
        .map_err(|e| VmPoolError::Internal(format!("reset_from_template_with_caps failed: {e}")))?;
    let reset_us = t_reset.elapsed().as_micros() as u64;

    let t_exec = Instant::now();
    let deadline = Instant::now() + config.request_timeout;
    vm.set_fuel_budget(config.fuel_budget);
    vm.set_deadline(Some(deadline));

    let pending: Rc<RefCell<HashMap<u32, HostPromise>>> = Rc::new(RefCell::new(HashMap::new()));
    let next_op_id = Rc::new(RefCell::new(1u32));
    let (done_tx, done_rx) = mpsc::channel::<HostCompletion>();
    let mut minted_slots: Vec<CapSlot> = Vec::with_capacity(12);

    let outcome = run_scoped_turn::<Req, Resp, F>(
        vm,
        exports_val,
        export_name,
        req,
        deadline,
        &immediates,
        &pending,
        &next_op_id,
        &done_tx,
        &done_rx,
        &mut minted_slots,
        install_caps,
    );

    // Unconditionally clean up pinned immediate roots & revoke every per-request capability.
    for root in immediates.borrow_mut().drain(..) {
        vm.unpin_host_root(root);
    }
    for slot in minted_slots {
        vm.revoke_cap(slot);
    }
    vm.set_deadline(None);

    let response = outcome?;
    Ok(Executed {
        response,
        metrics: ExecutionMetrics {
            reset_us,
            exec_us: t_exec.elapsed().as_micros() as u64,
            fuel_spent: vm.fuel_spent(),
            template_bytes,
        },
    })
}

#[allow(clippy::too_many_arguments)]
fn run_scoped_turn<Req, Resp, F>(
    vm: &mut Vm,
    exports_val: Value,
    export_name: &str,
    req: &Req,
    deadline: Instant,
    immediates: &Rc<RefCell<Vec<HostRoot>>>,
    pending: &Rc<RefCell<HashMap<u32, HostPromise>>>,
    next_op_id: &Rc<RefCell<u32>>,
    done_tx: &mpsc::Sender<HostCompletion>,
    done_rx: &mpsc::Receiver<HostCompletion>,
    minted_slots: &mut Vec<CapSlot>,
    install_caps: F,
) -> Result<Resp, VmPoolError>
where
    Req: Serialize,
    Resp: DeserializeOwned + 'static,
    F: FnOnce(
        &mut ibex_vm::RootScope<'_>,
        ibex_vm::Handle<'_>,
        &mut Vec<CapSlot>,
        &Rc<RefCell<HashMap<u32, HostPromise>>>,
        &Rc<RefCell<u32>>,
        &mpsc::Sender<HostCompletion>,
    ) -> Result<(), VmPoolError>,
{
    let settled: Rc<RefCell<Option<Result<Resp, VmPoolError>>>> = Rc::new(RefCell::new(None));

    {
        let mut scope = vm.root_scope();
        let h_exports = scope.root(exports_val);

        let handler_fn = {
            let exp = scope.get(h_exports);
            get_plain_prop(scope.vm(), exp, export_name)
                .map_err(|e| VmPoolError::Internal(format!("missing export `{export_name}`: {e}")))?
        };
        let h_handler = scope.root(handler_fn);

        let req_val = to_js(scope.vm(), req)
            .map_err(|e| VmPoolError::Internal(format!("to_js(req): {e}")))?;
        let h_req = scope.root(req_val);

        let ctx_val = new_plain_object(scope.vm(), 10)
            .map_err(|e| VmPoolError::Internal(format!("new_plain_object: {e}")))?;
        let h_ctx = scope.root(ctx_val);

        install_caps(
            &mut scope,
            h_ctx,
            minted_slots,
            pending,
            next_op_id,
            done_tx,
        )?;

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
                        let parsed = from_js::<Resp>(vm, val)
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
            let parsed = from_js::<Resp>(scope.vm(), ret_val)
                .map_err(|e| VmPoolError::Internal(format!("from_js(response): {e}")))?;
            *settled.borrow_mut() = Some(Ok(parsed));
        }
    }

    // Async turn loop: microtasks -> setImmediate (DataLoader batching) -> Tokio completions.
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

        // Fire all queued `setImmediate` callbacks (DataLoader batch ticks) after the current
        // microtask queue empties so concurrent `.load(...)` calls coalesce into one SQL batch.
        if !immediates.borrow().is_empty() {
            let batch: Vec<HostRoot> = immediates.borrow_mut().drain(..).collect();
            for root in batch {
                let cb_opt = vm.read_host_root(&root);
                vm.unpin_host_root(root);
                if let Some(cb) = cb_opt {
                    vm.call_value(cb, Value::UNDEFINED, &[])
                        .map_err(|exc| VmPoolError::JsException(vm.format_value(exc)))?;
                }
            }
            continue;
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

        let mut ready = vec![first];
        while let Ok(more) = done_rx.try_recv() {
            ready.push(more);
        }

        for comp in ready {
            let Some(hp) = pending.borrow_mut().remove(&comp.op_id) else {
                continue;
            };
            settle_host_completion(vm, &hp, comp.payload)?;
        }
    }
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
    *id += 1;
    cur
}

fn install_evaluate_rollout_cap(
    scope: &mut ibex_vm::RootScope<'_>,
    h_ctx: ibex_vm::Handle<'_>,
    minted_slots: &mut Vec<CapSlot>,
) -> Result<(), VmPoolError> {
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
        .map_err(map_vm_err)?;
    minted_slots.push(slot);
    let ctx = scope.get(h_ctx);
    set_plain_prop(scope.vm(), ctx, "evaluateRollout", cap_fn)
        .map_err(|e| VmPoolError::Internal(format!("set evaluateRollout: {e}")))
}

#[allow(clippy::too_many_arguments)]
fn install_summary_caps(
    scope: &mut ibex_vm::RootScope<'_>,
    h_ctx: ibex_vm::Handle<'_>,
    minted_slots: &mut Vec<CapSlot>,
    pending: &Rc<RefCell<HashMap<u32, HostPromise>>>,
    next_op_id: &Rc<RefCell<u32>>,
    done_tx: &mpsc::Sender<HostCompletion>,
    db: &SqliteDb,
    tokio_handle: &tokio::runtime::Handle,
) -> Result<(), VmPoolError> {
    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = done_tx.clone();
        let db = db.clone();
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
                    let op_id = next_op(&id_ctr);
                    let (p_val, hp) = vm
                        .create_host_promise(op_id)
                        .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                    p_map.borrow_mut().insert(op_id, hp);
                    let tx_task = tx.clone();
                    let db_task = db.clone();
                    rt.spawn(async move {
                        let res = db_task.get_project_by_slug(slug).await;
                        let _ = tx_task.send(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::Project(res),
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

    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = done_tx.clone();
        let db = db.clone();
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
                    let op_id = next_op(&id_ctr);
                    let (p_val, hp) = vm
                        .create_host_promise(op_id)
                        .map_err(|_| vm.make_type_error("OOM creating HostPromise"))?;
                    p_map.borrow_mut().insert(op_id, hp);
                    let tx_task = tx.clone();
                    let db_task = db.clone();
                    rt.spawn(async move {
                        let res = db_task.list_updates_by_slug(slug).await;
                        let _ = tx_task.send(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::Updates(res),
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

    install_evaluate_rollout_cap(scope, h_ctx, minted_slots)
}

#[allow(clippy::too_many_arguments)]
fn install_graphql_caps(
    scope: &mut ibex_vm::RootScope<'_>,
    h_ctx: ibex_vm::Handle<'_>,
    minted_slots: &mut Vec<CapSlot>,
    pending: &Rc<RefCell<HashMap<u32, HostPromise>>>,
    next_op_id: &Rc<RefCell<u32>>,
    done_tx: &mpsc::Sender<HostCompletion>,
    db: &SqliteDb,
    tokio_handle: &tokio::runtime::Handle,
) -> Result<(), VmPoolError> {
    // 1. sqlFetchManyWhere(table, columns, tuples) -> Promise<row[]>
    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = done_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, slot) = scope
            .vm()
            .mint_host_cap(
                "sqlFetchManyWhere",
                Box::new(move |vm, _slot, args| {
                    let table: String = from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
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
                        let _ = tx_task.send(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::SqlRows(res),
                        });
                    });
                    Ok(p_val)
                }),
            )
            .map_err(map_vm_err)?;
        minted_slots.push(slot);
        let ctx = scope.get(h_ctx);
        set_plain_prop(scope.vm(), ctx, "sqlFetchManyWhere", cap_fn)
            .map_err(|e| VmPoolError::Internal(format!("set sqlFetchManyWhere: {e}")))?;
    }

    // 2. sqlInsert(table, row) -> Promise<row[]>
    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = done_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, slot) = scope
            .vm()
            .mint_host_cap(
                "sqlInsert",
                Box::new(move |vm, _slot, args| {
                    let table: String = from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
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
                        let _ = tx_task.send(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::SqlRows(res),
                        });
                    });
                    Ok(p_val)
                }),
            )
            .map_err(map_vm_err)?;
        minted_slots.push(slot);
        let ctx = scope.get(h_ctx);
        set_plain_prop(scope.vm(), ctx, "sqlInsert", cap_fn)
            .map_err(|e| VmPoolError::Internal(format!("set sqlInsert: {e}")))?;
    }

    // 3. sqlUpdate(table, idCol, idVal, patch) -> Promise<number>
    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = done_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, slot) = scope
            .vm()
            .mint_host_cap(
                "sqlUpdate",
                Box::new(move |vm, _slot, args| {
                    let table: String = from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
                        .map_err(|e| vm.make_type_error(&format!("table arg: {e}")))?;
                    let id_col: String = from_js(vm, args.get(1).copied().unwrap_or(Value::UNDEFINED))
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
                        let _ = tx_task.send(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::SqlCount(res),
                        });
                    });
                    Ok(p_val)
                }),
            )
            .map_err(map_vm_err)?;
        minted_slots.push(slot);
        let ctx = scope.get(h_ctx);
        set_plain_prop(scope.vm(), ctx, "sqlUpdate", cap_fn)
            .map_err(|e| VmPoolError::Internal(format!("set sqlUpdate: {e}")))?;
    }

    // 4. sqlDelete(table, idCol, idVal) -> Promise<number>
    {
        let p_map = Rc::clone(pending);
        let id_ctr = Rc::clone(next_op_id);
        let tx = done_tx.clone();
        let db = db.clone();
        let rt = tokio_handle.clone();
        let (cap_fn, slot) = scope
            .vm()
            .mint_host_cap(
                "sqlDelete",
                Box::new(move |vm, _slot, args| {
                    let table: String = from_js(vm, args.first().copied().unwrap_or(Value::UNDEFINED))
                        .map_err(|e| vm.make_type_error(&format!("table arg: {e}")))?;
                    let id_col: String = from_js(vm, args.get(1).copied().unwrap_or(Value::UNDEFINED))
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
                        let _ = tx_task.send(HostCompletion {
                            op_id,
                            payload: HostCompletionPayload::SqlCount(res),
                        });
                    });
                    Ok(p_val)
                }),
            )
            .map_err(map_vm_err)?;
        minted_slots.push(slot);
        let ctx = scope.get(h_ctx);
        set_plain_prop(scope.vm(), ctx, "sqlDelete", cap_fn)
            .map_err(|e| VmPoolError::Internal(format!("set sqlDelete: {e}")))?;
    }

    // 5-7. Shared read-through entity cache capabilities (Redis stand-in).
    {
        let db = db.clone();
        let (cap_fn, slot) = scope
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
            .map_err(map_vm_err)?;
        minted_slots.push(slot);
        let ctx = scope.get(h_ctx);
        set_plain_prop(scope.vm(), ctx, "cacheLoadMany", cap_fn)
            .map_err(|e| VmPoolError::Internal(format!("set cacheLoadMany: {e}")))?;
    }

    {
        let db = db.clone();
        let (cap_fn, slot) = scope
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
            .map_err(map_vm_err)?;
        minted_slots.push(slot);
        let ctx = scope.get(h_ctx);
        set_plain_prop(scope.vm(), ctx, "cacheSetMany", cap_fn)
            .map_err(|e| VmPoolError::Internal(format!("set cacheSetMany: {e}")))?;
    }

    {
        let db = db.clone();
        let (cap_fn, slot) = scope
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
            .map_err(map_vm_err)?;
        minted_slots.push(slot);
        let ctx = scope.get(h_ctx);
        set_plain_prop(scope.vm(), ctx, "cacheInvalidateMany", cap_fn)
            .map_err(|e| VmPoolError::Internal(format!("set cacheInvalidateMany: {e}")))?;
    }

    install_evaluate_rollout_cap(scope, h_ctx, minted_slots)
}

fn map_vm_err(err: VmError) -> VmPoolError {
    match err {
        VmError::BudgetExceeded => VmPoolError::OutOfFuel,
        VmError::Thrown(msg) => VmPoolError::JsException(msg),
        other => VmPoolError::Internal(other.to_string()),
    }
}
