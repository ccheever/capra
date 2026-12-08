//! Capra: Rust (`axum` + `tokio` + `rusqlite`) API & GraphQL server embedding:
//! 1. Certified `.ibx.ts` native C11 kernels (`src/kernels.rs`, zero JS VM, zero GC), and
//! 2. A Tokio-bridged pool of warm multiplexed `ibex-vm` workers (`src/vm_pool.rs`) running
//!    async TypeScript REST and `graphql-js` + `@expo/entity` handlers compiled ahead of time.

pub mod db;
pub mod kernels;
pub mod vm_pool;
pub mod vm_telemetry;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use db::SqliteDb;
use serde::Deserialize;
use vm_pool::{GraphqlRawRequest, ProjectSummaryRequest, VmPool, VmPoolConfig, VmPoolError};

#[derive(Clone)]
pub struct AppState {
    pub db: SqliteDb,
    pub vm_pool: VmPool,
}

impl AppState {
    pub fn new(config: VmPoolConfig, tokio_handle: tokio::runtime::Handle) -> Result<Self, String> {
        let db = SqliteDb::in_memory_seeded()?;
        Self::with_db(db, config, tokio_handle)
    }

    pub fn with_db(
        db: SqliteDb,
        config: VmPoolConfig,
        tokio_handle: tokio::runtime::Handle,
    ) -> Result<Self, String> {
        let vm_pool = VmPool::start(config, db.clone(), tokio_handle)?;
        Ok(Self { db, vm_pool })
    }
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/_debug/vm", get(debug_vm_telemetry))
        .route("/v1/rollout/evaluate", post(post_rollout_evaluate))
        .route("/v1/projects/{slug}/summary", get(get_project_summary))
        .route("/graphql", post(post_graphql))
        .with_state(state)
}

async fn healthz() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"ok":true,"engine":"capra"}"#,
    )
}

async fn debug_vm_telemetry(State(state): State<AppState>) -> impl IntoResponse {
    let workers = state.vm_pool.telemetry();
    let total_minor_gc: u64 = workers.iter().map(|w| w.minor_gc_count).sum();
    let total_major_gc: u64 = workers.iter().map(|w| w.major_gc_count).sum();
    let total_drain_gc: u64 = workers.iter().map(|w| w.drain_gc_count).sum();
    let total_in_flight_major_gc: u64 = workers.iter().map(|w| w.in_flight_major_gc_count).sum();
    let max_drain_gc_us: u64 = workers.iter().map(|w| w.drain_gc_max_us).max().unwrap_or(0);
    let max_major_gc_us: u64 = workers.iter().map(|w| w.major_gc_max_us).max().unwrap_or(0);
    Json(serde_json::json!({
        "rotatingDrainGc": state.vm_pool.rotating_drain_gc(),
        "templateBytes": state.vm_pool.template_bytes(),
        "workerCount": workers.len(),
        "totalMinorGc": total_minor_gc,
        "totalMajorGc": total_major_gc,
        "totalDrainGc": total_drain_gc,
        "totalInFlightMajorGc": total_in_flight_major_gc,
        "maxDrainGcUs": max_drain_gc_us,
        "maxMajorGcUs": max_major_gc_us,
        "sqliteSelects": state.db.select_count(),
        "cacheHits": state.db.cache_hits(),
        "workers": workers,
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RolloutEvaluateBody {
    device_id: String,
    runtime_version: String,
    target_runtime: String,
    rollout_pct: i32,
}

/// Zero-VM, zero-GC hot path calling straight into `kernels/rollout.ibx.ts` C11.
async fn post_rollout_evaluate(Json(body): Json<RolloutEvaluateBody>) -> Response {
    match kernels::evaluate_rollout_json(
        &body.device_id,
        &body.runtime_version,
        &body.target_runtime,
        body.rollout_pct,
    ) {
        Ok(json_bytes) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, HeaderValue::from_static("application/json")),
                (
                    header::HeaderName::from_static("x-capra-tier"),
                    HeaderValue::from_static("ibx-c11-native"),
                ),
            ],
            json_bytes,
        )
            .into_response(),
        Err(msg) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": msg })),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SummaryQuery {
    device_id: Option<String>,
    runtime_version: Option<String>,
}

/// Async TypeScript REST handler backed by SQLite + `.ibx.ts` rollout kernel.
async fn get_project_summary(
    State(state): State<AppState>,
    Path(slug): Path<String>,
    Query(query): Query<SummaryQuery>,
) -> Response {
    let req = ProjectSummaryRequest {
        slug,
        device_id: query.device_id.unwrap_or_else(|| "device-anonymous".into()),
        runtime_version: query.runtime_version.unwrap_or_else(|| "53.0.0".into()),
        base_url: "https://u.expo.dev".into(),
    };

    match state.vm_pool.project_summary(req).await {
        Ok(exec) => {
            let status = if exec.response.found {
                StatusCode::OK
            } else {
                StatusCode::NOT_FOUND
            };
            let mut resp = (status, Json(exec.response)).into_response();
            attach_vm_headers(resp.headers_mut(), "ibex-vm-async", &exec.metrics);
            resp
        }
        Err(err) => vm_error_response(err),
    }
}

/// Real `graphql-js` + `@expo/entity` running on warm multiplexed `ibex-vm` workers.
///
/// Passes raw JSON directly into `ibex3`'s SIMD Rust-native `JSON.parse`/`JSON.stringify`
/// (zero `serde_json::Value` double-marshaling), caches parsed/validated GraphQL documents
/// in a bounded LRU, and multiplexes concurrent slow-I/O requests per worker thread.
async fn post_graphql(
    State(state): State<AppState>,
    headers: HeaderMap,
    raw_body: String,
) -> Response {
    let viewer_user_id = headers
        .get("x-capra-user-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let req = GraphqlRawRequest {
        raw_body,
        viewer_user_id,
        base_url: "https://u.expo.dev".into(),
    };

    match state.vm_pool.graphql_raw(req).await {
        Ok(exec) => {
            let mut resp = (
                StatusCode::OK,
                [(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))],
                exec.response,
            )
                .into_response();
            attach_vm_headers(resp.headers_mut(), "ibex-vm-graphql-entity", &exec.metrics);
            resp
        }
        Err(err) => vm_error_response(err),
    }
}

fn attach_vm_headers(
    headers: &mut HeaderMap,
    tier: &'static str,
    metrics: &vm_pool::ExecutionMetrics,
) {
    headers.insert("x-capra-tier", HeaderValue::from_static(tier));
    if let Ok(v) = HeaderValue::from_str(&metrics.exec_us.to_string()) {
        headers.insert("x-capra-vm-exec-us", v);
    }
    if let Ok(v) = HeaderValue::from_str(&metrics.fuel_spent.to_string()) {
        headers.insert("x-capra-vm-fuel", v);
    }
    if let Ok(v) = HeaderValue::from_str(&metrics.template_bytes.to_string()) {
        headers.insert("x-capra-template-bytes", v);
    }
}

fn vm_error_response(err: VmPoolError) -> Response {
    let status = match err {
        VmPoolError::Overloaded => StatusCode::SERVICE_UNAVAILABLE,
        VmPoolError::Timeout => StatusCode::GATEWAY_TIMEOUT,
        VmPoolError::OutOfFuel => StatusCode::TOO_MANY_REQUESTS,
        VmPoolError::JsException(_) | VmPoolError::Internal(_) => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    (status, Json(serde_json::json!({ "error": err.to_string() }))).into_response()
}
