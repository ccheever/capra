//! Capra: Rust (`axum` + `tokio`) API server embedding:
//! 1. Certified `.ibx.ts` native C11 kernels (`src/kernels.rs`, zero JS VM, zero GC), and
//! 2. A Tokio-bridged `ibex-vm` worker pool (`src/vm_pool.rs`) running async TypeScript
//!    handlers compiled ahead-of-time to `.ibc`.

pub mod kernels;
pub mod store;
pub mod vm_pool;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use store::Store;
use vm_pool::{ProjectSummaryRequest, VmPool, VmPoolConfig, VmPoolError};

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub vm_pool: VmPool,
}

impl AppState {
    pub fn new(config: VmPoolConfig, tokio_handle: tokio::runtime::Handle) -> Result<Self, String> {
        let store = Store::seeded();
        let vm_pool = VmPool::start(config, store.clone(), tokio_handle)?;
        Ok(Self { store, vm_pool })
    }
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/rollout/evaluate", post(post_rollout_evaluate))
        .route("/v1/projects/{slug}/summary", get(get_project_summary))
        .with_state(state)
}

async fn healthz() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"ok":true,"engine":"capra"}"#,
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RolloutEvaluateBody {
    device_id: String,
    runtime_version: String,
    target_runtime: String,
    rollout_pct: i32,
}

/// Zero-VM, zero-GC hot path: Rust deserializes the small request and calls straight into
/// the certified `kernels/rollout.ibx.ts` C11 kernel, which writes JSON directly into a
/// stack buffer without touching `serde_json` or `ibex-vm`.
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

/// Async TypeScript handler path: dispatches to the pooled `ibex-vm` worker, which resets
/// from a locked-down `RealmTemplate`, executes `handlers/api.ts` (`.ibc`) with concurrent
/// `Promise.all` `HostPromise` calls into Tokio + the `.ibx.ts` rollout kernel, and revokes
/// all per-request capabilities before returning.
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
            let headers = resp.headers_mut();
            headers.insert("x-capra-tier", HeaderValue::from_static("ibex-vm-async"));
            if let Ok(v) = HeaderValue::from_str(&exec.metrics.reset_us.to_string()) {
                headers.insert("x-capra-vm-reset-us", v);
            }
            if let Ok(v) = HeaderValue::from_str(&exec.metrics.fuel_spent.to_string()) {
                headers.insert("x-capra-vm-fuel", v);
            }
            resp
        }
        Err(err) => {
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
    }
}
