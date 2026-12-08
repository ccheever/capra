//! Pure Rust baseline (`axum` + `async-graphql` + `rusqlite` + `DataLoader`) implementing the
//! exact same schema, seed rows, privacy rules, read-through entity cache, rollout FNV-1a math,
//! and `CAPRA_DB_DELAY_MS` / `CAPRA_DISABLE_CACHE` knobs as Capra.

use async_graphql::dataloader::{DataLoader, Loader};
use async_graphql::{Context, EmptySubscription, ID, Object, Request as GqlRequest, Schema, SimpleObject};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rusqlite::{Connection, params_from_iter};
use serde::Deserialize;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

const ALICE_USER_ID: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
const BOB_USER_ID: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
const EXPO_GO_ID: &str = "11111111-1111-4111-8111-111111111111";
const EXACT3_SHOP_ID: &str = "22222222-2222-4222-8222-222222222222";
const SECRET_ID: &str = "33333333-3333-4333-8333-333333333333";

#[derive(Clone, Debug)]
struct ProjectRow {
    id: String,
    slug: String,
    owner_id: String,
    name: String,
    plan: String,
    is_public: bool,
}

#[derive(Clone, Debug)]
struct UpdateRow {
    id: String,
    project_id: String,
    channel: String,
    runtime_version: String,
    rollout_pct: i32,
    message: String,
}

#[derive(Clone)]
struct PureDb {
    conn: Arc<Mutex<Connection>>,
    project_by_slug_cache: Arc<RwLock<HashMap<String, Option<ProjectRow>>>>,
    project_by_id_cache: Arc<RwLock<HashMap<String, Option<ProjectRow>>>>,
    cache_enabled: bool,
    delay: Duration,
}

impl PureDb {
    fn in_memory_seeded(delay: Duration, cache_enabled: bool) -> Result<Self, String> {
        let conn = Connection::open_in_memory().map_err(|e| e.to_string())?;
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
            CREATE TABLE projects (
                id TEXT PRIMARY KEY NOT NULL,
                slug TEXT NOT NULL UNIQUE,
                owner_id TEXT NOT NULL,
                name TEXT NOT NULL,
                plan TEXT NOT NULL,
                is_public INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE updates (
                id TEXT PRIMARY KEY NOT NULL,
                project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
                channel TEXT NOT NULL,
                runtime_version TEXT NOT NULL,
                rollout_pct INTEGER NOT NULL,
                message TEXT NOT NULL
            );
            CREATE INDEX idx_updates_project_id ON updates(project_id);",
        )
        .map_err(|e| e.to_string())?;

        for row in [
            (EXPO_GO_ID, "expo-go", ALICE_USER_ID, "Expo Go", "enterprise", 1i64),
            (EXACT3_SHOP_ID, "exact3-shop", ALICE_USER_ID, "Exact3 Shop", "pro", 1i64),
            (SECRET_ID, "secret-internal", BOB_USER_ID, "Secret Internal", "enterprise", 0i64),
        ] {
            conn.execute(
                "INSERT INTO projects (id, slug, owner_id, name, plan, is_public) VALUES (?1,?2,?3,?4,?5,?6)",
                row,
            )
            .map_err(|e| e.to_string())?;
        }
        for row in [
            ("44444444-4444-4444-8444-444444444441", EXPO_GO_ID, "production", "54.0.0", 25i64, "SDK 54 canary rollout"),
            ("44444444-4444-4444-8444-444444444442", EXPO_GO_ID, "production", "53.0.0", 50i64, "50% staged rollout for SDK 53"),
            ("44444444-4444-4444-8444-444444444443", EXPO_GO_ID, "production", "53.0.0", 100i64, "100% stable SDK 53 release"),
            ("55555555-5555-4555-8555-555555555551", EXACT3_SHOP_ID, "production", "1.2.0", 100i64, "Initial Exact3 Shop launch"),
            ("66666666-6666-4666-8666-666666666661", SECRET_ID, "internal", "55.0.0", 100i64, "Confidential internal build"),
        ] {
            conn.execute(
                "INSERT INTO updates (id, project_id, channel, runtime_version, rollout_pct, message) VALUES (?1,?2,?3,?4,?5,?6)",
                row,
            )
            .map_err(|e| e.to_string())?;
        }

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            project_by_slug_cache: Arc::new(RwLock::new(HashMap::new())),
            project_by_id_cache: Arc::new(RwLock::new(HashMap::new())),
            cache_enabled,
            delay,
        })
    }

    async fn fetch_projects_by_slugs(&self, slugs: &[String]) -> Result<HashMap<String, ProjectRow>, String> {
        let mut out = HashMap::with_capacity(slugs.len());
        let mut missing = Vec::new();
        if self.cache_enabled {
            let guard = self.project_by_slug_cache.read().map_err(|_| "lock".to_owned())?;
            for s in slugs {
                match guard.get(s) {
                    Some(Some(p)) => {
                        out.insert(s.clone(), p.clone());
                    }
                    Some(None) => {}
                    None => missing.push(s.clone()),
                }
            }
        } else {
            missing.extend(slugs.iter().cloned());
        }
        if missing.is_empty() {
            return Ok(out);
        }
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let db = self.clone();
        let miss_clone = missing.clone();
        let rows = tokio::task::spawn_blocking(move || -> Result<Vec<ProjectRow>, String> {
            let ph = vec!["?"; miss_clone.len()].join(", ");
            let sql = format!(
                "SELECT id, slug, owner_id, name, plan, is_public FROM projects WHERE slug IN ({ph}) ORDER BY rowid ASC"
            );
            let conn = db.conn.lock().map_err(|_| "lock".to_owned())?;
            let mut stmt = conn.prepare_cached(&sql).map_err(|e| e.to_string())?;
            let mapped = stmt
                .query_map(params_from_iter(miss_clone.iter()), |r| {
                    Ok(ProjectRow {
                        id: r.get(0)?,
                        slug: r.get(1)?,
                        owner_id: r.get(2)?,
                        name: r.get(3)?,
                        plan: r.get(4)?,
                        is_public: r.get::<_, i64>(5)? != 0,
                    })
                })
                .map_err(|e| e.to_string())?;
            let mut v = Vec::new();
            for row in mapped {
                v.push(row.map_err(|e| e.to_string())?);
            }
            Ok(v)
        })
        .await
        .map_err(|e| e.to_string())??;

        let mut found_slugs = HashMap::new();
        for p in rows {
            found_slugs.insert(p.slug.clone(), p.clone());
            out.insert(p.slug.clone(), p);
        }
        if self.cache_enabled
            && let Ok(mut guard) = self.project_by_slug_cache.write()
        {
            for s in missing {
                guard.insert(s.clone(), found_slugs.get(&s).cloned());
            }
        }
        Ok(out)
    }

    async fn fetch_projects_by_ids(&self, ids: &[String]) -> Result<HashMap<String, ProjectRow>, String> {
        let mut out = HashMap::with_capacity(ids.len());
        let mut missing = Vec::new();
        if self.cache_enabled {
            let guard = self.project_by_id_cache.read().map_err(|_| "lock".to_owned())?;
            for id in ids {
                match guard.get(id) {
                    Some(Some(p)) => {
                        out.insert(id.clone(), p.clone());
                    }
                    Some(None) => {}
                    None => missing.push(id.clone()),
                }
            }
        } else {
            missing.extend(ids.iter().cloned());
        }
        if missing.is_empty() {
            return Ok(out);
        }
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let db = self.clone();
        let miss_clone = missing.clone();
        let rows = tokio::task::spawn_blocking(move || -> Result<Vec<ProjectRow>, String> {
            let ph = vec!["?"; miss_clone.len()].join(", ");
            let sql = format!(
                "SELECT id, slug, owner_id, name, plan, is_public FROM projects WHERE id IN ({ph}) ORDER BY rowid ASC"
            );
            let conn = db.conn.lock().map_err(|_| "lock".to_owned())?;
            let mut stmt = conn.prepare_cached(&sql).map_err(|e| e.to_string())?;
            let mapped = stmt
                .query_map(params_from_iter(miss_clone.iter()), |r| {
                    Ok(ProjectRow {
                        id: r.get(0)?,
                        slug: r.get(1)?,
                        owner_id: r.get(2)?,
                        name: r.get(3)?,
                        plan: r.get(4)?,
                        is_public: r.get::<_, i64>(5)? != 0,
                    })
                })
                .map_err(|e| e.to_string())?;
            let mut v = Vec::new();
            for row in mapped {
                v.push(row.map_err(|e| e.to_string())?);
            }
            Ok(v)
        })
        .await
        .map_err(|e| e.to_string())??;

        let mut found_ids = HashMap::new();
        for p in rows {
            found_ids.insert(p.id.clone(), p.clone());
            out.insert(p.id.clone(), p);
        }
        if self.cache_enabled
            && let Ok(mut guard) = self.project_by_id_cache.write()
        {
            for id in missing {
                guard.insert(id.clone(), found_ids.get(&id).cloned());
            }
        }
        Ok(out)
    }

    async fn fetch_updates_by_project_ids(
        &self,
        project_ids: &[String],
    ) -> Result<HashMap<String, Vec<UpdateRow>>, String> {
        if project_ids.is_empty() {
            return Ok(HashMap::new());
        }
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        let db = self.clone();
        let ids_clone = project_ids.to_vec();
        let rows = tokio::task::spawn_blocking(move || -> Result<Vec<UpdateRow>, String> {
            let ph = vec!["?"; ids_clone.len()].join(", ");
            let sql = format!(
                "SELECT id, project_id, channel, runtime_version, rollout_pct, message \
                 FROM updates WHERE project_id IN ({ph}) ORDER BY rowid ASC"
            );
            let conn = db.conn.lock().map_err(|_| "lock".to_owned())?;
            let mut stmt = conn.prepare_cached(&sql).map_err(|e| e.to_string())?;
            let mapped = stmt
                .query_map(params_from_iter(ids_clone.iter()), |r| {
                    Ok(UpdateRow {
                        id: r.get(0)?,
                        project_id: r.get(1)?,
                        channel: r.get(2)?,
                        runtime_version: r.get(3)?,
                        rollout_pct: r.get(4)?,
                        message: r.get(5)?,
                    })
                })
                .map_err(|e| e.to_string())?;
            let mut v = Vec::new();
            for row in mapped {
                v.push(row.map_err(|e| e.to_string())?);
            }
            Ok(v)
        })
        .await
        .map_err(|e| e.to_string())??;

        let mut map: HashMap<String, Vec<UpdateRow>> = HashMap::new();
        for u in rows {
            map.entry(u.project_id.clone()).or_default().push(u);
        }
        Ok(map)
    }
}

struct SlugLoader(PureDb);
impl Loader<String> for SlugLoader {
    type Value = ProjectRow;
    type Error = Arc<String>;
    async fn load(&self, keys: &[String]) -> Result<HashMap<String, Self::Value>, Self::Error> {
        self.0.fetch_projects_by_slugs(keys).await.map_err(Arc::new)
    }
}

struct ProjectIdLoader(PureDb);
impl Loader<String> for ProjectIdLoader {
    type Value = ProjectRow;
    type Error = Arc<String>;
    async fn load(&self, keys: &[String]) -> Result<HashMap<String, Self::Value>, Self::Error> {
        self.0.fetch_projects_by_ids(keys).await.map_err(Arc::new)
    }
}

struct UpdatesByProjectLoader(PureDb);
impl Loader<String> for UpdatesByProjectLoader {
    type Value = Vec<UpdateRow>;
    type Error = Arc<String>;
    async fn load(&self, keys: &[String]) -> Result<HashMap<String, Self::Value>, Self::Error> {
        self.0.fetch_updates_by_project_ids(keys).await.map_err(Arc::new)
    }
}

#[derive(Clone)]
struct ViewerCtx {
    user_id: Option<String>,
    base_url: String,
}

impl ViewerCtx {
    fn can_read_project(&self, p: &ProjectRow) -> bool {
        p.is_public || self.user_id.as_deref() == Some(p.owner_id.as_str())
    }
}

fn evaluate_rollout(
    device_id: &str,
    runtime_version: &str,
    target_runtime: &str,
    rollout_pct: i32,
) -> Result<(&'static str, i32), String> {
    if !(0..=100).contains(&rollout_pct) {
        return Err(format!("rolloutPct must be in 0..=100, got {rollout_pct}"));
    }
    let mut h: u32 = 2166136261;
    for &b in device_id.as_bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(16777619);
    }
    let bucket = (h % 100) as i32;
    let decision = if runtime_version != target_runtime {
        "incompatible"
    } else if rollout_pct <= 0 {
        "holdback"
    } else if rollout_pct >= 100 || bucket < rollout_pct {
        "serve"
    } else {
        "holdback"
    };
    Ok((decision, bucket))
}

#[derive(SimpleObject)]
struct RolloutResult {
    decision: &'static str,
    bucket: i32,
}

struct ViewerObj {
    user_id: Option<String>,
}

#[Object(name = "Viewer")]
impl ViewerObj {
    async fn id(&self) -> Option<ID> {
        self.user_id.clone().map(ID)
    }
    async fn is_authenticated(&self) -> bool {
        self.user_id.is_some()
    }
}

struct UpdateObj(UpdateRow);

#[Object(name = "Update")]
impl UpdateObj {
    async fn id(&self) -> ID {
        ID(self.0.id.clone())
    }
    async fn project_id(&self) -> ID {
        ID(self.0.project_id.clone())
    }
    async fn channel(&self) -> &str {
        &self.0.channel
    }
    async fn runtime_version(&self) -> &str {
        &self.0.runtime_version
    }
    async fn rollout_pct(&self) -> i32 {
        self.0.rollout_pct
    }
    async fn message(&self) -> &str {
        &self.0.message
    }
    async fn manifest_url(&self, ctx: &Context<'_>) -> async_graphql::Result<String> {
        let vc = ctx.data_unchecked::<ViewerCtx>();
        let loader = ctx.data_unchecked::<DataLoader<ProjectIdLoader>>();
        let proj = loader
            .load_one(self.0.project_id.clone())
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "project not found".to_owned())?;
        if !vc.can_read_project(&proj) {
            return Err("unauthorized".into());
        }
        Ok(format!(
            "{}/v1/manifests/{}/{}?channel={}",
            vc.base_url, proj.slug, self.0.id, self.0.channel
        ))
    }
    async fn rollout_decision(
        &self,
        #[graphql(name = "deviceId")] device_id: String,
        #[graphql(name = "runtimeVersion")] runtime_version: String,
    ) -> async_graphql::Result<RolloutResult> {
        let (decision, bucket) = evaluate_rollout(
            &device_id,
            &runtime_version,
            &self.0.runtime_version,
            self.0.rollout_pct,
        )?;
        Ok(RolloutResult { decision, bucket })
    }
}

struct ProjectObj(ProjectRow);

#[Object(name = "Project")]
impl ProjectObj {
    async fn id(&self) -> ID {
        ID(self.0.id.clone())
    }
    async fn slug(&self) -> &str {
        &self.0.slug
    }
    async fn owner_id(&self) -> ID {
        ID(self.0.owner_id.clone())
    }
    async fn name(&self) -> &str {
        &self.0.name
    }
    async fn plan(&self) -> &str {
        &self.0.plan
    }
    async fn is_public(&self) -> bool {
        self.0.is_public
    }
    async fn updates(&self, ctx: &Context<'_>) -> async_graphql::Result<Vec<UpdateObj>> {
        let vc = ctx.data_unchecked::<ViewerCtx>();
        let loader = ctx.data_unchecked::<DataLoader<UpdatesByProjectLoader>>();
        let id_loader = ctx.data_unchecked::<DataLoader<ProjectIdLoader>>();
        let rows = loader
            .load_one(self.0.id.clone())
            .await
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let parent_ids: Vec<String> = rows.iter().map(|u| u.project_id.clone()).collect();
        let parents = id_loader
            .load_many(parent_ids)
            .await
            .map_err(|e| e.to_string())?;
        let mut authorized = Vec::with_capacity(rows.len());
        for u in rows {
            if let Some(parent) = parents.get(&u.project_id)
                && vc.can_read_project(parent)
            {
                authorized.push(UpdateObj(u));
            }
        }
        Ok(authorized)
    }
}

struct QueryRoot;

#[Object(name = "Query")]
impl QueryRoot {
    async fn viewer(&self, ctx: &Context<'_>) -> ViewerObj {
        let vc = ctx.data_unchecked::<ViewerCtx>();
        ViewerObj {
            user_id: vc.user_id.clone(),
        }
    }
    async fn project(
        &self,
        ctx: &Context<'_>,
        id: Option<ID>,
        slug: Option<String>,
    ) -> async_graphql::Result<Option<ProjectObj>> {
        let vc = ctx.data_unchecked::<ViewerCtx>();
        let maybe = if let Some(id) = id {
            ctx.data_unchecked::<DataLoader<ProjectIdLoader>>()
                .load_one(id.to_string())
                .await
                .map_err(|e| e.to_string())?
        } else if let Some(slug) = slug {
            ctx.data_unchecked::<DataLoader<SlugLoader>>()
                .load_one(slug)
                .await
                .map_err(|e| e.to_string())?
        } else {
            None
        };
        Ok(maybe.filter(|p| vc.can_read_project(p)).map(ProjectObj))
    }
    async fn projects_by_slugs(
        &self,
        ctx: &Context<'_>,
        slugs: Vec<String>,
    ) -> async_graphql::Result<Vec<Option<ProjectObj>>> {
        let vc = ctx.data_unchecked::<ViewerCtx>();
        let loader = ctx.data_unchecked::<DataLoader<SlugLoader>>();
        let map = loader.load_many(slugs.clone()).await.map_err(|e| e.to_string())?;
        let mut out = Vec::with_capacity(slugs.len());
        for s in slugs {
            match map.get(&s) {
                Some(p) if vc.can_read_project(p) => out.push(Some(ProjectObj(p.clone()))),
                Some(_) => return Err("unauthorized".into()),
                None => out.push(None),
            }
        }
        Ok(out)
    }
}

struct MutationRoot;

#[Object(name = "Mutation")]
impl MutationRoot {
    async fn noop(&self) -> bool {
        true
    }
}

type AppSchema = Schema<QueryRoot, MutationRoot, EmptySubscription>;

#[derive(Clone)]
struct AppState {
    db: PureDb,
    schema: AppSchema,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RolloutBody {
    device_id: String,
    runtime_version: String,
    target_runtime: String,
    rollout_pct: i32,
}

async fn healthz() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"ok":true,"engine":"rust-pure"}"#,
    )
}

async fn post_rollout(Json(body): Json<RolloutBody>) -> Response {
    match evaluate_rollout(
        &body.device_id,
        &body.runtime_version,
        &body.target_runtime,
        body.rollout_pct,
    ) {
        Ok((decision, bucket)) => {
            let out = format!(
                r#"{{"decision":"{decision}","bucket":{bucket},"rolloutPct":{}}}"#,
                body.rollout_pct
            );
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))],
                out,
            )
                .into_response()
        }
        Err(msg) => (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": msg }))).into_response(),
    }
}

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

    let gql_req: GqlRequest = match serde_json::from_str(&raw_body) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))],
                serde_json::json!({ "data": null, "errors": [{ "message": e.to_string() }] }).to_string(),
            )
                .into_response();
        }
    };

    let gql_req = gql_req
        .data(ViewerCtx {
            user_id: viewer_user_id,
            base_url: "https://u.expo.dev".to_owned(),
        })
        .data(DataLoader::new(SlugLoader(state.db.clone()), tokio::spawn).delay(Duration::ZERO))
        .data(
            DataLoader::new(ProjectIdLoader(state.db.clone()), tokio::spawn).delay(Duration::ZERO),
        )
        .data(
            DataLoader::new(UpdatesByProjectLoader(state.db.clone()), tokio::spawn)
                .delay(Duration::ZERO),
        );

    let resp = state.schema.execute(gql_req).await;
    let body = serde_json::to_string(&resp).unwrap_or_else(|_| r#"{"data":null}"#.to_owned());
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, HeaderValue::from_static("application/json"))],
        body,
    )
        .into_response()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = std::env::var("CAPRA_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:3003".to_owned())
        .parse()?;
    let delay_ms = std::env::var("CAPRA_DB_DELAY_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let cache_enabled = std::env::var("CAPRA_DISABLE_CACHE").ok().as_deref() != Some("1");

    let db = PureDb::in_memory_seeded(Duration::from_millis(delay_ms), cache_enabled)?;
    let schema = Schema::build(QueryRoot, MutationRoot, EmptySubscription).finish();
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/rollout/evaluate", post(post_rollout))
        .route("/graphql", post(post_graphql))
        .with_state(AppState { db, schema });

    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("rust-pure listening on http://{addr}");
    axum::serve(listener, app).await?;
    Ok(())
}
