//! Real SQLite database + shared read-through entity cache backing both REST and
//! `@expo/entity` + GraphQL queries in Capra.
//!
//! All table and column identifiers passed from TypeScript adapters are validated against
//! static schema allowlists, and every SQL parameter is bound via `rusqlite` placeholders.

use rusqlite::types::{Value as SqlValue, ValueRef};
use rusqlite::{Connection, params_from_iter};
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

pub const ALICE_USER_ID: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
pub const BOB_USER_ID: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";

pub const EXPO_GO_PROJECT_ID: &str = "11111111-1111-4111-8111-111111111111";
pub const EXACT3_SHOP_PROJECT_ID: &str = "22222222-2222-4222-8222-222222222222";
pub const SECRET_PROJECT_ID: &str = "33333333-3333-4333-8333-333333333333";

const PROJECT_COLS: &[&str] = &["id", "slug", "owner_id", "name", "plan", "is_public"];
const UPDATE_COLS: &[&str] = &[
    "id",
    "project_id",
    "channel",
    "runtime_version",
    "rollout_pct",
    "message",
];

fn allowed_columns(table: &str) -> Result<&'static [&'static str], String> {
    match table {
        "projects" => Ok(PROJECT_COLS),
        "updates" => Ok(UPDATE_COLS),
        other => Err(format!("disallowed table `{other}`")),
    }
}

fn validate_column(table: &str, col: &str) -> Result<&'static str, String> {
    let cols = allowed_columns(table)?;
    cols.iter()
        .copied()
        .find(|&c| c == col)
        .ok_or_else(|| format!("disallowed column `{col}` on table `{table}`"))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectRecord {
    pub id: String,
    pub slug: String,
    pub name: String,
    pub plan: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateRecord {
    pub id: String,
    pub channel: String,
    pub runtime_version: String,
    pub rollout_pct: i32,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum CacheEntry {
    Hit { item: JsonValue },
    Miss,
    Negative,
}

#[derive(Clone)]
pub struct SqliteDb {
    conn: Arc<Mutex<Connection>>,
    cache: Arc<RwLock<HashMap<String, Option<JsonValue>>>>,
    cache_enabled: bool,
    select_count: Arc<AtomicU64>,
    cache_hits: Arc<AtomicU64>,
    simulated_delay: Duration,
}

impl SqliteDb {
    /// Open an isolated in-memory SQLite database seeded with initial Expo-style projects & updates.
    pub fn in_memory_seeded() -> Result<Self, String> {
        let conn = Connection::open_in_memory().map_err(|e| format!("sqlite open_in_memory: {e}"))?;
        Self::from_connection(conn)
    }

    /// Open a persistent on-disk SQLite database (WAL mode), creating & seeding tables if empty.
    pub fn open_or_seed(path: impl AsRef<Path>) -> Result<Self, String> {
        let conn = Connection::open(path.as_ref())
            .map_err(|e| format!("sqlite open {:?}: {e}", path.as_ref()))?;
        let _ = conn.pragma_update(None, "journal_mode", "WAL");
        Self::from_connection(conn)
    }

    fn from_connection(conn: Connection) -> Result<Self, String> {
        conn.pragma_update(None, "foreign_keys", "ON")
            .map_err(|e| format!("sqlite foreign_keys pragma: {e}"))?;
        init_schema_and_seed(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            cache: Arc::new(RwLock::new(HashMap::new())),
            cache_enabled: true,
            select_count: Arc::new(AtomicU64::new(0)),
            cache_hits: Arc::new(AtomicU64::new(0)),
            simulated_delay: Duration::ZERO,
        })
    }

    /// Return a handle sharing the same SQLite connection & cache with an artificial async
    /// delay on every SQLite query (for testing & benchmarking async multiplexing under
    /// realistic network/Postgres latency).
    pub fn with_simulated_delay(&self, delay: Duration) -> Self {
        let mut copy = self.clone();
        copy.simulated_delay = delay;
        copy
    }

    /// Return a handle with read-through entity caching enabled or disabled (for cold-DB benchmarks).
    pub fn with_cache_enabled(&self, enabled: bool) -> Self {
        let mut copy = self.clone();
        copy.cache_enabled = enabled;
        copy
    }

    pub fn select_count(&self) -> u64 {
        self.select_count.load(Ordering::Relaxed)
    }

    pub fn reset_select_count(&self) {
        self.select_count.store(0, Ordering::Relaxed);
    }

    pub fn cache_hits(&self) -> u64 {
        self.cache_hits.load(Ordering::Relaxed)
    }

    pub fn clear_cache(&self) {
        if let Ok(mut guard) = self.cache.write() {
            guard.clear();
        }
    }

    /// Async lookup used by the existing REST `/v1/projects/{slug}/summary` handler.
    pub async fn get_project_by_slug(&self, slug: String) -> Result<Option<ProjectRecord>, String> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = db.conn.lock().map_err(|_| "sqlite lock poisoned".to_owned())?;
            db.select_count.fetch_add(1, Ordering::Relaxed);
            let mut stmt = conn
                .prepare_cached("SELECT id, slug, name, plan FROM projects WHERE slug = ?1")
                .map_err(|e| e.to_string())?;
            let mut rows = stmt.query([slug]).map_err(|e| e.to_string())?;
            if let Some(row) = rows.next().map_err(|e| e.to_string())? {
                Ok(Some(ProjectRecord {
                    id: row.get(0).map_err(|e| e.to_string())?,
                    slug: row.get(1).map_err(|e| e.to_string())?,
                    name: row.get(2).map_err(|e| e.to_string())?,
                    plan: row.get(3).map_err(|e| e.to_string())?,
                }))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(|e| format!("sqlite task join error: {e}"))?
    }

    /// Async lookup used by the existing REST `/v1/projects/{slug}/summary` handler.
    pub async fn list_updates_by_slug(&self, slug: String) -> Result<Vec<UpdateRecord>, String> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            let conn = db.conn.lock().map_err(|_| "sqlite lock poisoned".to_owned())?;
            db.select_count.fetch_add(1, Ordering::Relaxed);
            let mut stmt = conn
                .prepare_cached(
                    "SELECT u.id, u.channel, u.runtime_version, u.rollout_pct, u.message \
                     FROM updates u JOIN projects p ON u.project_id = p.id \
                     WHERE p.slug = ?1 ORDER BY u.rowid ASC",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map([slug], |row| {
                    Ok(UpdateRecord {
                        id: row.get(0)?,
                        channel: row.get(1)?,
                        runtime_version: row.get(2)?,
                        rollout_pct: row.get(3)?,
                        message: row.get(4)?,
                    })
                })
                .map_err(|e| e.to_string())?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r.map_err(|e| e.to_string())?);
            }
            Ok(out)
        })
        .await
        .map_err(|e| format!("sqlite task join error: {e}"))?
    }

    /// Parameterized batched `SELECT` backing `@expo/entity`'s `fetchManyWhereInternalAsync`.
    pub async fn entity_fetch_many_where(
        &self,
        table: String,
        columns: Vec<String>,
        tuples: Vec<Vec<JsonValue>>,
    ) -> Result<Vec<JsonMap<String, JsonValue>>, String> {
        if tuples.is_empty() {
            return Ok(Vec::new());
        }
        if !self.simulated_delay.is_zero() {
            tokio::time::sleep(self.simulated_delay).await;
        }
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            let all_cols = allowed_columns(&table)?;
            if columns.is_empty() {
                return Err("columns must not be empty".to_owned());
            }
            let valid_cols: Vec<&'static str> = columns
                .iter()
                .map(|c| validate_column(&table, c))
                .collect::<Result<_, _>>()?;

            for t in &tuples {
                if t.len() != valid_cols.len() {
                    return Err("tuple arity mismatch against columns".to_owned());
                }
            }

            let select_list = all_cols.join(", ");
            let mut params: Vec<SqlValue> = Vec::with_capacity(tuples.len() * valid_cols.len());
            let where_clause = if valid_cols.len() == 1 {
                let mut placeholders = Vec::with_capacity(tuples.len());
                for t in &tuples {
                    params.push(json_to_sql(&t[0]));
                    placeholders.push("?");
                }
                format!("{} IN ({})", valid_cols[0], placeholders.join(", "))
            } else {
                let mut clauses = Vec::with_capacity(tuples.len());
                for t in &tuples {
                    let mut parts = Vec::with_capacity(valid_cols.len());
                    for (col, val) in valid_cols.iter().zip(t.iter()) {
                        params.push(json_to_sql(val));
                        parts.push(format!("{col} = ?"));
                    }
                    clauses.push(format!("({})", parts.join(" AND ")));
                }
                clauses.join(" OR ")
            };

            let sql = format!(
                "SELECT {select_list} FROM {table} WHERE {where_clause} ORDER BY rowid ASC"
            );
            let conn = db.conn.lock().map_err(|_| "sqlite lock poisoned".to_owned())?;
            db.select_count.fetch_add(1, Ordering::Relaxed);
            let mut stmt = conn.prepare_cached(&sql).map_err(|e| format!("sqlite prepare: {e}"))?;
            let mut rows = stmt
                .query(params_from_iter(params.iter()))
                .map_err(|e| format!("sqlite query: {e}"))?;

            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                let mut map = JsonMap::with_capacity(all_cols.len());
                for (idx, &col) in all_cols.iter().enumerate() {
                    let vref = row.get_ref(idx).map_err(|e| e.to_string())?;
                    map.insert(col.to_owned(), sql_ref_to_json(vref));
                }
                out.push(map);
            }
            Ok(out)
        })
        .await
        .map_err(|e| format!("sqlite task join error: {e}"))?
    }

    /// Parameterized `INSERT` backing `@expo/entity`'s `insertInternalAsync`.
    pub async fn entity_insert(
        &self,
        table: String,
        row: JsonMap<String, JsonValue>,
    ) -> Result<Vec<JsonMap<String, JsonValue>>, String> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            let _ = allowed_columns(&table)?;
            if row.is_empty() {
                return Err(format!("empty insert into `{table}`"));
            }
            let mut cols: Vec<&'static str> = Vec::with_capacity(row.len());
            let mut params: Vec<SqlValue> = Vec::with_capacity(row.len());
            for (k, v) in &row {
                cols.push(validate_column(&table, k)?);
                params.push(json_to_sql(v));
            }
            let placeholders = vec!["?"; cols.len()].join(", ");
            let sql = format!(
                "INSERT INTO {table} ({}) VALUES ({placeholders})",
                cols.join(", ")
            );
            let conn = db.conn.lock().map_err(|_| "sqlite lock poisoned".to_owned())?;
            let mut stmt = conn
                .prepare_cached(&sql)
                .map_err(|e| format!("sqlite insert prepare into {table}: {e}"))?;
            stmt.execute(params_from_iter(params.iter()))
                .map_err(|e| format!("sqlite insert into {table}: {e}"))?;
            Ok(vec![row])
        })
        .await
        .map_err(|e| format!("sqlite task join error: {e}"))?
    }

    /// Parameterized `UPDATE` backing `@expo/entity`'s `updateInternalAsync`.
    pub async fn entity_update(
        &self,
        table: String,
        id_col: String,
        id_val: JsonValue,
        patch: JsonMap<String, JsonValue>,
    ) -> Result<usize, String> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            let valid_id_col = validate_column(&table, &id_col)?;
            if patch.is_empty() {
                return Err(format!("empty update on `{table}`"));
            }
            let mut sets: Vec<String> = Vec::with_capacity(patch.len());
            let mut params: Vec<SqlValue> = Vec::with_capacity(patch.len() + 1);
            for (k, v) in &patch {
                let c = validate_column(&table, k)?;
                sets.push(format!("{c} = ?"));
                params.push(json_to_sql(v));
            }
            params.push(json_to_sql(&id_val));
            let sql = format!(
                "UPDATE {table} SET {} WHERE {valid_id_col} = ?",
                sets.join(", ")
            );
            let conn = db.conn.lock().map_err(|_| "sqlite lock poisoned".to_owned())?;
            let mut stmt = conn
                .prepare_cached(&sql)
                .map_err(|e| format!("sqlite update prepare {table}: {e}"))?;
            let changed = stmt
                .execute(params_from_iter(params.iter()))
                .map_err(|e| format!("sqlite update {table}: {e}"))?;
            Ok(changed)
        })
        .await
        .map_err(|e| format!("sqlite task join error: {e}"))?
    }

    /// Parameterized `DELETE` backing `@expo/entity`'s `deleteInternalAsync`.
    pub async fn entity_delete(
        &self,
        table: String,
        id_col: String,
        id_val: JsonValue,
    ) -> Result<usize, String> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            let valid_id_col = validate_column(&table, &id_col)?;
            let sql = format!("DELETE FROM {table} WHERE {valid_id_col} = ?1");
            let conn = db.conn.lock().map_err(|_| "sqlite lock poisoned".to_owned())?;
            let mut stmt = conn
                .prepare_cached(&sql)
                .map_err(|e| format!("sqlite delete prepare {table}: {e}"))?;
            let deleted = stmt
                .execute([json_to_sql(&id_val)])
                .map_err(|e| format!("sqlite delete {table}: {e}"))?;
            Ok(deleted)
        })
        .await
        .map_err(|e| format!("sqlite task join error: {e}"))?
    }

    /// Shared read-through entity cache (standing in for Redis) — supports positive + negative caching.
    pub fn cache_load_many(&self, keys: &[String]) -> Vec<CacheEntry> {
        if !self.cache_enabled {
            return vec![CacheEntry::Miss; keys.len()];
        }
        let guard = match self.cache.read() {
            Ok(g) => g,
            Err(_) => return vec![CacheEntry::Miss; keys.len()],
        };
        keys.iter()
            .map(|k| match guard.get(k) {
                Some(Some(val)) => {
                    self.cache_hits.fetch_add(1, Ordering::Relaxed);
                    CacheEntry::Hit { item: val.clone() }
                }
                Some(None) => CacheEntry::Negative,
                None => CacheEntry::Miss,
            })
            .collect()
    }

    pub fn cache_set_many(&self, entries: Vec<(String, Option<JsonValue>)>) {
        if !self.cache_enabled {
            return;
        }
        if let Ok(mut guard) = self.cache.write() {
            for (k, v) in entries {
                guard.insert(k, v);
            }
        }
    }

    pub fn cache_invalidate_many(&self, keys: &[String]) {
        if !self.cache_enabled {
            return;
        }
        if let Ok(mut guard) = self.cache.write() {
            for k in keys {
                guard.remove(k);
            }
        }
    }
}

fn init_schema_and_seed(conn: &Connection) -> Result<(), String> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS projects (
            id TEXT PRIMARY KEY NOT NULL,
            slug TEXT NOT NULL UNIQUE,
            owner_id TEXT NOT NULL,
            name TEXT NOT NULL,
            plan TEXT NOT NULL,
            is_public INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS updates (
            id TEXT PRIMARY KEY NOT NULL,
            project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
            channel TEXT NOT NULL,
            runtime_version TEXT NOT NULL,
            rollout_pct INTEGER NOT NULL,
            message TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_updates_project_id ON updates(project_id);",
    )
    .map_err(|e| format!("sqlite schema init: {e}"))?;

    let existing: i64 = conn
        .query_row("SELECT COUNT(*) FROM projects", [], |r| r.get(0))
        .map_err(|e| format!("sqlite count projects: {e}"))?;
    if existing > 0 {
        return Ok(());
    }

    conn.execute(
        "INSERT INTO projects (id, slug, owner_id, name, plan, is_public) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        (EXPO_GO_PROJECT_ID, "expo-go", ALICE_USER_ID, "Expo Go", "enterprise", 1i64),
    )
    .map_err(|e| e.to_string())?;
    conn.execute(
        "INSERT INTO projects (id, slug, owner_id, name, plan, is_public) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        (EXACT3_SHOP_PROJECT_ID, "exact3-shop", ALICE_USER_ID, "Exact3 Shop", "pro", 1i64),
    )
    .map_err(|e| e.to_string())?;
    conn.execute(
        "INSERT INTO projects (id, slug, owner_id, name, plan, is_public) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        (SECRET_PROJECT_ID, "secret-internal", BOB_USER_ID, "Secret Internal", "enterprise", 0i64),
    )
    .map_err(|e| e.to_string())?;

    let seed_updates = [
        (
            "44444444-4444-4444-8444-444444444441",
            EXPO_GO_PROJECT_ID,
            "production",
            "54.0.0",
            25i64,
            "SDK 54 canary rollout",
        ),
        (
            "44444444-4444-4444-8444-444444444442",
            EXPO_GO_PROJECT_ID,
            "production",
            "53.0.0",
            50i64,
            "50% staged rollout for SDK 53",
        ),
        (
            "44444444-4444-4444-8444-444444444443",
            EXPO_GO_PROJECT_ID,
            "production",
            "53.0.0",
            100i64,
            "100% stable SDK 53 release",
        ),
        (
            "55555555-5555-4555-8555-555555555551",
            EXACT3_SHOP_PROJECT_ID,
            "production",
            "1.2.0",
            100i64,
            "Initial Exact3 Shop launch",
        ),
        (
            "66666666-6666-4666-8666-666666666661",
            SECRET_PROJECT_ID,
            "internal",
            "55.0.0",
            100i64,
            "Confidential internal build",
        ),
    ];
    for row in seed_updates {
        conn.execute(
            "INSERT INTO updates (id, project_id, channel, runtime_version, rollout_pct, message) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            row,
        )
        .map_err(|e| e.to_string())?;
    }

    Ok(())
}

fn json_to_sql(val: &JsonValue) -> SqlValue {
    match val {
        JsonValue::Null => SqlValue::Null,
        JsonValue::Bool(b) => SqlValue::Integer(if *b { 1 } else { 0 }),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                SqlValue::Integer(i)
            } else if let Some(u) = n.as_u64() {
                SqlValue::Integer(u as i64)
            } else {
                SqlValue::Real(n.as_f64().unwrap_or(0.0))
            }
        }
        JsonValue::String(s) => SqlValue::Text(s.clone()),
        other => SqlValue::Text(other.to_string()),
    }
}

fn sql_ref_to_json(vref: ValueRef<'_>) -> JsonValue {
    match vref {
        ValueRef::Null => JsonValue::Null,
        ValueRef::Integer(i) => JsonValue::from(i),
        ValueRef::Real(f) => JsonValue::from(f),
        ValueRef::Text(bytes) => JsonValue::String(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => JsonValue::String(format!("blob:{}", bytes.len())),
    }
}
