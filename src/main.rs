use capra::db::SqliteDb;
use capra::vm_pool::VmPoolConfig;
use capra::{AppState, build_router};
use std::net::SocketAddr;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = std::env::var("CAPRA_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:3000".to_owned())
        .parse()?;

    let mut db = match std::env::var("CAPRA_DB_PATH") {
        Ok(path) if !path.trim().is_empty() && path != ":memory:" => {
            println!("capra sqlite db: {path}");
            SqliteDb::open_or_seed(&path)?
        }
        _ => {
            println!("capra sqlite db: :memory: (set CAPRA_DB_PATH to persist)");
            SqliteDb::in_memory_seeded()?
        }
    };
    if let Ok(ms_str) = std::env::var("CAPRA_DB_DELAY_MS")
        && let Ok(ms) = ms_str.trim().parse::<u64>()
        && ms > 0
    {
        println!("capra simulated sql delay: {ms}ms");
        db = db.with_simulated_delay(std::time::Duration::from_millis(ms));
    }
    if std::env::var("CAPRA_DISABLE_CACHE").ok().as_deref() == Some("1") {
        println!("capra entity cache: disabled");
        db = db.with_cache_enabled(false);
    }

    let mut pool_cfg = VmPoolConfig::default();
    if let Ok(w_str) = std::env::var("CAPRA_WORKERS")
        && let Ok(w) = w_str.trim().parse::<usize>()
        && w >= 1
    {
        pool_cfg.worker_count = w;
    }
    if let Ok(v) = std::env::var("CAPRA_DRAIN_GC") {
        pool_cfg.rotating_drain_gc = matches!(v.trim(), "1" | "true" | "yes");
    }

    let worker_count = pool_cfg.worker_count;
    let drain_gc = pool_cfg.rotating_drain_gc;
    let state = AppState::with_db(db, pool_cfg, tokio::runtime::Handle::current())?;
    let template_kib = state.vm_pool.template_bytes() / 1024;
    let app = build_router(state);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!(
        "capra listening on http://{addr} (workers: {worker_count}, drain_gc: {drain_gc}, RealmTemplate: {template_kib} KiB)"
    );
    println!("  GET  /healthz");
    println!("  POST /v1/rollout/evaluate             (direct .ibx.ts C11 kernel, zero VM)");
    println!("  GET  /v1/projects/{{slug}}/summary      (Tokio -> ibex-vm async .ts + SQLite)");
    println!("  POST /graphql                         (graphql-js + @expo/entity + SQLite + .ibx.ts)");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}
