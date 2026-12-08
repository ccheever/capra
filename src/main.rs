use capra::db::SqliteDb;
use capra::vm_pool::VmPoolConfig;
use capra::{AppState, build_router};
use std::net::SocketAddr;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = std::env::var("CAPRA_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:3000".to_owned())
        .parse()?;

    let db = match std::env::var("CAPRA_DB_PATH") {
        Ok(path) if !path.trim().is_empty() && path != ":memory:" => {
            println!("capra sqlite db: {path}");
            SqliteDb::open_or_seed(&path)?
        }
        _ => {
            println!("capra sqlite db: :memory: (set CAPRA_DB_PATH to persist)");
            SqliteDb::in_memory_seeded()?
        }
    };

    let state = AppState::with_db(db, VmPoolConfig::default(), tokio::runtime::Handle::current())?;
    let template_kib = state.vm_pool.template_bytes() / 1024;
    let app = build_router(state);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("capra listening on http://{addr} (RealmTemplate: {template_kib} KiB)");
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
