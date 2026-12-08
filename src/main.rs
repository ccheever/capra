use capra::vm_pool::VmPoolConfig;
use capra::{AppState, build_router};
use std::net::SocketAddr;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = std::env::var("CAPRA_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:3000".to_owned())
        .parse()?;

    let state = AppState::new(VmPoolConfig::default(), tokio::runtime::Handle::current())?;
    let app = build_router(state);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("capra listening on http://{addr}");
    println!("  GET  /healthz");
    println!("  POST /v1/rollout/evaluate             (direct .ibx.ts C11 kernel, zero VM)");
    println!("  GET  /v1/projects/{{slug}}/summary      (Tokio -> ibex-vm async .ts + .ibx.ts)");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}
