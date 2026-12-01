use std::{net::SocketAddr, sync::Arc};

use tokio::sync::broadcast;
use tracing::{error, info};

use m_dash::{app, config::Config, stream};

#[tokio::main]
async fn main() {
    // Load .env for local runs; a no-op when absent (e.g. in Docker, which injects env).
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();

    if let Err(e) = run().await {
        error!("fatal: {e}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let cfg = Arc::new(Config::from_env());
    let (shutdown_tx, _) = broadcast::channel::<()>(1);

    let state = app::init_state(cfg.clone(), shutdown_tx.clone()).await?;

    tokio::spawn(stream::run_change_stream(state.clone()));
    tokio::spawn(m_dash::events::run_worker(state.clone()));
    {
        // Replay rings outlive their last subscriber briefly so reconnects can resume.
        let hub = state.hub.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
            loop {
                tick.tick().await;
                hub.sweep_idle_replay(std::time::Duration::from_secs(300));
            }
        });
    }

    let router = app::build_router(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], cfg.port));
    info!(instance = %cfg.instance_id, %addr, "m-dash listening");

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            info!("Shutdown signal received");
            let _ = shutdown_tx.send(());
        })
        .await?;

    Ok(())
}
