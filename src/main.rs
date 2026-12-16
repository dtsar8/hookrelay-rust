use anyhow::Result;
use rusthook::config::Config;
use rusthook::state::AppState;
use tracing::warn;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let config = Config::from_env()?;
    if config.api_key.is_none() {
        warn!("API_KEY not set: API is open. Set API_KEY before exposing rusthook to a network.");
    }
    if config.allow_private_endpoints {
        warn!("ALLOW_PRIVATE_ENDPOINTS=1: SSRF protection disabled (local dev only)");
    }

    let pool = AppState::pool_for(&config.database_url).await?;
    sqlx::migrate!("./migrations").run(&pool).await?;
    tracing::info!("database migrated");

    let bind_addr = config.bind_addr.clone();
    let workers = config.workers;
    let state = AppState::new(pool, config);

    for id in 0..workers {
        let s = state.clone();
        tokio::spawn(rusthook::worker::run_worker(s, id));
    }
    tracing::info!(workers, bind_addr = %bind_addr, "rusthook started");

    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    let shutdown = async {
        let ctrl_c = tokio::signal::ctrl_c();
        #[cfg(unix)]
        let term = async {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut s) => {
                    s.recv().await;
                }
                Err(_) => std::future::pending::<()>().await,
            }
        };
        #[cfg(not(unix))]
        let term = std::future::pending::<()>();
        tokio::select! {
            _ = ctrl_c => {}
            _ = term => {}
        }
    };
    axum::serve(listener, rusthook::api::router(state))
        .with_graceful_shutdown(shutdown)
        .await?;
    Ok(())
}
