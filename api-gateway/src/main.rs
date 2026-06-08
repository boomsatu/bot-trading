use anyhow::Result;
use api_gateway::{app::build_router, config::ApiGatewayConfig};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    shared::logging::init_tracing("api-gateway");

    let config = ApiGatewayConfig::from_env()?;
    let app = build_router(&config).await?;
    let listener = TcpListener::bind(config.bind_addr).await?;

    tracing::info!(
        service = "api-gateway",
        phase = "fase-2",
        bind_addr = %config.bind_addr,
        request_timeout_secs = config.request_timeout.as_secs(),
        "api gateway listening"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};

        signal(SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    tracing::info!(
        service = "api-gateway",
        "shutdown signal received, starting graceful shutdown"
    );
}
