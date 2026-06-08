use std::sync::Arc;

use anyhow::Result;
use broker::{Broker, BrokerConfig};
use risk_service::{RiskGuard, RiskRuntime};

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    shared::logging::init_tracing("risk-service");

    let broker = Arc::new(Broker::new(BrokerConfig::default()));
    if let Ok(redis_url) = std::env::var("REDIS_URL") {
        broker
            .enable_redis_bridge(redis_url, "bot-trading-future")
            .await?;
    } else {
        tracing::warn!(
            service = "risk-service",
            "REDIS_URL tidak ditemukan; broker berjalan mode in-process lokal"
        );
    }

    let guard = Arc::new(RiskGuard::new());
    let runtime = Arc::new(RiskRuntime::new(Arc::clone(&broker), guard));
    let _consumer_tasks = runtime.spawn_consumers()?;

    tracing::info!(
        service = "risk-service",
        phase = "runtime-bootstrap",
        "risk-service runtime initialized"
    );

    tokio::signal::ctrl_c().await?;
    tracing::info!(service = "risk-service", "shutdown signal received");

    Ok(())
}
