use anyhow::Result;
use std::sync::Arc;

use bot_service::{BotCommandRuntime, BotManager};
use broker::{Broker, BrokerConfig};

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    shared::logging::init_tracing("bot-service");

    let broker = Arc::new(Broker::new(BrokerConfig::default()));
    if let Ok(redis_url) = std::env::var("REDIS_URL") {
        broker
            .enable_redis_bridge(redis_url, "bot-trading-future")
            .await?;
    } else {
        tracing::warn!(
            service = "bot-service",
            "REDIS_URL tidak ditemukan; broker berjalan mode in-process lokal"
        );
    }
    let manager = Arc::new(BotManager::new());
    let runtime = Arc::new(BotCommandRuntime::new(Arc::clone(&manager)));
    let _command_consumer = runtime.spawn_consumer(Arc::clone(&broker))?;

    tracing::info!(
        service = "bot-service",
        phase = "runtime-bootstrap",
        "bot-service runtime initialized"
    );

    tokio::signal::ctrl_c().await?;
    tracing::info!(service = "bot-service", "shutdown signal received");

    Ok(())
}
