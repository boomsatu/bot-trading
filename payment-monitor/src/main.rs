use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    shared::logging::init_tracing("payment-monitor");

    tracing::info!(
        service = "payment-monitor",
        phase = "fase-0",
        "service scaffold initialized"
    );

    Ok(())
}
