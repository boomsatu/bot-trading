use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    shared::logging::init_tracing("payment-service");

    tracing::info!(
        service = "payment-service",
        phase = "fase-0",
        "service scaffold initialized"
    );

    Ok(())
}
