use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    shared::logging::init_tracing("risk-service");

    tracing::info!(
        service = "risk-service",
        phase = "fase-0",
        "service scaffold initialized"
    );

    Ok(())
}
