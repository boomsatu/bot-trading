use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    shared::logging::init_tracing("data-service");

    tracing::info!(
        service = "data-service",
        phase = "fase-0",
        "service scaffold initialized"
    );

    Ok(())
}
