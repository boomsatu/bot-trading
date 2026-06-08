use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    shared::logging::init_tracing("api-gateway");

    tracing::info!(
        service = "api-gateway",
        phase = "fase-0",
        "service scaffold initialized"
    );

    Ok(())
}
