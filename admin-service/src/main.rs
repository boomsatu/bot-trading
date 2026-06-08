use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    shared::logging::init_tracing("admin-service");

    tracing::info!(
        service = "admin-service",
        phase = "fase-0",
        "service scaffold initialized"
    );

    Ok(())
}
