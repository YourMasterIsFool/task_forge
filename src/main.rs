use tracing_subscriber::EnvFilter;

use crate::boostrap::boostrap;
pub mod app_state;
pub mod application;
pub mod boostrap;
pub mod config;
pub mod core;
pub mod domain;
pub mod infra;
pub mod metrics;
pub mod presentation;
pub mod repositories;
pub mod utils;
pub mod workers;
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("debug")),
        )
        .init();

    boostrap().await?;
    Ok(())
}
