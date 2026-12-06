use std::num::NonZeroU32;

use sqlx::{Pool, Postgres, postgres::PgPoolOptions};

#[derive(Debug, Clone)]
pub struct Database {
    pub client: Pool<Postgres>,
}

impl Database {
    pub async fn new(database_url: &str, max_connections: NonZeroU32) -> anyhow::Result<Self> {
        let client = PgPoolOptions::new()
            .max_connections(max_connections.get())
            .connect(database_url)
            .await?;

        Ok(Self { client: client })
    }
}
