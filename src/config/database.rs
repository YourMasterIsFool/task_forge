use sqlx::{Pool, Postgres, postgres::PgPoolOptions};

#[derive(Debug, Clone)]
pub struct Database {
    pub client: Pool<Postgres>,
}

impl Database {
    pub async fn new(database_url: &str) -> anyhow::Result<Self> {
        let client = PgPoolOptions::new()
            .max_connections(25)
            .connect(database_url)
            .await?;

        Ok(Self { client: client })
    }
}
