use sqlx::{PgPool, Pool, Postgres};

#[derive(Debug, Clone)]
pub struct Database {
    pub client: Pool<Postgres>,
}

impl Database {
    pub async fn new(database_url: &str) -> anyhow::Result<Self> {
        let client = PgPool::connect(database_url).await?;

        Ok(Self { client: client })
    }
}
