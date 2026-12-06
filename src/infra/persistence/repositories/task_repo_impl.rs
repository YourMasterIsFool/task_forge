use std::{sync::Arc, time::Duration};

use anyhow::{Context, anyhow};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, timeout_at},
};
use uuid::Uuid;

use crate::{
    config::database::Database,
    domain::{
        entities::task_entity::{TaskCreateEntity, TaskEntity},
        repositories::task_repository::TaskRepository,
    },
    infra::persistence::models::task_model::TaskDetailModel,
};

pub struct TaskRepoImpl {
    pub database: Arc<Database>,
    pub table_name: String,
    create_tx: mpsc::Sender<CreateCommand>,
}

const CREATE_QUEUE_CAPACITY: usize = 10_000;
const CREATE_BATCH_SIZE: usize = 1_000;
const CREATE_BATCH_WAIT: Duration = Duration::from_millis(10);

struct CreateCommand {
    id: String,
    task: TaskCreateEntity,
    response: oneshot::Sender<anyhow::Result<String>>,
}

impl TaskRepoImpl {
    pub fn new(database: Arc<Database>) -> Self {
        let table_name = String::from("tasks");
        let (create_tx, create_rx) = mpsc::channel(CREATE_QUEUE_CAPACITY);
        tokio::spawn(run_create_batches(
            database.clone(),
            table_name.clone(),
            create_rx,
        ));
        Self {
            database,
            table_name,
            create_tx,
        }
    }
}

async fn run_create_batches(
    database: Arc<Database>,
    table_name: String,
    mut receiver: mpsc::Receiver<CreateCommand>,
) {
    while let Some(first) = receiver.recv().await {
        let mut batch = Vec::with_capacity(CREATE_BATCH_SIZE);
        batch.push(first);
        let deadline = Instant::now() + CREATE_BATCH_WAIT;

        while batch.len() < CREATE_BATCH_SIZE {
            match timeout_at(deadline, receiver.recv()).await {
                Ok(Some(command)) => batch.push(command),
                Ok(None) | Err(_) => break,
            }
        }

        // Ignore requests cancelled before the database insert starts.
        batch.retain(|command| !command.response.is_closed());
        if batch.is_empty() {
            continue;
        }

        let started = Instant::now();
        let result = insert_create_batch(&database, &table_name, &batch).await;
        tracing::debug!(
            size = batch.len(),
            elapsed_ms = started.elapsed().as_millis(),
            "task batch insert finished"
        );
        match result {
            Ok(ids) => {
                for (command, id) in batch.into_iter().zip(ids) {
                    let _ = command.response.send(Ok(id));
                }
            }
            Err(err) => {
                tracing::error!(error = ?err, size = batch.len(), "failed to insert task batch");
                let message = format!("failed to insert task batch: {err:#}");
                for command in batch {
                    let _ = command.response.send(Err(anyhow!(message.clone())));
                }
            }
        }
    }
}

async fn insert_create_batch(
    database: &Database,
    table_name: &str,
    batch: &[CreateCommand],
) -> anyhow::Result<Vec<String>> {
    let ids: Vec<&str> = batch.iter().map(|command| command.id.as_str()).collect();
    let registry_names: Vec<&str> = batch
        .iter()
        .map(|c| c.task.registry_name.as_str())
        .collect();
    let webhook_urls: Vec<&str> = batch.iter().map(|c| c.task.webhook_url.as_str()).collect();
    let payloads: Vec<_> = batch
        .iter()
        .map(|c| sqlx::types::Json(&c.task.payload))
        .collect();
    let statuses: Vec<String> = batch.iter().map(|c| c.task.status.to_string()).collect();

    // Keep the prepared statement identical across batch sizes for PgBouncer.
    let sql = format!(
        "WITH batch_input AS MATERIALIZED (
            SELECT input.*
            FROM unnest($1::text[], $2::text[], $3::text[], $4::jsonb[], $5::text[])
                 WITH ORDINALITY AS input(id, registry_name, webhook_url, payload, status, ordinal)
        ), inserted AS (
            INSERT INTO {table_name} (id, registry_name, webhook_url, payload, status)
            SELECT id, registry_name, webhook_url, payload, status FROM batch_input
            RETURNING id
        )
        SELECT inserted.id FROM inserted JOIN batch_input USING (id)
        ORDER BY batch_input.ordinal"
    );
    let ids: Vec<String> = sqlx::query_scalar(&sql)
        .bind(ids)
        .bind(registry_names)
        .bind(webhook_urls)
        .bind(payloads)
        .bind(statuses)
        .fetch_all(&database.client)
        .await
        .context("execute batched task insert")?;
    anyhow::ensure!(
        ids.len() == batch.len(),
        "task insert returned an unexpected number of IDs"
    );
    Ok(ids)
}

#[async_trait::async_trait]
impl TaskRepository for TaskRepoImpl {
    async fn update_task(&self, task: &TaskEntity) -> anyhow::Result<String> {
        let query = format!("UPDATE {} set status = $1 where id = $2", &self.table_name);

        sqlx::query(&query)
            .bind(task.status.to_string())
            .bind(&task.id)
            .execute(&self.database.client)
            .await
            .context("failed update task")?;

        Ok(task.id.to_string())
    }

    async fn detail_task(&self, id: String) -> anyhow::Result<TaskEntity> {
        let query = format!(
            "SELECT id, webhook_url, registry_name, status, created_at from {} where id = $1 ",
            &self.table_name
        );

        let result = sqlx::query_as::<_, TaskDetailModel>(&query)
            .bind(id)
            .fetch_one(&self.database.client)
            .await
            .context("failed get gata taks detail model")?;

        Ok(result.into())
    }

    async fn retry_task(&self, id: String, attempt: u8) -> anyhow::Result<()> {
        let query = format!(
            "UPDATE {} set retry_count = $1 where id = $2",
            &self.table_name
        );

        sqlx::query(&query)
            .bind(i32::from(attempt))
            .bind(id)
            .execute(&self.database.client)
            .await
            .context("failed update task")?;

        Ok(())
    }

    async fn create_task(&self, task: &TaskCreateEntity) -> anyhow::Result<String> {
        let (response, result) = oneshot::channel();
        self.create_tx
            .send(CreateCommand {
                id: Uuid::now_v7().to_string(),
                task: task.clone(),
                response,
            })
            .await
            .map_err(|_| anyhow!("task batch writer stopped"))?;
        result
            .await
            .context("task batch writer stopped before replying")?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::entities::task_entity::TaskStatus;
    use serde_json::json;
    use tokio::task::JoinSet;

    #[tokio::test]
    #[ignore = "requires a dedicated PostgreSQL 18 database in TASK_BATCH_TEST_DATABASE_URL"]
    async fn concurrent_inserts_return_their_own_ids() -> anyhow::Result<()> {
        let url = std::env::var("TASK_BATCH_TEST_DATABASE_URL")?;
        let database = Arc::new(Database::new(&url, std::num::NonZeroU32::MIN).await?);
        sqlx::query(include_str!(
            "../../../../migrations/20261108112021_create_table_task.up.sql"
        ))
        .execute(&database.client)
        .await?;
        let repo = Arc::new(TaskRepoImpl::new(database.clone()));
        let mut tasks = JoinSet::new();

        for number in 0..250 {
            let repo = repo.clone();
            tasks.spawn(async move {
                let task = TaskCreateEntity {
                    payload: json!({ "number": number }),
                    registry_name: "email_worker".into(),
                    webhook_url: String::new(),
                    status: TaskStatus::Queue,
                };
                Ok::<_, anyhow::Error>((number, repo.create_task(&task).await?))
            });
        }

        while let Some(result) = tasks.join_next().await {
            let (number, id) = result??;
            let payload: serde_json::Value =
                sqlx::query_scalar("SELECT payload FROM tasks WHERE id = $1")
                    .bind(id)
                    .fetch_one(&database.client)
                    .await?;
            assert_eq!(payload, json!({ "number": number }));
        }
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks")
            .fetch_one(&database.client)
            .await?;
        assert_eq!(count, 250);
        Ok(())
    }
}
