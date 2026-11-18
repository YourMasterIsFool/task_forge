// task design has 3 task, create, detail and revoke

// so the design for reability
//
// detail for detail task has ben success or not
// create task
// and revoke tasj

use std::sync::Arc;

use anyhow::Context;
use chrono::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::prelude::FromRow;
use tracing::instrument;

use crate::{
    app_state::AppState,
    config::database::Database,
    core::{
        publisher::{PayloadPublisher, Publisher},
        worker::WorkerPayload,
    },
    utils::error::AppError,
};

const TABLE_NAME: &'static str = "tasks";

#[derive(Clone)]
pub struct TaskUsecase {
    database: Arc<Database>,
    publisher: Arc<dyn Publisher>,
}

#[derive(Deserialize, Serialize, Clone, Debug)]
pub enum TaskStatus {
    Queue,
    Success,
    Failed,
    Dlq,
}

impl TaskStatus {
    pub fn to_string(&self) -> String {
        match self {
            TaskStatus::Success => "SUCCESS".into(),
            TaskStatus::Queue => "QUEUE".into(),
            TaskStatus::Failed => "FAILED".into(),
            TaskStatus::Dlq => "DLQ".into(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid task status: {0}")]
pub struct TaskStatusError(String);

impl TryFrom<String> for TaskStatus {
    type Error = TaskStatusError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "QUEUE" => Ok(Self::Queue),
            "SUCCESS" => Ok(Self::Success),
            "FAILED" => Ok(Self::Failed),
            "DLQ" => Ok(Self::Dlq),
            _ => Err(TaskStatusError(value)),
        }
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct TaskCreate {
    pub payload: Value,
    pub registry_name: String,
    pub webhook_url: String,
    pub status: TaskStatus,
}
#[derive(Debug, Serialize, Clone)]
pub struct TaskDetail {
    pub registry_name: String,
    pub id: String,
    pub webhook_url: String,
    pub status: TaskStatus,
    pub created_at: String,
}

impl TaskDetail {
    pub fn change_status(&mut self, status: TaskStatus) {
        self.status = status
    }
}

#[derive(Debug, FromRow, Clone)]
pub struct TaskDetailModel {
    pub registry_name: String,
    pub id: String,
    pub webhook_url: String,
    #[sqlx(try_from = "String")]
    pub status: TaskStatus,
    pub created_at: DateTime<chrono::Utc>,
}

impl From<TaskDetailModel> for TaskDetail {
    fn from(value: TaskDetailModel) -> Self {
        Self {
            registry_name: value.registry_name,
            id: value.id,
            webhook_url: value.webhook_url,
            created_at: value.created_at.to_string(),
            status: value.status,
        }
    }
}

fn routing_key_for(registry_name: &str) -> anyhow::Result<&'static str> {
    match registry_name {
        "email_worker" => Ok("email_route"),
        "export_worker" => Ok("export_route"),
        worker => anyhow::bail!("unknown worker: {worker}"),
    }
}
impl TaskUsecase {
    pub fn new(database: Arc<Database>, publisher: Arc<dyn Publisher>) -> Self {
        Self {
            database,
            publisher,
        }
    }

    pub async fn update_task(&self, task: &TaskDetail) -> anyhow::Result<String> {
        tracing::debug!("update task");
        let mut tx = self.database.client.begin().await?;
        let query = format!("UPDATE {} set status = $1 where id = $2", TABLE_NAME);
        sqlx::query(&query)
            .bind(&task.status.to_string())
            .bind(&task.id.clone())
            .execute(&mut *tx)
            .await
            .context("create task ")?;

        tx.commit().await?;
        Ok(task.id.clone())
    }
    pub async fn detail_task(&self, id: String) -> anyhow::Result<TaskDetail> {
        let query = format!(
            "SELECT registry_name, webhook_url, status, created_at, id from {} where id = $1 ",
            TABLE_NAME
        );

        let fetch = sqlx::query_as::<_, TaskDetailModel>(&query)
            .bind(id)
            .fetch_one(&self.database.client)
            .await
            .context("fetch task detail")?;

        Ok(fetch.into())
    }
    pub async fn retry_task(&self, id: String, attempt: u8) -> anyhow::Result<()> {
        let mut tx = self.database.client.begin().await?;

        let query = format!("UPDATE {} set retry_count = $1 where id=$2", TABLE_NAME);

        sqlx::query(&query)
            .bind(attempt as i32)
            .bind(id)
            .execute(&mut *tx)
            .await
            .context("Failed update retry task")?;

        tx.commit().await?;

        Ok(())
    }
    pub async fn create_task(&self, task: &TaskCreate) -> anyhow::Result<String> {
        let routing_key = routing_key_for(&task.registry_name)?;

        let mut tx = self
            .database
            .client
            .begin()
            .await
            .context("starting transcation to create task")?;

        let query = format!(
            "INSERT INTO {} (payload, registry_name, webhook_url, status) VALUES ($1, $2, $3, $4) RETURNING id",
            TABLE_NAME
        );

        let inserted_id: String = sqlx::query_scalar(&query)
            .bind(&task.payload)
            .bind(&task.registry_name)
            .bind(&task.webhook_url)
            .bind(&task.status.to_string())
            .fetch_one(&mut *tx)
            .await
            .context("create task ")?;

        tx.commit().await.context("commited task")?;

        let payload = PayloadPublisher {
            registry_name: task.registry_name.clone(),
            task_id: inserted_id.clone(),
            payload: task.payload.clone(),
        };

        self.publisher
            .as_ref()
            .publish(
                Some(&payload),
                Some(routing_key.into()),
                Some("task_forge".into()),
            )
            .await
            .context("failed into publish task forge")?;
        Ok(inserted_id)
    }
}
