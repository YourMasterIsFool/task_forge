use chrono::DateTime;
use sqlx::prelude::FromRow;

use crate::domain::entities::task_entity::{TaskEntity, TaskStatus};

#[derive(Debug, FromRow, Clone)]
pub struct TaskDetailModel {
    pub registry_name: String,
    pub id: String,
    pub webhook_url: String,
    #[sqlx(try_from = "String")]
    pub status: TaskStatus,
    pub created_at: DateTime<chrono::Utc>,
}

impl From<TaskDetailModel> for TaskEntity {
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
