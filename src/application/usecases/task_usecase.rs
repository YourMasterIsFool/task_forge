// task design has 3 task, create, detail and revoke

// so the design for reability
//
// detail for detail task has ben success or not
// create task
// and revoke task

use std::sync::Arc;

use axum::http::StatusCode;
use serde::Deserialize;

use crate::{
    config::database::Database,
    core::publisher::{PayloadPublisher, Publisher},
    domain::{
        entities::task_entity::{TaskEntity, TaskStatus},
        repositories::task_repository::TaskRepository,
    },
    utils::error::AppError,
};

#[derive(Clone)]
pub struct TaskUsecase {
    database: Arc<Database>,
    publisher: Arc<dyn Publisher>,
    repo: Arc<dyn TaskRepository>,
}
#[derive(Deserialize, Debug, Clone)]
pub struct TaskCreateUsecaseType {
    pub payload: serde_json::Value,
    pub registry_name: String,
    pub webhook_url: String,
    pub status: TaskStatus,
}
impl From<TaskCreateUsecaseType> for crate::domain::entities::task_entity::TaskCreateEntity {
    fn from(value: TaskCreateUsecaseType) -> Self {
        Self {
            payload: value.payload,
            registry_name: value.registry_name,
            status: value.status,
            webhook_url: value.webhook_url,
        }
    }
}

impl From<TaskEntity> for UpdateTaskUsecaseType {
    fn from(value: TaskEntity) -> Self {
        Self {
            payload: None,
            registry_name: Some(value.registry_name),
            status: Some(value.status),
            webhook_url: Some(value.webhook_url),
        }
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct UpdateTaskUsecaseType {
    pub payload: Option<serde_json::Value>,
    pub registry_name: Option<String>,
    pub webhook_url: Option<String>,
    pub status: Option<TaskStatus>,
}

fn routing_key_for(registry_name: &str) -> anyhow::Result<&'static str> {
    match registry_name {
        "email_worker" => Ok("email_route"),
        "export_worker" => Ok("export_route"),
        worker => anyhow::bail!("unknown worker: {worker}"),
    }
}
impl TaskUsecase {
    pub fn new(
        database: Arc<Database>,
        publisher: Arc<dyn Publisher>,
        repo: Arc<dyn TaskRepository>,
    ) -> Self {
        Self {
            database,
            publisher,
            repo,
        }
    }

    pub async fn update_task(
        &self,
        id: String,
        task: UpdateTaskUsecaseType,
    ) -> Result<String, AppError> {
        let mut detail = self.detail_task(id).await?;

        if let Some(val) = task.webhook_url {
            detail.webhook_url = val;
        }

        if let Some(val) = task.registry_name {
            detail.registry_name = val;
        }

        if let Some(val) = task.status {
            detail.status = val;
        }

        self.repo
            .update_task(&detail)
            .await
            .map_err(|err| AppError::InternalServerError(err.to_string()))?;

        Ok(detail.id)
    }
    pub async fn detail_task(&self, id: String) -> Result<TaskEntity, AppError> {
        let repo =
            self.repo
                .as_ref()
                .detail_task(id)
                .await
                .map_err(|err| AppError::HttpException {
                    exception: "TASK_NOT_FOUND".into(),
                    message: err.to_string(),
                    code: StatusCode::NOT_FOUND.as_u16(),
                })?;

        Ok(repo)
    }
    pub async fn retry_task(&self, id: String, attempt: u8) -> Result<(), AppError> {
        self.repo
            .as_ref()
            .retry_task(id, attempt)
            .await
            .map_err(|err| AppError::InternalServerError(err.to_string()))?;
        Ok(())
    }
    pub async fn create_task(&self, task: TaskCreateUsecaseType) -> Result<String, AppError> {
        let routing_key =
            routing_key_for(&task.registry_name).map_err(|err| AppError::HttpException {
                exception: "UNKNOWN_WORKER".into(),
                message: err.to_string(),
                code: StatusCode::BAD_REQUEST.as_u16(),
            })?;
        let task = task.into();
        let inserted_id = self
            .repo
            .create_task(&task)
            .await
            .map_err(|err| AppError::InternalServerError(err.to_string()))?;

        let payload = PayloadPublisher {
            task_id: inserted_id.clone(),
            registry_name: task.registry_name,
            payload: task.payload,
        };
        self.publisher
            .publish(Some(&payload), Some(routing_key.into()), None)
            .await
            .map_err(|err| AppError::InternalServerError(err.to_string()))?;

        Ok(inserted_id)
    }
}
