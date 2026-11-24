use crate::domain::entities::task_entity::TaskCreateEntity;
use crate::domain::entities::task_entity::TaskEntity;

#[async_trait::async_trait]
pub trait TaskRepository: Send + Sync {
    async fn update_task(&self, task: &TaskEntity) -> anyhow::Result<String>;
    async fn detail_task(&self, id: String) -> anyhow::Result<TaskEntity>;
    async fn retry_task(&self, id: String, attempt: u8) -> anyhow::Result<()>;
    async fn create_task(&self, taks: &TaskCreateEntity) -> anyhow::Result<String>;
}
