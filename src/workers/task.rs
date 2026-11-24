use std::sync::Arc;

use anyhow::anyhow;

use crate::{
    application::usecases::usecases::Usecases,
    core::{
        publisher::Publisher,
        worker::{WorkerHandler, WorkerPayload},
    },
    domain::entities::task_entity::TaskStatus,
    utils::worker_retry::WorkerRetry,
};

pub struct TaskWorker {
    usecases: Arc<Usecases>,
    worker_retry: Arc<WorkerRetry>,
}

impl TaskWorker {
    pub fn new(usecases: Arc<Usecases>, worker_retry: Arc<WorkerRetry>) -> Self {
        tracing::info!("init Task worker");
        Self {
            usecases,
            worker_retry,
        }
    }
}

#[async_trait::async_trait]
impl WorkerHandler for TaskWorker {
    async fn run(&self, payload: &WorkerPayload) -> anyhow::Result<()> {
        let task_uc = self.usecases.task.clone();
        let task_id = payload.task_id.clone();
        let detail = task_uc.detail_task(task_id.clone()).await?;

        if !matches!(detail.status, TaskStatus::Queue) {
            return Ok(());
        }

        let update_usecase = task_uc.clone();
        let task = detail.clone();
        let worker = move || {
            let usecase = update_usecase.clone();
            let mut task = task.clone();

            task.webhook_url = "change into".into();
            async move {
                usecase
                    .update_task(task.id.clone(), task.into())
                    .await
                    .map(|_| ())
            }
        };

        let retry_usecase = task_uc.clone();
        let retry_func = move |attempt: u8| {
            let usecase = retry_usecase.clone();
            let task_id = task_id.clone();
            async move { usecase.retry_task(task_id, attempt).await }
        };

        let handle = self.worker_retry.run(worker, retry_func).await;

        match handle {
            Ok(()) => {
                let mut task = detail.clone();
                task.change_status(TaskStatus::Success);

                task_uc.update_task(task.id.clone(), task.into()).await?;
                Ok(())
            }
            Err(err) => {
                let mut task = detail.clone();

                task.change_status(TaskStatus::Dlq);
                task_uc.update_task(task.id.clone(), task.into()).await?;
                Err(anyhow!(err.to_string()))
            }
        }
    }
}
