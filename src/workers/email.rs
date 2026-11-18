use std::sync::Arc;

use serde_json::json;
use tokio::time::{Duration, sleep};

use crate::core::{
    consumer::Consumer,
    publisher::{self, PayloadPublisher, Publisher},
    worker::{WorkerHandler, WorkerPayload},
};

pub struct EmailWorker {
    publisher: Arc<dyn Publisher>,
}

impl EmailWorker {
    pub fn new(publisher: Arc<dyn Publisher>) -> Self {
        tracing::info!("init email worker");
        Self { publisher }
    }
}

#[async_trait::async_trait]
impl WorkerHandler for EmailWorker {
    async fn run(&self, worker_payload: &WorkerPayload) -> anyhow::Result<()> {
        let publisher = self.publisher.clone();
        sleep(Duration::from_secs(6)).await;
        let payload = PayloadPublisher {
            registry_name: "task_forge".into(),
            payload: json!({
                "status": "success"
            }),
            task_id: worker_payload.task_id.clone(),
        };
        publisher
            .as_ref()
            .publish(
                Some(&payload),
                Some("task_forge_route".into()),
                Some("task_forge".into()),
            )
            .await?;
        Ok(())
    }
}
