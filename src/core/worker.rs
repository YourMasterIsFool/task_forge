// create modular worker trait from consume and publish by registry name
//

use std::sync::Arc;

use serde::{Deserialize, Serialize};

#[derive(Clone)]
pub struct WorkerSpec {
    pub routing_key: String,
    pub queue: String,
    pub consumer: String,
    pub concurency: u8,
    pub max_in_flight: u16,
    pub registry_name: String,
    pub handler: Arc<dyn WorkerHandler>,
}
#[derive(Clone, Deserialize, Serialize, Debug)]
pub struct WorkerPayload {
    pub registry_name: String,
    pub task_id: String,
    pub payload: serde_json::Value,
}
#[async_trait::async_trait]
pub trait WorkerHandler: Send + Sync {
    async fn run(&self, payload: &WorkerPayload) -> anyhow::Result<()>;
}
