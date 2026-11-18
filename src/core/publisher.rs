use lapin::{protocol::exchange, types::LongString};
use serde::Serialize;

#[derive(Serialize)]
pub struct PayloadPublisher {
    pub registry_name: String,
    pub task_id: String,
    pub payload: serde_json::Value,
}

#[async_trait::async_trait]
pub trait Publisher: Send + Sync {
    // Publisher
    // steam/exchange
    // routingkey ?
    // payload
    async fn publish(
        &self,
        payload: Option<&PayloadPublisher>,
        stream: Option<String>,
        exchange: Option<String>,
    ) -> anyhow::Result<()>;
}
