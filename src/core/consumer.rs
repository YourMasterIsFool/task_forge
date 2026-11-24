use std::{collections::HashMap, sync::Arc};

use anyhow::anyhow;

use crate::{core::worker::WorkerHandler, utils::error::AppError};

// for consumer
pub struct ConsumerRegistry {
    pub registry: HashMap<String, Arc<dyn WorkerHandler>>,
}

impl ConsumerRegistry {
    pub fn new() -> Self {
        Self {
            registry: HashMap::new(),
        }
    }

    pub fn register(&mut self, name: &str, handler: Arc<dyn WorkerHandler>) -> anyhow::Result<()> {
        if self.get(name).is_some() {
            return Err(anyhow!("worker already registered: {name}"));
        }

        self.registry.insert(name.into(), handler);
        Ok(())
    }
    pub fn get(&self, name: &str) -> Option<Arc<dyn WorkerHandler>> {
        let handler = self.registry.get(name).cloned();
        handler
    }
}
#[async_trait::async_trait]
pub trait Consumer {
    async fn consume(
        &self,
        handler_name: &str,
        routing_key: &str,
        queue: &str,
        consumer: &str,
        max_in_flight: u16,
        handler: Arc<ConsumerRegistry>,
    ) -> anyhow::Result<()>;
}
