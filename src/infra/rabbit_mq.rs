use std::sync::Arc;

use anyhow::{Context, anyhow};
use futures_lite::StreamExt;
use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties,
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, BasicQosOptions,
        BasicRejectOptions, ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
    },
    protocol::basic::Consume,
    types::FieldTable,
};
use tokio::task::JoinSet;
use tracing::instrument;

use crate::{
    config::config::Config,
    core::{
        consumer::{self, Consumer, ConsumerRegistry},
        publisher::{PayloadPublisher, Publisher},
        worker::WorkerPayload,
    },
    utils::error::AppError,
};

// define rabbit mq
pub struct Rabbitmq {
    pub publisher_channel: Channel,
    pub consumer_connection: Connection,
    pub exchange: String,
}

impl Rabbitmq {
    #[instrument(level = "debug", fields(rabbit_mq_url = %config.rabbit_mq_url, rabbit_mq_exchange = %config.rabbitmq_exchange))]
    pub async fn new(config: &Config) -> anyhow::Result<Self> {
        let publisher_connection = Connection::connect(
            &config.rabbit_mq_url,
            ConnectionProperties {
                ..Default::default()
            },
        )
        .await
        .context("initialize publisher connection rabbit mq")?;

        let publisher_channel = publisher_connection
            .create_channel()
            .await
            .context("rabbit mq create publisher channel")?;

        let consumer_connection = Connection::connect(
            &config.rabbit_mq_url,
            ConnectionProperties {
                ..Default::default()
            },
        )
        .await
        .context("initialize consumer connection rabbit mq")?;

        let exchange = &config.rabbitmq_exchange;
        // create exchange first
        publisher_channel
            .exchange_declare(
                exchange,
                lapin::ExchangeKind::Direct,
                ExchangeDeclareOptions::default(),
                FieldTable::default(),
            )
            .await
            .context("initialize exchange ")?;

        Ok(Self {
            publisher_channel,
            consumer_connection,
            exchange: config.rabbitmq_exchange.clone(),
        })
    }
}

#[async_trait::async_trait]
impl Publisher for Rabbitmq {
    async fn publish(
        &self,
        payload: Option<&PayloadPublisher>,
        stream: Option<String>,
        exchange: Option<String>,
    ) -> anyhow::Result<()> {
        tracing::debug!("publish rabbit mq");
        // format payload into serde_json::to_vec
        let mut rabbit_mq_payload: Vec<u8> = vec![];
        if let Some(payload) = payload {
            rabbit_mq_payload = serde_json::to_vec(payload).unwrap_or_else(|_| vec![]);
        }

        // check stream/routing_key null

        let routing_key = stream.unwrap_or("default".into());
        let exchange = exchange.unwrap_or_else(|| self.exchange.clone());

        self.publisher_channel
            .basic_publish(
                &exchange,
                &routing_key,
                BasicPublishOptions::default(),
                &rabbit_mq_payload,
                BasicProperties::default(),
            )
            .await
            .context(format!(
                "publish into exchange {} and routing_key {}",
                exchange, routing_key
            ))?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl Consumer for Rabbitmq {
    // define consume
    async fn consume(
        &self,
        handler_name: &str,
        routing_key: &str,
        queue: &str,
        consumer: &str,
        max_in_flight: u16,
        handler: Arc<ConsumerRegistry>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(max_in_flight > 0, "max_in_flight must be greater than zero");
        let handler = handler
            .get(handler_name)
            .ok_or_else(|| anyhow!("worker is not registered: {handler_name}"))?;
        let channel = self
            .consumer_connection
            .create_channel()
            .await
            .context("rabbit mq create consumer channel")?;

        channel
            .basic_qos(max_in_flight, BasicQosOptions::default())
            .await
            .context("configure rabbit mq consumer prefetch")?;

        channel
            .queue_declare(
                queue,
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .context(format!("declare queue {queue}"))?;

        channel
            .queue_bind(
                queue,
                &self.exchange,
                routing_key,
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await?;

        // define consumer
        let mut consumer = channel
            .basic_consume(
                queue,
                consumer,
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await?;

        let mut tasks = JoinSet::new();
        let result: anyhow::Result<()> = async {
            loop {
                tokio::select! {
                    result = tasks.join_next(), if !tasks.is_empty() => {
                        if let Some(result) = result {
                            result.context("consumer task panicked")??;
                        }
                    }
                    delivery = consumer.next(), if tasks.len() < usize::from(max_in_flight) => {
                        let delivery = match delivery {
                            Some(delivery) => delivery.context("receive message")?,
                            None => anyhow::bail!("rabbit mq consumer stream closed"),
                        };
                        let handler = handler.clone();
                        let handler_name = handler_name.to_owned();
                        tasks.spawn(async move {
                            let worker_payload: WorkerPayload = match serde_json::from_slice(&delivery.data) {
                                Ok(payload) => payload,
                                Err(err) => {
                                    tracing::error!(worker = %handler_name, error = %err, "invalid worker payload");
                                    delivery.reject(BasicRejectOptions { requeue: false }).await?;
                                    return Ok::<(), anyhow::Error>(());
                                }
                            };

                            tracing::debug!(worker = %handler_name, task_id = %worker_payload.task_id, "processing worker task");
                            match handler.run(&worker_payload).await {
                                Ok(()) => delivery.ack(BasicAckOptions::default()).await?,
                                Err(err) => {
                                    tracing::error!(worker = %handler_name, error = %err, "worker failed");
                                    delivery.reject(BasicRejectOptions { requeue: true }).await?;
                                }
                            }
                            Ok(())
                        });
                    }
                }
            }
        }.await;

        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        if let Err(err) = channel.close(200, "consumer stopped").await {
            tracing::warn!(worker = %handler_name, error = %err, "failed to close consumer channel");
        }
        result
    }
}
