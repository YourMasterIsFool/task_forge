use std::{any, sync::Arc, thread, time::Duration};
use anyhow::Context;

use tokio::task::JoinSet;

use crate::{
    app_state::AppState,
    config::{config::Config, database::Database},
    core::{
        consumer::{Consumer, ConsumerRegistry},
        publisher::Publisher,
        worker::WorkerSpec,
    },
    infra::rabbit_mq::{self, Rabbitmq},
    routes::router::MainRouter,
    usecase::usecases::Usecases,
    utils::worker_retry::WorkerRetry,
    metrics::AppMetrics,
    workers::{email::EmailWorker, task::TaskWorker},
};

pub async fn generate_worker(
    rabit_publisher: Arc<dyn Publisher>,
    rabbit_mq: Arc<Rabbitmq>,
    usecases: Arc<Usecases>,
) -> anyhow::Result<()> {
    tracing::info!("generate worker");
    let email_worker = Arc::new(EmailWorker::new(rabit_publisher.clone()));
    let worker_retry = Arc::new(WorkerRetry {
        duration: Duration::from_secs(1),
        max_retry_count: 3,
    });
    let task_forge_worker = Arc::new(TaskWorker::new(usecases.clone(), worker_retry.clone()));

    let mut registry_handler = ConsumerRegistry::new();

    let mut tasks = JoinSet::new();

    let worker_specs: Vec<WorkerSpec> = vec![
        WorkerSpec {
            concurency: 3,
            routing_key: "email_route".into(),
            consumer: "email_consumer".into(),
            queue: "email_jobs".into(),
            registry_name: "email_worker".into(),
            handler: email_worker,
        },
        WorkerSpec {
            concurency: 3,
            routing_key: "task_forge_route".into(),
            consumer: "task_forge_consumer".into(),
            queue: "task_forge_jobs".into(),
            registry_name: "task_forge".into(),
            handler: task_forge_worker,
        },
    ];

    // initialize registry first

    for worker in worker_specs.iter() {
        if let Err(err) = registry_handler.register(&worker.registry_name, worker.handler.clone()) {
            tracing::error!("error registry worker  {}", worker.registry_name);
        }
    }

    let arc_registry = Arc::new(registry_handler);

    for worker in worker_specs {
        for concurency in 0..worker.concurency {
            let rabit = rabbit_mq.clone();
            let registry_name = worker.registry_name.clone();
            let consumer = format!("{}-{}", worker.consumer.clone(), concurency);
            let routing_key = worker.routing_key.clone();
            let queue = worker.queue.clone();
            let registry = arc_registry.clone();
            tasks.spawn(async move {
                tracing::info!(
                    worker = %registry_name,
                    consumer = %consumer,

                    queue = %queue,
                    "consumer started"
                );
                let result = rabit
                    .consume(&registry_name, &routing_key, &queue, &consumer, registry)
                    .await;

                match &result {
                    Err(err) => tracing::error!(
                        worker = %registry_name,
                        consumer = %consumer,
                        error = %err,
                        "consumer failed"
                    ),
                    Ok(()) => tracing::warn!(
                        worker = %registry_name,
                        consumer = %consumer,
                        "consumer stopped"
                    ),
                }

                result
            });
        }
    }

    while let Some(result) = tasks.join_next().await {
        result??;
    }

    Ok(())
}
pub async fn boostrap() -> anyhow::Result<()> {
    // init config
    let config = Config::new().expect("Failed Init config");

    // let init database
    let database = Database::new(&config.database_url)
        .await
        .expect("Failed init database");
    sqlx::migrate!("./migrations")
        .run(&database.client)
        .await
        .context("Failed run database migrations")?;

    // let init handler
    //

    let database_arc = Arc::new(database);
    let rabbit = Arc::new(Rabbitmq::new(&config).await?);

    let rabbit_publiser: Arc<dyn Publisher> = rabbit.clone();

    let usecase = Arc::new(Usecases::new(
        Arc::clone(&database_arc),
        Arc::clone(&rabbit_publiser),
    ));
    let metrics = Arc::new(AppMetrics::new()?);
    let app_state = Arc::new(AppState {
        usecases: usecase.clone(),
        metrics,
    });

    let app = MainRouter::new(app_state.clone());

    let host = format!("{}:{}", config.host, config.port);
    let listener = tokio::net::TcpListener::bind(host.clone()).await?;

    // generate worker consumer
    tracing::info!("service listening on http://{}", host);

    let worker_task = tokio::spawn(generate_worker(
        rabbit_publiser.clone(),
        rabbit.clone(),
        usecase.clone(),
    ));

    tokio::select! {
        result = axum::serve(listener, app.init_router()) => result?,
        result = worker_task => result??,
    }

    Ok(())
}
