use anyhow::Context;
use std::{any, sync::Arc, thread, time::Duration};

use tokio::task::JoinSet;

use crate::{
    app_state::AppState,
    application::usecases::usecases::Usecases,
    config::{config::Config, database::Database},
    core::{
        consumer::{Consumer, ConsumerRegistry},
        publisher::Publisher,
        worker::WorkerSpec,
    },
    infra::{
        persistence::repositories::task_repo_impl::TaskRepoImpl,
        rabbit_mq::{self, Rabbitmq},
    },
    metrics::AppMetrics,
    presentation::http::router::MainRouter,
    repositories::Repositories,
    utils::worker_retry::WorkerRetry,
    workers::{email::EmailWorker, task::TaskWorker},
};

// create  repositories struct

pub async fn generate_worker(
    rabit_publisher: Arc<dyn Publisher>,
    rabbit_mq: Arc<Rabbitmq>,
    usecases: Arc<Usecases>,
    config: Config,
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
            concurency: config.email_worker_consumers.get(),
            max_in_flight: config.email_worker_max_in_flight.get(),
            routing_key: "email_route".into(),
            consumer: "email_consumer".into(),
            queue: "email_jobs".into(),
            registry_name: "email_worker".into(),
            handler: email_worker,
        },
        WorkerSpec {
            concurency: config.task_worker_consumers.get(),
            max_in_flight: config.task_worker_max_in_flight.get(),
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
            let max_in_flight = worker.max_in_flight;
            let registry = arc_registry.clone();
            tasks.spawn(async move {
                tracing::info!(
                    worker = %registry_name,
                    consumer = %consumer,

                    queue = %queue,
                    max_in_flight,
                    "consumer started"
                );
                let result = rabit
                    .consume(
                        &registry_name,
                        &routing_key,
                        &queue,
                        &consumer,
                        max_in_flight,
                        registry,
                    )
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
    let config = Config::new().context("failed to initialize config")?;

    // let init database
    let migration_database =
        Database::new(&config.migration_database_url, std::num::NonZeroU32::MIN)
            .await
            .context("failed to connect to migration database")?;
    sqlx::migrate!("./migrations")
        .run(&migration_database.client)
        .await
        .context("Failed run database migrations")?;
    migration_database.client.close().await;

    let database = Database::new(&config.database_url, config.database_max_connections)
        .await
        .context("failed to connect to application database")?;

    // let init handler
    //

    let database_arc = Arc::new(database);
    let rabbit = Arc::new(Rabbitmq::new(&config).await?);

    let rabbit_publiser: Arc<dyn Publisher> = rabbit.clone();

    let repositories = Arc::new(Repositories::new(database_arc.clone()));
    let usecase = Arc::new(Usecases::new(
        Arc::clone(&database_arc),
        Arc::clone(&rabbit_publiser),
        Arc::clone(&repositories),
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
        config,
    ));

    tokio::select! {
        result = axum::serve(listener, app.init_router()) => result?,
        result = worker_task => result??,
    }

    Ok(())
}
