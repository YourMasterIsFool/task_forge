use std::env;

use dotenvy::dotenv;

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub host: String,
    pub port: String,
    pub rabbit_mq_url: String,
    pub rabbitmq_exchange: String,
}

impl Config {
    pub fn new() -> anyhow::Result<Self> {
        dotenv().ok();
        let port: String = env::var("PORT").expect("ERROR PORT ENV NOT DEFINED");
        let host: String = env::var("HOST").expect("HOST NOT DEFINED");
        let rabbit_mq_url = env::var("RABBIT_MQ_URL").expect("RABBIT_MQ_URL NOT DEFINED");
        let rabbitmq_exchange =
            env::var("RABBIT_MQ_EXCHANGE").expect("RABBIT_MQ_EXCHANGE NOT DEFINED");
        let database_url = env::var("DATABASE_URL").expect("DATABASE_URL NOT DEFINED");
        Ok(Self {
            database_url,
            host,
            port,
            rabbit_mq_url,
            rabbitmq_exchange,
        })
    }
}
