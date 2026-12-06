use std::{
    env,
    fmt::Display,
    num::{NonZeroU8, NonZeroU16, NonZeroU32},
    str::FromStr,
};

use anyhow::{Context, Result};

use dotenvy::dotenv;

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub database_max_connections: NonZeroU32,
    pub migration_database_url: String,
    pub host: String,
    pub port: String,
    pub rabbit_mq_url: String,
    pub rabbitmq_exchange: String,
    pub email_worker_consumers: NonZeroU8,
    pub email_worker_max_in_flight: NonZeroU16,
    pub task_worker_consumers: NonZeroU8,
    pub task_worker_max_in_flight: NonZeroU16,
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
        let migration_database_url = match env::var("MIGRATION_DATABASE_URL") {
            Ok(url) => url,
            Err(env::VarError::NotPresent) => database_url.clone(),
            Err(err) => return Err(err).context("failed to read MIGRATION_DATABASE_URL"),
        };
        Ok(Self {
            database_url,
            database_max_connections: positive_setting("DATABASE_MAX_CONNECTIONS", "50")?,
            migration_database_url,
            host,
            port,
            rabbit_mq_url,
            rabbitmq_exchange,
            email_worker_consumers: positive_setting("EMAIL_WORKER_CONSUMERS", "2")?,
            email_worker_max_in_flight: positive_setting("EMAIL_WORKER_MAX_IN_FLIGHT", "32")?,
            task_worker_consumers: positive_setting("TASK_WORKER_CONSUMERS", "2")?,
            task_worker_max_in_flight: positive_setting("TASK_WORKER_MAX_IN_FLIGHT", "32")?,
        })
    }
}

fn parse_positive_setting<T: FromStr>(name: &str, value: &str) -> Result<T>
where
    T::Err: Display,
{
    value.parse().map_err(|err| {
        anyhow::anyhow!(
            "invalid {name}={value:?}: {err}; use a positive integer within the supported range"
        )
    })
}

fn positive_setting<T: FromStr>(name: &str, default: &str) -> Result<T>
where
    T::Err: Display,
{
    let value = match env::var(name) {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => default.to_owned(),
        Err(err) => return Err(err).with_context(|| format!("failed to read {name}")),
    };
    parse_positive_setting(name, &value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positive_settings_require_values_within_range() {
        assert_eq!(
            parse_positive_setting::<NonZeroU8>("CONSUMERS", "2")
                .unwrap()
                .get(),
            2
        );
        assert_eq!(
            parse_positive_setting::<NonZeroU16>("IN_FLIGHT", "32")
                .unwrap()
                .get(),
            32
        );
        assert_eq!(
            parse_positive_setting::<NonZeroU32>("DATABASE_MAX_CONNECTIONS", "50")
                .unwrap()
                .get(),
            50
        );
        for value in ["0", "-1", "invalid", "4294967296"] {
            assert!(
                parse_positive_setting::<NonZeroU32>("DATABASE_MAX_CONNECTIONS", value).is_err()
            );
        }
        for value in ["0", "-1", "invalid", "256"] {
            assert!(parse_positive_setting::<NonZeroU8>("CONSUMERS", value).is_err());
        }
        for value in ["0", "65536", "invalid"] {
            assert!(parse_positive_setting::<NonZeroU16>("IN_FLIGHT", value).is_err());
        }
    }
}
