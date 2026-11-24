use std::process::Output;
use std::time::Duration;

use std::ops::{Fn, FnMut};

use crate::utils::error::AppError;

pub struct WorkerRetry {
    pub max_retry_count: u8,
    pub duration: Duration,
}
//
impl WorkerRetry {
    // jadi designnya gini (for retry, when failed)
    //
    pub async fn run<Worker, WorkerFuture, Retry, RetryFuture>(
        &self,
        mut worker: Worker,
        mut retry: Retry,
    ) -> Result<(), AppError>
    where
        Worker: FnMut() -> WorkerFuture,
        WorkerFuture: Future<Output = Result<(), AppError>>,
        Retry: Fn(u8) -> RetryFuture,
        RetryFuture: Future<Output = Result<(), AppError>>,
    {
        let max_attemps = self.max_retry_count + 1;

        for attemp in 1..=max_attemps {
            match worker().await {
                Ok((val)) => return Ok(()),
                Err(err) if attemp == max_attemps => {
                    return Err(AppError::HttpException {
                        exception: "MAX_RETRY_COUNT".into(),
                        message: err.to_string(),
                        code: 400,
                    });
                }
                Err(err) => {
                    tracing::warn!(attemp, max_attemps, "worker failed,retrying");

                    retry(attemp).await;
                    tokio::time::sleep(self.duration).await;
                }
            }
        }

        Ok(())
    }
}
