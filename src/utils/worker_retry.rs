use std::process::Output;
use std::time::Duration;

use std::ops::{Fn, FnMut};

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
    ) -> anyhow::Result<()>
    where
        Worker: FnMut() -> WorkerFuture,
        WorkerFuture: Future<Output = anyhow::Result<()>>,
        Retry: Fn(u8) -> RetryFuture,
        RetryFuture: Future<Output = anyhow::Result<()>>,
    {
        let max_attemps = self.max_retry_count + 1;

        for attemp in 1..=max_attemps {
            match worker().await {
                Ok((val)) => return Ok(()),
                Err(err) if attemp == max_attemps => return Err(err),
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
