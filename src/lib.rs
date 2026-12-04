#![doc = include_str!("../README.md")]
#![allow(clippy::module_name_repetitions)]

mod commands;
mod config;
pub mod events;
mod http;
mod listeners;
mod options;
mod payload;
mod provider;
mod query_input;
mod queue;
pub mod repositories;
mod store;
pub mod supervisor;

use laravel::config::queue::ConnectionConfig;
use serde_json::Value;

pub use config::{AutoScalingStrategy, Balance, HorizonConfig, SupervisorConfig, Trim, TrimSnapshots};
pub use http::{AuthUsing, Authenticate, check, csp_nonce};
pub use options::{ProvisioningPlan, SupervisorOptions};
pub use payload::{JobPayload, TagsUsing, silence_jobs, silence_jobs_in, silenced_job_names};
pub use provider::HorizonServiceProvider;
pub use queue::{HorizonJob, HorizonRedisQueue};

use crate::repositories::jobs::JobRepository;

/// The spawner of worker processes: the current application's provider's, or
/// [`supervisor::process_spawner`].
pub(crate) fn spawner() -> supervisor::Spawner {
    payload::runtime()
        .and_then(|runtime| runtime.spawner.clone())
        .unwrap_or_else(supervisor::process_spawner)
}

/// Whether Horizon records the jobs of the queue connection `connection`: those using the
/// `redis` driver, which Horizon replaces.
#[must_use]
pub fn is_recording(connection: &str) -> bool {
    laravel::context::Context::current().is_some()
        && matches!(
            laravel::config().queue.connections.get(connection),
            Some(ConnectionConfig::Redis(_))
        )
}

/// Horizon's driver for the Redis queue connection `connection`.
fn driver(connection: &str) -> laravel::Result<HorizonRedisQueue> {
    let Some(ConnectionConfig::Redis(redis)) = laravel::config().queue.connections.get(connection).cloned() else {
        return Err(laravel::Error::msg(format!(
            "queue connection `{connection}` isn't a Redis connection"
        )));
    };
    let config = config::current();
    HorizonRedisQueue::from_config(
        connection,
        &redis,
        laravel::redis::connection(&redis.connection)?,
        laravel::redis::connection(&config.use_connection)?,
        config,
        config::prefix(),
    )
}

/// Deletes every job on `connection`'s `queue`, and returns how many it deleted.
pub(crate) async fn clear_queue(connection: &str, queue: &str) -> laravel::Result<u64> {
    use laravel::queue::Driver as _;
    driver(connection)?.clear(queue).await
}

/// Pushes the failed job `id` again under a new ID, and records the retry on it:
/// `RetryFailedJob`. Does nothing when no failed job has the ID.
///
/// # Errors
///
/// Fails when Redis does, or the job's connection isn't a Redis connection.
pub async fn retry_failed_job(id: &str) -> laravel::Result<()> {
    use laravel::queue::Driver as _;

    let jobs = JobRepository::current()?;
    let Some(job) = jobs.find_failed(id).await? else {
        return Ok(());
    };
    let text = |key: &str| job.get(key).and_then(Value::as_str).unwrap_or_default().to_owned();
    let mut payload = JobPayload::new(text("payload"));
    let retry_id = laravel::str::uuid7().to_string();
    payload.set([
        ("id", Value::String(retry_id.clone())),
        ("attempts", Value::from(0)),
        ("retry_of", Value::String(id.to_owned())),
        ("dispatched_at", Value::from(store::now())),
    ]);
    payload.decoded.remove("uuid");
    payload.set([]);
    driver(&text("connection"))?
        .push(&text("queue"), payload.value, std::time::Duration::ZERO)
        .await?;
    jobs.store_retry_reference(id, &retry_id).await
}
