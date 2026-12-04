//! A port of the PHP package's feature and controller tests where they map: recording jobs as
//! they're pushed, run and failed, metrics and snapshots, tags and monitoring, retries, the
//! master supervisor's records, the dashboard and the commands.
//!
//! These tests need a Redis server: set `HORIZON_TEST_REDIS_URL`, such as
//! `redis://127.0.0.1:6379/15`. Without it they pass without running. Each test uses its own key
//! prefix and queue, so they may share the server.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use laravel::config::queue::FailedJobs;
use laravel::queue::{Queueable, job};
use laravel::testing::prelude::*;
use laravel_horizon::events::LongWaitDetected;
use laravel_horizon::repositories::jobs::JobRepository;
use laravel_horizon::repositories::metrics::MetricsRepository;
use laravel_horizon::supervisor::{MasterSupervisor, Spawner, WorkerHandle};
use laravel_horizon::{HorizonConfig, HorizonServiceProvider, SupervisorConfig, SupervisorOptions};
use serde_json::{Value, json};

#[derive(Queueable)]
pub struct SendInvoice {
    pub invoice_id: i64,
}

#[job]
impl SendInvoice {
    async fn handle(self) -> laravel::Result<()> {
        Ok(())
    }
}

#[derive(Queueable)]
pub struct ChargeCard {
    pub amount: i64,
}

#[job]
impl ChargeCard {
    async fn handle(self) -> laravel::Result<()> {
        Err(laravel::Error::msg("The card was declined"))
    }
}

fn redis_url() -> Option<String> {
    std::env::var("HORIZON_TEST_REDIS_URL")
        .ok()
        .filter(|url| !url.is_empty())
}

fn unique(name: &str) -> String {
    format!("{name}-{}", laravel::str::random(8).to_lowercase())
}

struct FakeWorker(Arc<AtomicBool>);

impl WorkerHandle for FakeWorker {
    fn pid(&self) -> Option<u32> {
        Some(4242)
    }
    fn is_running(&mut self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
    fn exited_successfully(&mut self) -> Option<bool> {
        (!self.is_running()).then_some(true)
    }
    fn terminate(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
    fn kill(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
    fn memory_usage(&self) -> Option<f64> {
        None
    }
}

fn fake_spawner() -> Spawner {
    Arc::new(|_: &SupervisorOptions| -> io::Result<Box<dyn WorkerHandle>> {
        Ok(Box::new(FakeWorker(Arc::new(AtomicBool::new(true)))))
    })
}

/// Sets the request's CSP nonce from an `x-csp-nonce` header, as an application's CSP middleware
/// would, with `laravel_horizon::csp_nonce` (`Horizon::cspNonce()`).
#[derive(Debug, Clone, Copy)]
struct CspNonce;

impl laravel::http::Middleware for CspNonce {
    async fn handle(
        &self,
        request: laravel::http::Request,
        next: laravel::http::Next,
    ) -> laravel::Result<laravel::http::Response> {
        if let Some(nonce) = request.header("x-csp-nonce") {
            laravel_horizon::csp_nonce(nonce.to_owned());
        }
        Ok(next.run(request).await)
    }
}

/// A second application in the same process, whose `auth()` callback allows other requests.
fn other_app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("APP_URL", "http://localhost"),
            ("APP_KEY", "base64:2fl+Ktvkfl+Fuz4Qp/A75G2RTiWVA/ZoKZvp6fiiM10="),
            ("CACHE_STORE", "memory"),
        ])
        .with_providers(|providers| {
            providers.add(
                HorizonServiceProvider::new()
                    .auth(|request| Box::pin(async move { request.headers.contains_key("x-other") })),
            );
        })
        .with_services(|app| {
            laravel_horizon::silence_jobs_in(app.config(), ["other::Registered"]);
        })
        .create()
}

fn app() -> Application {
    let url = redis_url().unwrap_or_else(|| "redis://127.0.0.1:6379/15".to_owned());
    let prefix = format!("{}:", unique("horizon-test"));
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("APP_URL", "http://localhost"),
            ("APP_NAME", "Rivervo"),
            ("APP_KEY", "base64:2fl+Ktvkfl+Fuz4Qp/A75G2RTiWVA/ZoKZvp6fiiM10="),
            ("CACHE_STORE", "memory"),
            ("QUEUE_CONNECTION", "redis"),
            ("REDIS_URL", url.as_str()),
            ("HORIZON_PREFIX", prefix.as_str()),
            ("HORIZON_NAME", "Billing"),
        ])
        .with_config(|config, _| {
            config.queue.failed = FailedJobs::Discard;
        })
        .with_providers(|providers| {
            providers.add(
                HorizonServiceProvider::new()
                    .auth(|request| Box::pin(async move { request.headers.contains_key("x-horizon") }))
                    .tags(|name, data| {
                        if name.ends_with("SendInvoice") {
                            vec![format!("invoice:{}", data["invoice_id"])]
                        } else {
                            Vec::new()
                        }
                    })
                    .spawn_workers_with(fake_spawner()),
            );
        })
        .with_middleware(|middleware, _| {
            middleware.append(CspNonce);
        })
        .create()
}

async fn api(app: &Application, path: &str) -> Value {
    let response = app.get(format!("/horizon/api/{path}")).header("x-horizon", "1").await;
    response.assert_ok();
    response.json()
}

async fn work(app: &Application, queue: &str) {
    app.command(&format!("queue:work redis --queue={queue} --stop-when-empty"))
        .await
        .assert_successful();
}

#[laravel::test(app = app)]
async fn records_pushed_and_completed_jobs_with_metrics(app: Application) -> laravel::Result<()> {
    if redis_url().is_none() {
        return Ok(());
    }
    let queue = unique("invoices");
    SendInvoice { invoice_id: 7 }.dispatch().on_queue(&queue).await?;

    let pending = api(&app, "jobs/pending").await;
    assert_eq!(pending["total"], 1);
    let job = &pending["jobs"][0];
    assert_eq!(job["status"], "pending");
    assert_eq!(job["connection"], "redis");
    assert_eq!(job["queue"], queue.as_str());
    assert_eq!(job["index"], 0);
    assert!(job["name"].as_str().unwrap().ends_with("SendInvoice"));
    assert_eq!(job["payload"]["tags"], json!(["invoice:7"]));
    assert_eq!(job["payload"]["type"], "job");
    assert!(job["payload"]["pushedAt"].is_string());
    let id = job["id"].as_str().unwrap().to_owned();

    work(&app, &queue).await;

    let completed = api(&app, "jobs/completed").await;
    assert_eq!(completed["total"], 1);
    assert_eq!(completed["jobs"][0]["id"], id.as_str());
    assert_eq!(completed["jobs"][0]["status"], "completed");
    assert!(completed["jobs"][0]["completed_at"].is_string());
    assert_eq!(api(&app, "jobs/pending").await["total"], 0);
    assert_eq!(api(&app, &format!("jobs/{id}")).await["status"], "completed");
    assert_eq!(api(&app, "jobs/nope").await, json!([]));

    let measured_jobs = api(&app, "metrics/jobs").await;
    let name = measured_jobs[0].as_str().unwrap().to_owned();
    assert!(name.ends_with("SendInvoice"));
    assert_eq!(api(&app, "metrics/queues").await, json!([queue]));
    let metrics = MetricsRepository::current()?;
    assert_eq!(metrics.throughput_for_queue(&queue).await?, 1);
    assert_eq!(metrics.throughput_for_job(&name).await?, 1);

    let stats = api(&app, "stats").await;
    assert_eq!(stats["recentJobs"], 1);
    assert_eq!(stats["failedJobs"], 0);
    assert_eq!(stats["jobsPerMinute"], 1.0);
    assert_eq!(stats["status"], "inactive");
    assert_eq!(stats["periods"], json!({ "failedJobs": 10080, "recentJobs": 60 }));

    app.command("horizon:snapshot")
        .await
        .assert_successful()
        .assert_error_output_contains("Metrics snapshot stored successfully.");
    let snapshots = api(&app, &format!("metrics/queues/{queue}")).await;
    assert_eq!(snapshots[0]["throughput"], 1);
    assert!(snapshots[0]["runtime"].is_number());
    assert_eq!(snapshots[0]["wait"], 0.0);
    assert_eq!(api(&app, &format!("metrics/jobs/{name}")).await[0]["throughput"], 1);
    // The snapshot starts the counts again...
    assert_eq!(metrics.throughput_for_queue(&queue).await?, 0);
    // A second snapshot within the lock's time does nothing...
    app.command("horizon:snapshot")
        .await
        .assert_successful()
        .assert_error_output_missing("Metrics snapshot stored successfully.");

    app.command("horizon:clear-metrics")
        .await
        .assert_successful()
        .assert_error_output_contains("Metrics cleared successfully.");
    assert_eq!(api(&app, "metrics/queues").await, json!([]));
    assert_eq!(api(&app, &format!("metrics/queues/{queue}")).await, json!([]));
    Ok(())
}

#[laravel::test(app = app)]
async fn records_failed_jobs_and_retries_them(app: Application) -> laravel::Result<()> {
    if redis_url().is_none() {
        return Ok(());
    }
    let queue = unique("payments");
    ChargeCard { amount: 100 }.dispatch().on_queue(&queue).await?;
    work(&app, &queue).await;

    let failed = api(&app, "jobs/failed").await;
    assert_eq!(failed["total"], 1);
    let job = &failed["jobs"][0];
    assert_eq!(job["status"], "failed");
    assert!(job["exception"].as_str().unwrap().contains("The card was declined"));
    assert_eq!(job["retried_by"], json!([]));
    assert_eq!(job["payload"]["attempts"], 1);
    let id = job["id"].as_str().unwrap().to_owned();
    assert_eq!(api(&app, "stats").await["failedJobs"], 1);
    assert_eq!(api(&app, &format!("jobs/failed/{id}")).await["id"], id.as_str());
    assert_eq!(api(&app, "jobs/completed").await["total"], 0);

    app.post(format!("/horizon/api/jobs/retry/{id}"))
        .header("x-horizon", "1")
        .await
        .assert_ok();
    let shown = api(&app, &format!("jobs/failed/{id}")).await;
    let retries = shown["retried_by"].as_array().unwrap();
    assert_eq!(retries.len(), 1);
    assert_eq!(retries[0]["status"], "pending");
    let retry_id = retries[0]["id"].as_str().unwrap().to_owned();
    let pending = api(&app, "jobs/pending").await;
    assert_eq!(pending["jobs"][0]["id"], retry_id.as_str());
    assert_eq!(pending["jobs"][0]["payload"]["retry_of"], id.as_str());

    // The retry fails again, which the original job's retries show...
    work(&app, &queue).await;
    let shown = api(&app, &format!("jobs/failed/{id}")).await;
    assert_eq!(shown["retried_by"][0]["status"], "failed");
    assert_eq!(api(&app, "jobs/failed").await["total"], 2);

    // Retrying a job that didn't fail does nothing...
    app.post("/horizon/api/jobs/retry/nope")
        .header("x-horizon", "1")
        .await
        .assert_ok();
    let jobs = JobRepository::current()?;
    assert_eq!(jobs.delete_failed(&id).await?, 1);
    assert_eq!(jobs.total_failed().await?, 1);
    Ok(())
}

#[laravel::test(app = app)]
async fn monitors_tags(app: Application) -> laravel::Result<()> {
    if redis_url().is_none() {
        return Ok(());
    }
    let queue = unique("monitored");
    app.post("/horizon/api/monitoring")
        .header("x-horizon", "1")
        .json(json!({ "tag": "invoice:42" }))
        .await
        .assert_ok();
    SendInvoice { invoice_id: 42 }.dispatch().on_queue(&queue).await?;
    SendInvoice { invoice_id: 43 }.dispatch().on_queue(&queue).await?;
    assert_eq!(
        api(&app, "monitoring").await,
        json!([{ "tag": "invoice:42", "count": 1 }])
    );

    work(&app, &queue).await;
    let tagged = api(&app, "monitoring/invoice:42?tag=invoice:42&starting_at=0&limit=25").await;
    assert_eq!(tagged["total"], 1);
    assert_eq!(tagged["jobs"][0]["status"], "completed");
    assert_eq!(tagged["jobs"][0]["payload"]["tags"], json!(["invoice:42"]));

    app.delete("/horizon/api/monitoring/invoice%3A42")
        .header("x-horizon", "1")
        .await
        .assert_ok();
    assert_eq!(api(&app, "monitoring").await, json!([]));
    Ok(())
}

/// PHP reads `$request->tag`, which the query string may hold too.
#[laravel::test(app = app)]
async fn monitors_a_tag_from_the_query_string(app: Application) -> laravel::Result<()> {
    if redis_url().is_none() {
        return Ok(());
    }
    app.post("/horizon/api/monitoring?tag=order%3A7")
        .header("x-horizon", "1")
        .await
        .assert_ok();
    assert_eq!(api(&app, "monitoring").await, json!([{ "tag": "order:7", "count": 0 }]));

    app.delete("/horizon/api/monitoring/order%3A7")
        .header("x-horizon", "1")
        .await
        .assert_ok();
    assert_eq!(api(&app, "monitoring").await, json!([]));
    Ok(())
}

#[laravel::test(app = app)]
async fn serves_the_dashboard_to_authorized_requests(app: Application) -> laravel::Result<()> {
    app.get("/horizon").await.assert_status(403);
    app.get("/horizon/api/stats").await.assert_status(403);
    let page = app.get("/horizon/dashboard").header("x-horizon", "1").await;
    page.assert_ok();
    let html = page.text();
    assert!(html.contains("<title>Horizon - Billing</title>"));
    assert!(html.contains("window.Horizon = {\"path\":\"horizon\",\"proxy_path\":\"\"};"));
    assert!(html.contains("<style data-scheme=\"dark\">"));
    assert!(!html.contains("__HORIZON_"));
    Ok(())
}

#[laravel::test(app = app)]
async fn the_dashboard_tags_carry_the_csp_nonce(app: Application) -> laravel::Result<()> {
    let page = app
        .get("/horizon")
        .header("x-horizon", "1")
        .header("x-csp-nonce", "r4nd\"om<")
        .await;
    page.assert_ok();
    let html = page.text();
    let nonce = " nonce=\"r4nd&quot;om&lt;\">";
    assert!(html.contains(&format!("<style data-scheme=\"light\"{nonce}")));
    assert!(html.contains(&format!("<style data-scheme=\"dark\"{nonce}")));
    assert_eq!(html.matches(&format!("<style{nonce}")).count(), 1);
    assert_eq!(html.matches(&format!("<script type=\"module\"{nonce}")).count(), 1);
    assert!(!html.contains("<style>"));
    assert!(!html.contains("<script type=\"module\">"));
    assert!(html.contains(&format!(
        "<link href=\"https://fonts.bunny.net/css?family=figtree:300,400,500,600\" rel=\"stylesheet\"{} />",
        nonce.trim_end_matches('>')
    )));

    let page = app.get("/horizon").header("x-horizon", "1").await;
    page.assert_ok();
    let html = page.text();
    assert!(!html.contains(" nonce=\"r4nd"));
    assert!(html.contains("<style data-scheme=\"light\">"));
    assert!(html.contains("<style data-scheme=\"dark\">"));
    assert!(html.contains("<script type=\"module\">\n    window.Horizon = "));
    assert!(
        html.contains(
            "<link href=\"https://fonts.bunny.net/css?family=figtree:300,400,500,600\" rel=\"stylesheet\" />"
        )
    );
    Ok(())
}

#[laravel::test(app = app)]
async fn each_application_keeps_its_own_auth_callback(app: Application) -> laravel::Result<()> {
    let other = other_app();
    other.get("/horizon").header("x-other", "1").await.assert_ok();
    other.get("/horizon").header("x-horizon", "1").await.assert_status(403);
    app.get("/horizon").header("x-horizon", "1").await.assert_ok();
    app.get("/horizon").header("x-other", "1").await.assert_status(403);
    Ok(())
}

/// The tags and `silenced` flag Horizon adds to a job named `job` pushed in `app`.
async fn prepared(app: &Application, job: &str) -> (Value, Value) {
    let job = job.to_owned();
    app.scope(async move || {
        let mut payload =
            laravel_horizon::JobPayload::new(json!({ "id": "1", "job": job, "data": { "invoice_id": 7 } }).to_string());
        payload.prepare(&HorizonConfig::default());
        (payload.decoded["tags"].clone(), payload.decoded["silenced"].clone())
    })
    .await
}

#[laravel::test(app = app)]
async fn each_application_keeps_its_own_taggers_and_silenced_jobs(app: Application) -> laravel::Result<()> {
    let other = other_app();

    assert_eq!(prepared(&app, "billing::SendInvoice").await.0, json!(["invoice:7"]));
    assert_eq!(prepared(&other, "billing::SendInvoice").await.0, json!([]));

    app.scope(async || laravel_horizon::silence_jobs(["billing::OnlyHere"]))
        .await;
    assert_eq!(prepared(&app, "billing::OnlyHere").await.1, json!(true));
    assert_eq!(prepared(&other, "billing::OnlyHere").await.1, json!(false));
    assert!(
        app.scope(async || laravel_horizon::silenced_job_names())
            .await
            .contains(&"billing::OnlyHere".to_owned())
    );
    assert!(
        !other
            .scope(async || laravel_horizon::silenced_job_names())
            .await
            .contains(&"billing::OnlyHere".to_owned())
    );

    // `silence_jobs_in` from a provider's `register` reaches only that application.
    assert_eq!(prepared(&other, "other::Registered").await.1, json!(true));
    assert_eq!(prepared(&app, "other::Registered").await.1, json!(false));
    Ok(())
}

#[laravel::test(app = app)]
async fn the_master_supervisor_records_itself_and_its_supervisors(app: Application) -> laravel::Result<()> {
    if redis_url().is_none() {
        return Ok(());
    }
    app.command("horizon:status")
        .await
        .assert_exit_code(2)
        .assert_error_output_contains("Horizon is inactive.");
    app.command("horizon:list")
        .await
        .assert_successful()
        .assert_error_output_contains("No machines are running.");

    let queue = unique("emails");
    let mut config = HorizonConfig::default();
    config.environment(
        "testing",
        [(
            "supervisor-1",
            SupervisorConfig::new()
                .queue([queue.as_str(), "default"])
                .max_processes(4),
        )],
    );
    let mut master = MasterSupervisor::new("testing", fake_spawner());
    master.deploy(&config)?;
    assert_eq!(master.supervisors.len(), 1);
    // Auto balancing: one pool per queue, starting at half way between min and max...
    assert_eq!(master.supervisors[0].pools.len(), 2);
    assert_eq!(master.supervisors[0].total_process_count(), 2);
    assert_eq!(master.loop_once(&config).await?, None);

    let masters = api(&app, "masters").await;
    let record = &masters[&master.name];
    assert_eq!(record["status"], "running");
    assert_eq!(record["environment"], "testing");
    assert_eq!(record["pid"], std::process::id().to_string());
    let supervisor = &record["supervisors"][0];
    assert_eq!(supervisor["name"], format!("{}:supervisor-1", master.name));
    assert_eq!(supervisor["status"], "running");
    assert_eq!(supervisor["options"]["queue"], format!("{queue},default"));
    assert_eq!(supervisor["options"]["balance"], "auto");

    let stats = api(&app, "stats").await;
    assert_eq!(stats["status"], "running");
    assert_eq!(stats["processes"], 2);
    let workload = api(&app, "workload").await;
    let names: Vec<&str> = workload
        .as_array()
        .unwrap()
        .iter()
        .map(|queue| queue["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&queue.as_str()));
    app.command("horizon:status")
        .await
        .assert_successful()
        .assert_error_output_contains("Horizon is running.");
    app.command("horizon:list")
        .await
        .assert_successful()
        .assert_output_contains("supervisor-1");

    master.pause();
    master.loop_once(&config).await?;
    assert_eq!(api(&app, "stats").await["status"], "paused");
    app.command("horizon:status")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("Horizon is paused.");
    master.resume();
    master.loop_once(&config).await?;

    master.terminate(true).await?;
    assert_eq!(api(&app, "masters").await, json!([]));
    Ok(())
}

#[laravel::test(app = app)]
async fn long_waits_dispatch_long_wait_detected_once_a_minute(_app: Application) -> laravel::Result<()> {
    if redis_url().is_none() {
        return Ok(());
    }
    let events = laravel::event::fake().only::<LongWaitDetected>();
    let (slow, unwatched, usual) = (unique("slow"), unique("unwatched"), unique("usual"));
    let metrics = MetricsRepository::current()?;
    for queue in [&slow, &unwatched, &usual] {
        metrics.increment_queue(queue, 5000.0).await?;
        for invoice_id in 0..3 {
            SendInvoice { invoice_id }.dispatch().on_queue(queue).await?;
        }
    }
    let mut config = HorizonConfig::default();
    config.waits.insert(format!("redis:{slow}"), 10);
    config.waits.insert(format!("redis:{unwatched}"), 0);
    config.environment(
        "testing",
        [slow.as_str(), unwatched.as_str(), usual.as_str()].map(|queue| {
            (
                format!("supervisor-{queue}"),
                SupervisorConfig::new().queue([queue]).max_processes(1),
            )
        }),
    );

    let mut master = MasterSupervisor::new("testing", fake_spawner());
    master.deploy(&config)?;
    master.loop_once(&config).await?;
    events.assert_dispatched_times::<LongWaitDetected>(1);
    events.assert_dispatched_where::<LongWaitDetected>(|event| {
        event.connection == "redis" && event.queue == slow && event.seconds == 15
    });

    master.loop_once(&config).await?;
    let mut other = MasterSupervisor::new("testing", fake_spawner());
    other.deploy(&config)?;
    other.loop_once(&config).await?;
    events.assert_dispatched_times::<LongWaitDetected>(1);

    master.terminate(true).await?;
    other.terminate(true).await?;
    Ok(())
}

#[laravel::test(app = app)]
async fn clears_a_queue(app: Application) -> laravel::Result<()> {
    if redis_url().is_none() {
        return Ok(());
    }
    let queue = unique("cleared");
    SendInvoice { invoice_id: 1 }.dispatch().on_queue(&queue).await?;
    SendInvoice { invoice_id: 2 }.dispatch().on_queue(&queue).await?;
    app.command(&format!("horizon:clear redis --queue={queue}"))
        .await
        .assert_successful()
        .assert_error_output_contains(&format!("Cleared 2 jobs from the [{queue}] queue."));
    assert_eq!(api(&app, "jobs/pending").await["total"], 0);
    Ok(())
}

#[laravel::test(app = app)]
async fn signals_nothing_without_masters(app: Application) -> laravel::Result<()> {
    if redis_url().is_none() {
        return Ok(());
    }
    app.command("horizon:pause")
        .await
        .assert_successful()
        .assert_error_output_contains("No processes to pause.");
    app.command("horizon:continue")
        .await
        .assert_successful()
        .assert_error_output_contains("No processes to continue.");
    app.command("horizon:terminate")
        .await
        .assert_successful()
        .assert_error_output_contains("No processes to terminate.");
    Ok(())
}
