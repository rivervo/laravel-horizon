//! The master supervisor and its supervisors: `MasterSupervisor`, `Supervisor`, `ProcessPool`,
//! `WorkerProcess` and `AutoScaler`.
//!
//! As in PHP, each worker is an operating system process: the application's own binary running
//! `queue:work` for the pool's queues, one job at a time. PHP runs each supervisor as a process of
//! its own; here every supervisor is a part of the master supervisor's process, looped by it every
//! second, so a supervisor's `pid` is the master's.

use std::io;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use indexmap::IndexMap;

use crate::config::{AutoScalingStrategy, HorizonConfig};
use crate::events::LongWaitDetected;
use crate::options::{ProvisioningPlan, SupervisorOptions};
use crate::repositories::jobs::JobRepository;
use crate::repositories::metrics::MetricsRepository;
use crate::repositories::supervisors::{
    MasterRecord, MasterSupervisorRepository, SupervisorRecord, SupervisorRepository,
};
use crate::repositories::workload::{WaitTimeCalculator, ready_now};
use crate::store::Store;

/// A running worker process, as the pool manages it.
pub trait WorkerHandle: Send + Sync {
    /// The process ID.
    fn pid(&self) -> Option<u32>;
    /// Whether the process still runs.
    fn is_running(&mut self) -> bool;
    /// Whether the process exited successfully, once it has exited.
    fn exited_successfully(&mut self) -> Option<bool>;
    /// Asks the process to finish its job and exit: `SIGTERM`.
    fn terminate(&mut self);
    /// Stops the process at once: `SIGKILL`.
    fn kill(&mut self);
    /// The megabytes the process uses, where the platform reports them.
    fn memory_usage(&self) -> Option<f64>;
}

/// Starts a worker process for a pool: `WorkerCommandString`.
pub type Spawner = Arc<dyn Fn(&SupervisorOptions) -> io::Result<Box<dyn WorkerHandle>> + Send + Sync>;

/// The command a worker runs: the application's binary with `queue:work`, the pool's
/// connection and queues, `--sleep`, `--max-jobs` and `--max-time`, under `nice` when the
/// supervisor sets it.
///
/// # Errors
///
/// Fails when the application's binary can't be found.
pub fn worker_command(options: &SupervisorOptions) -> io::Result<Command> {
    let binary = std::env::current_exe()?;
    let mut arguments = vec![
        "queue:work".to_owned(),
        options.connection.clone(),
        format!("--queue={}", options.queue),
        format!("--sleep={}", options.sleep),
    ];
    if options.max_jobs > 0 {
        arguments.push(format!("--max-jobs={}", options.max_jobs));
    }
    if options.max_time > 0 {
        arguments.push(format!("--max-time={}", options.max_time));
    }
    let mut command = if options.nice == 0 {
        Command::new(binary)
    } else {
        let mut command = Command::new("nice");
        command.arg("-n").arg(options.nice.to_string()).arg(binary);
        command
    };
    command.args(arguments).stdin(Stdio::null());
    Ok(command)
}

/// The default [`Spawner`]: runs [`worker_command`].
#[must_use]
pub fn process_spawner() -> Spawner {
    Arc::new(|options| {
        let child = worker_command(options)?.spawn()?;
        Ok(Box::new(ChildProcess(child)) as Box<dyn WorkerHandle>)
    })
}

/// A [`WorkerHandle`] over a child process.
#[derive(Debug)]
pub struct ChildProcess(pub Child);

impl WorkerHandle for ChildProcess {
    fn pid(&self) -> Option<u32> {
        Some(self.0.id())
    }

    fn is_running(&mut self) -> bool {
        matches!(self.0.try_wait(), Ok(None))
    }

    fn exited_successfully(&mut self) -> Option<bool> {
        self.0.try_wait().ok().flatten().map(|status| status.success())
    }

    fn terminate(&mut self) {
        if self.is_running() {
            let _ = send_signal(self.0.id(), Signal::Terminate);
        }
    }

    fn kill(&mut self) {
        if self.is_running() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn memory_usage(&self) -> Option<f64> {
        memory_of(&self.0.id().to_string())
    }
}

/// The signals the commands send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    /// `SIGTERM`.
    Terminate,
    /// `SIGUSR2`: pause.
    Pause,
    /// `SIGCONT`: continue.
    Continue,
}

/// Sends `signal` to the process `pid`, and returns whether it was delivered: `posix_kill()`.
#[must_use]
pub fn send_signal(pid: u32, signal: Signal) -> bool {
    #[cfg(unix)]
    {
        let Ok(pid) = libc::pid_t::try_from(pid) else {
            return false;
        };
        let signal = match signal {
            Signal::Terminate => libc::SIGTERM,
            Signal::Pause => libc::SIGUSR2,
            Signal::Continue => libc::SIGCONT,
        };
        // SAFETY: `kill` only sends a signal to another process; it touches no memory of ours.
        unsafe { libc::kill(pid, signal) == 0 }
    }
    #[cfg(not(unix))]
    {
        let _ = (pid, signal);
        false
    }
}

/// The resident memory of `/proc/{pid}`, in megabytes, on Linux.
fn memory_of(pid: &str) -> Option<f64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    let kilobytes: f64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kilobytes / 1024.0)
}

/// The master supervisor's own memory, in megabytes: `memoryUsage()`.
#[must_use]
pub fn own_memory_usage() -> Option<f64> {
    memory_of("self")
}

/// A worker process and its restart cooldown: `WorkerProcess`.
pub struct WorkerProcess {
    handle: Option<Box<dyn WorkerHandle>>,
    restart_again_at: Option<Instant>,
}

impl std::fmt::Debug for WorkerProcess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerProcess")
            .field("pid", &self.handle.as_ref().and_then(|handle| handle.pid()))
            .finish_non_exhaustive()
    }
}

impl WorkerProcess {
    fn new() -> Self {
        Self {
            handle: None,
            restart_again_at: None,
        }
    }

    /// The process ID, once started.
    #[must_use]
    pub fn pid(&self) -> Option<u32> {
        self.handle.as_ref().and_then(|handle| handle.pid())
    }

    /// Whether the process runs.
    pub fn is_running(&mut self) -> bool {
        self.handle.as_mut().is_some_and(|handle| handle.is_running())
    }

    fn start(&mut self, spawner: &Spawner, options: &SupervisorOptions) {
        self.cooldown();
        match spawner(options) {
            Ok(handle) => self.handle = Some(handle),
            Err(error) => {
                tracing::error!(error = %error, supervisor = %options.name, "Horizon couldn't start a worker process");
                self.handle = None;
            }
        }
    }

    /// Restarts the process if it exited, unless it failed during its cooldown: `monitor()`.
    fn monitor(&mut self, spawner: &Spawner, options: &SupervisorOptions) {
        if self.is_running() {
            return;
        }
        let succeeded = self
            .handle
            .as_mut()
            .and_then(|handle| handle.exited_successfully())
            .unwrap_or(false);
        if self.cooling_down() && !succeeded {
            return;
        }
        self.start(spawner, options);
    }

    fn cooldown(&mut self) {
        if self.cooling_down() {
            return;
        }
        self.restart_again_at = if self.restart_again_at.is_some() {
            (!self.is_running()).then(|| Instant::now() + Duration::from_secs(60))
        } else {
            Some(Instant::now() + Duration::from_secs(1))
        };
    }

    fn cooling_down(&self) -> bool {
        self.restart_again_at.is_some_and(|at| Instant::now() < at)
    }

    fn terminate(&mut self) {
        if let Some(handle) = &mut self.handle {
            handle.terminate();
        }
    }

    fn stop(&mut self) {
        if let Some(handle) = &mut self.handle {
            handle.kill();
        }
    }

    fn memory_usage(&self) -> Option<f64> {
        self.handle.as_ref().and_then(|handle| handle.memory_usage())
    }
}

/// The worker processes of one queue, or of all a supervisor's queues: `ProcessPool`.
#[derive(Debug)]
pub struct ProcessPool {
    /// The pool's options; `queue` is the queues it works.
    pub options: SupervisorOptions,
    processes: Vec<WorkerProcess>,
    terminating: Vec<(WorkerProcess, Instant)>,
    working: bool,
}

impl ProcessPool {
    fn new(options: SupervisorOptions) -> Self {
        Self {
            options,
            processes: Vec::new(),
            terminating: Vec::new(),
            working: true,
        }
    }

    /// The queues the pool works: `queue()`.
    #[must_use]
    pub fn queue(&self) -> &str {
        &self.options.queue
    }

    /// The number of processes, not counting those terminating: `count()`.
    #[must_use]
    pub fn count(&self) -> usize {
        self.processes.len()
    }

    /// The processes, counting those terminating: `totalProcessCount()`.
    #[must_use]
    pub fn total_process_count(&self) -> usize {
        self.processes.len() + self.terminating.len()
    }

    /// Starts or terminates processes until the pool has `processes`: `scale()`.
    pub fn scale(&mut self, processes: usize, spawner: &Spawner) {
        let current = self.processes.len();
        if processes > current {
            for _ in current..processes {
                let mut process = WorkerProcess::new();
                if self.working {
                    process.start(spawner, &self.options);
                }
                self.processes.push(process);
            }
        } else if processes < current {
            let now = Instant::now();
            for process in self.processes.drain(..current - processes) {
                self.terminating.push((process, now));
            }
            for (process, _) in &mut self.terminating {
                process.terminate();
            }
        }
    }

    /// Restarts each process that exited: `monitor()`. A process over the supervisor's `memory`
    /// is asked to exit, and starts again on a later loop.
    pub fn monitor(&mut self, spawner: &Spawner) {
        if !self.working {
            return;
        }
        for process in &mut self.processes {
            if process
                .memory_usage()
                .is_some_and(|memory| memory > self.options.memory as f64)
            {
                process.terminate();
                continue;
            }
            process.monitor(spawner, &self.options);
        }
    }

    /// Terminates the processes, and starts as many again: `restart()`.
    pub fn restart(&mut self, spawner: &Spawner) {
        let count = self.processes.len();
        self.scale(0, spawner);
        self.scale(count, spawner);
    }

    /// Stops working: `pause()`. Laravel Rust's worker can't pause, so each process is asked to
    /// finish its job and exit, and starts again on `continue`.
    pub fn pause(&mut self) {
        self.working = false;
        for process in &mut self.processes {
            process.terminate();
        }
    }

    /// Works again: `continue()`. The processes start on the next loop.
    pub fn resume(&mut self) {
        self.working = true;
    }

    /// Kills the terminating processes that outlived the timeout, and forgets those that exited:
    /// `pruneTerminatingProcesses()`.
    pub fn prune_terminating_processes(&mut self) {
        let timeout = Duration::from_secs(self.options.timeout);
        for (process, terminated_at) in &mut self.terminating {
            if terminated_at.elapsed() >= timeout {
                process.stop();
            }
        }
        self.terminating.retain_mut(|(process, _)| process.is_running());
    }

    /// The number of processes that still run, terminating ones included: `runningProcesses()`.
    pub fn running_processes(&mut self) -> usize {
        self.prune_terminating_processes();
        self.processes
            .iter_mut()
            .map(|process| usize::from(process.is_running()))
            .sum::<usize>()
            + self.terminating.len()
    }

    fn terminate_all(&mut self) {
        let now = Instant::now();
        for process in self.processes.drain(..) {
            self.terminating.push((process, now));
        }
        for (process, _) in &mut self.terminating {
            process.terminate();
        }
    }

    /// The IDs of the pool's processes.
    #[must_use]
    pub fn pids(&self) -> Vec<u32> {
        self.processes.iter().filter_map(WorkerProcess::pid).collect()
    }
}

/// A supervisor: a set of pools over one connection's queues: `Supervisor`.
#[derive(Debug)]
pub struct Supervisor {
    /// `{master}:{supervisor}`.
    pub name: String,
    /// The supervisor's options.
    pub options: SupervisorOptions,
    /// One pool per queue when balancing, or one pool for all queues.
    pub pools: Vec<ProcessPool>,
    /// Whether the supervisor works, or is paused.
    pub working: bool,
    last_auto_scaled: Option<Instant>,
}

impl Supervisor {
    /// A supervisor with empty pools: `createProcessPools()`.
    #[must_use]
    pub fn new(options: SupervisorOptions) -> Self {
        let pools = if options.balancing() {
            options
                .queues()
                .iter()
                .map(|queue| ProcessPool::new(options.with_queue(queue)))
                .collect()
        } else {
            vec![ProcessPool::new(options.clone())]
        };
        Self {
            name: options.name.clone(),
            options,
            pools,
            working: true,
            last_auto_scaled: None,
        }
    }

    /// Splits `processes` evenly among the pools: `scale()`.
    pub fn scale(&mut self, processes: u32, spawner: &Spawner) {
        let pools = u32::try_from(self.pools.len()).unwrap_or(u32::MAX).max(1);
        self.options.max_processes = self.options.max_processes.max(processes).max(pools);
        let each = (processes / pools) as usize;
        for pool in &mut self.pools {
            pool.scale(each, spawner);
        }
    }

    /// Sets the processes of the pools by queue: `balance()`.
    pub fn balance(&mut self, balance: &IndexMap<String, usize>, spawner: &Spawner) {
        for (queue, processes) in balance {
            if let Some(pool) = self.pools.iter_mut().find(|pool| pool.queue() == queue) {
                pool.scale(*processes, spawner);
            }
        }
    }

    /// Terminates and starts each process again: `restart()`.
    pub fn restart(&mut self, spawner: &Spawner) {
        self.working = true;
        for pool in &mut self.pools {
            pool.restart(spawner);
        }
    }

    /// `pause()`.
    pub fn pause(&mut self) {
        self.working = false;
        for pool in &mut self.pools {
            pool.pause();
        }
    }

    /// `continue()`.
    pub fn resume(&mut self) {
        self.working = true;
        for pool in &mut self.pools {
            pool.resume();
        }
    }

    /// The processes of every pool, counting those terminating: `totalProcessCount()`.
    #[must_use]
    pub fn total_process_count(&self) -> usize {
        self.pools.iter().map(ProcessPool::total_process_count).sum()
    }

    /// `pruneTerminatingProcesses()`.
    pub fn prune_terminating_processes(&mut self) {
        for pool in &mut self.pools {
            pool.prune_terminating_processes();
        }
    }

    /// The processes that still run: `runningProcesses()`.
    pub fn running_processes(&mut self) -> usize {
        self.pools.iter_mut().map(ProcessPool::running_processes).sum()
    }

    /// Asks every process to exit: the first half of `terminate()`.
    pub fn terminate(&mut self) {
        self.working = false;
        for pool in &mut self.pools {
            pool.terminate_all();
        }
    }

    /// One loop: balance the pools when the cooldown passed, restart exited processes, and prune
    /// terminated ones: `loop()`.
    ///
    /// # Errors
    ///
    /// Fails when the queue sizes or metrics can't be read.
    pub async fn loop_once(&mut self, spawner: &Spawner) -> laravel::Result<()> {
        if self.working {
            self.auto_scale(spawner).await?;
            for pool in &mut self.pools {
                pool.monitor(spawner);
            }
        }
        self.prune_terminating_processes();
        Ok(())
    }

    async fn auto_scale(&mut self, spawner: &Spawner) -> laravel::Result<()> {
        let cooldown = Duration::from_secs(self.options.balance_cooldown);
        if self.last_auto_scaled.is_some_and(|at| at.elapsed() < cooldown) {
            return Ok(());
        }
        self.last_auto_scaled = Some(Instant::now());
        let metrics = MetricsRepository::current()?;
        let mut time_to_clear = IndexMap::new();
        for pool in &self.pools {
            let mut size = 0;
            let mut time = 0.0;
            for queue in pool.queue().split(',') {
                let ready = ready_now(&self.options.connection, queue).await?;
                size += ready;
                time += ready as f64 * metrics.runtime_for_queue(queue).await?;
            }
            time_to_clear.insert(pool.queue().to_owned(), QueueLoad { size, time });
        }
        AutoScaler::scale(self, &time_to_clear, spawner);
        Ok(())
    }

    /// The record the repository stores: `RedisSupervisorRepository::update()`.
    #[must_use]
    pub fn record(&self, master: &str) -> SupervisorRecord {
        SupervisorRecord {
            name: self.name.clone(),
            master: master.to_owned(),
            pid: std::process::id().to_string(),
            status: if self.working { "running" } else { "paused" }.to_owned(),
            processes: self
                .pools
                .iter()
                .map(|pool| {
                    (
                        format!("{}:{}", self.options.connection, pool.queue()),
                        pool.count() as u64,
                    )
                })
                .collect(),
            options: self.options.to_json(),
        }
    }
}

/// How many jobs wait on a pool's queues, and how many milliseconds they take to clear.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct QueueLoad {
    /// The jobs ready to run.
    pub size: u64,
    /// `size` times the queue's average runtime, in milliseconds.
    pub time: f64,
}

/// Moves processes between a supervisor's pools: `AutoScaler`.
#[derive(Debug, Clone, Copy)]
pub struct AutoScaler;

impl AutoScaler {
    /// Scales each pool of `supervisor` toward its share of the work: `scale()`.
    pub fn scale(supervisor: &mut Supervisor, loads: &IndexMap<String, QueueLoad>, spawner: &Spawner) {
        for (queue, workers) in Self::number_of_workers_per_queue(supervisor, loads) {
            Self::scale_pool(supervisor, &queue, workers, spawner);
        }
    }

    /// The processes each pool should have, fewest first: `numberOfWorkersPerQueue()`.
    #[must_use]
    pub fn number_of_workers_per_queue(
        supervisor: &Supervisor,
        loads: &IndexMap<String, QueueLoad>,
    ) -> Vec<(String, f64)> {
        let options = &supervisor.options;
        let time_to_clear_all: f64 = loads.values().map(|load| load.time).sum();
        let total_jobs: u64 = loads.values().map(|load| load.size).sum();
        let total_log_jobs: f64 = if options.auto_scaling_strategy == AutoScalingStrategy::Log {
            loads.values().map(|load| (load.size as f64).ln_1p()).sum()
        } else {
            0.0
        };
        let max = f64::from(options.max_processes);
        let min = f64::from(options.min_processes);
        let mut workers: Vec<(String, f64)> = loads
            .iter()
            .map(|(queue, load)| {
                let workers = if !options.balancing() {
                    max.min(min.max(load.size as f64))
                } else if time_to_clear_all > 0.0 && options.auto_scaling() {
                    let share = match options.auto_scaling_strategy {
                        AutoScalingStrategy::Size => load.size as f64 / total_jobs as f64,
                        AutoScalingStrategy::Log => (load.size as f64).ln_1p() / total_log_jobs,
                        AutoScalingStrategy::Time => load.time / time_to_clear_all,
                    };
                    share * max
                } else if time_to_clear_all == 0.0 && options.auto_scaling() {
                    if load.size > 0 { max } else { min }
                } else {
                    max / supervisor.pools.len() as f64
                };
                (queue.clone(), workers)
            })
            .collect();
        workers.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        workers
    }

    /// Moves one pool toward `workers`, by at most `balanceMaxShift`: `scalePool()`.
    fn scale_pool(supervisor: &mut Supervisor, queue: &str, workers: f64, spawner: &Spawner) {
        supervisor.prune_terminating_processes();
        let supervisor_total = supervisor.total_process_count() as i64;
        let pools = supervisor.pools.len() as i64;
        let options = supervisor.options.clone();
        let Some(pool) = supervisor.pools.iter_mut().find(|pool| pool.queue() == queue) else {
            return;
        };
        let total = pool.total_process_count() as i64;
        let desired = workers.ceil() as i64;
        let max = i64::from(options.max_processes);
        let min = i64::from(options.min_processes);
        let shift = i64::from(options.balance_max_shift);
        if desired > total {
            let max_up_shift = (max - supervisor_total).max(0).min(shift);
            let target = (total + max_up_shift)
                .min(min.max(max - (pools - 1) * min))
                .min(desired);
            pool.scale(usize::try_from(target).unwrap_or(0), spawner);
        } else if desired < total {
            let max_down_shift = (supervisor_total - min).min(shift);
            let target = (total - max_down_shift).max(min).max(desired);
            pool.scale(usize::try_from(target).unwrap_or(0), spawner);
        }
    }
}

/// The master supervisor: the `horizon` process, which loops its supervisors every second:
/// `MasterSupervisor`.
pub struct MasterSupervisor {
    /// `{hostname}-{token}`.
    pub name: String,
    /// The environment the master deployed.
    pub environment: String,
    /// The supervisors.
    pub supervisors: Vec<Supervisor>,
    /// Whether the master works, or is paused.
    pub working: bool,
    spawner: Spawner,
    last_trimmed: Option<Instant>,
    last_monitored: Option<Instant>,
}

impl std::fmt::Debug for MasterSupervisor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MasterSupervisor")
            .field("name", &self.name)
            .field("environment", &self.environment)
            .field("supervisors", &self.supervisors)
            .field("working", &self.working)
            .finish_non_exhaustive()
    }
}

impl MasterSupervisor {
    /// A master supervisor without supervisors, named [`name`].
    #[must_use]
    pub fn new(environment: impl Into<String>, spawner: Spawner) -> Self {
        Self {
            name: name(),
            environment: environment.into(),
            supervisors: Vec::new(),
            working: true,
            spawner,
            last_trimmed: None,
            last_monitored: None,
        }
    }

    /// Adds the supervisors `config`'s plan has for the environment, each started with half way
    /// between its minimum and maximum processes, as `horizon:supervisor` starts them:
    /// `ProvisioningPlan::deploy()`.
    ///
    /// # Errors
    ///
    /// Fails when a supervisor's options are invalid.
    pub fn deploy(&mut self, config: &HorizonConfig) -> laravel::Result<()> {
        let plan = ProvisioningPlan::get(&self.name, config);
        let deployed = plan.deploy(&self.environment, default_queue)?;
        for options in deployed {
            self.add_supervisor(options);
        }
        Ok(())
    }

    /// Adds and starts a supervisor: `AddSupervisor`.
    pub fn add_supervisor(&mut self, options: SupervisorOptions) {
        let balanced = (options.min_processes + options.max_processes) / 2;
        let mut supervisor = Supervisor::new(options);
        supervisor.working = self.working;
        if self.working {
            supervisor.scale(balanced, &self.spawner);
        }
        self.supervisors.push(supervisor);
    }

    /// `pause()`.
    pub fn pause(&mut self) {
        self.working = false;
        for supervisor in &mut self.supervisors {
            supervisor.pause();
        }
    }

    /// `continue()`.
    pub fn resume(&mut self) {
        self.working = true;
        for supervisor in &mut self.supervisors {
            supervisor.resume();
        }
    }

    /// Restarts every worker process: `restart()`.
    pub fn restart(&mut self) {
        self.working = true;
        for supervisor in &mut self.supervisors {
            supervisor.restart(&self.spawner);
        }
    }

    /// One loop: loop the supervisors, store the state, and run `MasterSupervisorLooped`'s
    /// listeners. Returns the exit status when the master must stop, as it does over
    /// `memory_limit`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn loop_once(&mut self, config: &HorizonConfig) -> laravel::Result<Option<u8>> {
        if self.working {
            for supervisor in &mut self.supervisors {
                if let Err(error) = supervisor.loop_once(&self.spawner).await {
                    tracing::error!(error = %error, supervisor = %supervisor.name, "Horizon supervisor loop failed");
                }
            }
        } else {
            for supervisor in &mut self.supervisors {
                supervisor.prune_terminating_processes();
            }
        }
        self.persist().await?;
        self.looped(config).await
    }

    /// Stores the master's and its supervisors' state: `persist()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn persist(&self) -> laravel::Result<()> {
        let supervisors = SupervisorRepository::current()?;
        for supervisor in &self.supervisors {
            supervisors.update(&supervisor.record(&self.name)).await?;
        }
        MasterSupervisorRepository::current()?.update(&self.record()).await
    }

    /// The record the repository stores.
    #[must_use]
    pub fn record(&self) -> MasterRecord {
        MasterRecord {
            name: self.name.clone(),
            environment: Some(self.environment.clone()),
            pid: std::process::id().to_string(),
            status: if self.working { "running" } else { "paused" }.to_owned(),
            supervisors: self
                .supervisors
                .iter()
                .map(|supervisor| supervisor.name.clone())
                .collect(),
        }
    }

    /// `MasterSupervisorLooped`: `TrimRecentJobs`, `TrimFailedJobs`, `TrimMonitoredJobs` (each
    /// once a minute), `ExpireSupervisors` and `MonitorMasterSupervisorMemory`, with
    /// `SupervisorLooped`'s `MonitorWaitTimes`.
    async fn looped(&mut self, config: &HorizonConfig) -> laravel::Result<Option<u8>> {
        if self
            .last_trimmed
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(60))
        {
            let jobs = JobRepository::current()?;
            jobs.trim_recent_jobs().await?;
            jobs.trim_failed_jobs().await?;
            jobs.trim_monitored_jobs().await?;
            self.last_trimmed = Some(Instant::now());
        }
        MasterSupervisorRepository::current()?.flush_expired().await?;
        SupervisorRepository::current()?.flush_expired().await?;
        if let Err(error) = self.monitor_wait_times(config).await {
            tracing::error!(error = %error, "Horizon couldn't check the queues' wait times");
        }

        if let Some(memory) = own_memory_usage()
            && memory > config.memory_limit as f64
        {
            tracing::error!(
                "Memory limit exceeded: Using {}/{}MB. Consider increasing horizon.memory_limit.",
                memory.ceil(),
                config.memory_limit
            );
            return Ok(Some(12));
        }
        Ok(None)
    }

    /// `MonitorWaitTimes`: at most once a minute, and only while this machine holds the lock,
    /// dispatches [`LongWaitDetected`] for each queue whose wait is over its `waits` threshold, 60
    /// seconds when the queue has none. A threshold of 0 turns the check off for the queue. PHP
    /// runs it on each supervisor's loop; here the supervisors are part of the master, so the
    /// master runs it once for all of them.
    async fn monitor_wait_times(&mut self, config: &HorizonConfig) -> laravel::Result<()> {
        if self.supervisors.is_empty()
            || self
                .last_monitored
                .is_some_and(|at| at.elapsed() < Duration::from_secs(60))
        {
            return Ok(());
        }
        let acquired: Option<String> = Store::current()?
            .command("SET", "monitor:time-to-clear")
            .arg(1)
            .arg("EX")
            .arg(60)
            .arg("NX")
            .await?;
        if acquired.is_none() {
            return Ok(());
        }
        self.last_monitored = Some(Instant::now());

        for (name, wait) in WaitTimeCalculator::current()?.calculate(None).await? {
            let threshold = config.waits.get(&name).copied().unwrap_or(60);
            if threshold == 0 || wait <= threshold as f64 {
                continue;
            }
            let (connection, queue) = name.split_once(':').unwrap_or(("", name.as_str()));
            laravel::event::dispatch(LongWaitDetected {
                connection: connection.to_owned(),
                queue: queue.to_owned(),
                seconds: wait as u64,
            })
            .await?;
        }
        Ok(())
    }

    /// Asks every worker to exit, forgets the master, and waits for the workers for up to the
    /// longest supervisor `timeout` (not at all with `fast_termination`, unless
    /// `horizon:terminate --wait` asked): `terminate()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn terminate(&mut self, wait: bool) -> laravel::Result<()> {
        self.working = false;
        let longest = SupervisorRepository::current()?.longest_active_timeout().await?;
        for supervisor in &mut self.supervisors {
            supervisor.terminate();
        }
        MasterSupervisorRepository::current()?.forget(&self.name).await?;
        if wait {
            let started = Instant::now();
            while self
                .supervisors
                .iter_mut()
                .map(Supervisor::running_processes)
                .sum::<usize>()
                > 0
            {
                if started.elapsed() >= Duration::from_secs(longest) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
        Ok(())
    }
}

/// The queue a connection works when a supervisor names none: `queue.connections.{name}.queue`.
pub(crate) fn default_queue(connection: &str) -> String {
    if laravel::context::Context::current().is_none() {
        return "default".to_owned();
    }
    laravel::config()
        .queue
        .connections
        .get(connection)
        .map_or_else(|| "default".to_owned(), |config| config.queue().to_owned())
}

static TOKEN: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// This machine's master supervisor name: the hostname as a slug, `-`, and four random
/// characters: `MasterSupervisor::name()`.
#[must_use]
pub fn name() -> String {
    format!("{}-{}", basename(), TOKEN.get_or_init(|| laravel::str::random(4)))
}

/// The hostname as a slug: `MasterSupervisor::basename()`.
#[must_use]
pub fn basename() -> String {
    use laravel::str::Str as _;
    hostname().slug()
}

fn hostname() -> String {
    #[cfg(unix)]
    {
        let mut buffer = [0u8; 256];
        // SAFETY: the buffer is valid for its length, and `gethostname` writes at most that much.
        let result = unsafe { libc::gethostname(buffer.as_mut_ptr().cast(), buffer.len()) };
        if result == 0 {
            let end = buffer.iter().position(|byte| *byte == 0).unwrap_or(buffer.len());
            if let Ok(name) = std::str::from_utf8(&buffer[..end])
                && !name.is_empty()
            {
                return name.to_owned();
            }
        }
    }
    std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_owned())
}
