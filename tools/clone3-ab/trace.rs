use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

// Timings are wall-clock nanoseconds per synchronous span or future poll.
// Inserted in running_actions_manager.rs by install.py.
const LANES: usize = 384;
const ROUNDS: usize = 4;
const CHECKOUT: usize = 0;
pub(crate) const CHECKOUT_JOB: usize = 1;
const DIRECT: usize = 2;
pub(crate) const SPAWN_JOB: usize = 3;
const SPAWN: usize = 4;
const WAIT: usize = 5;
const FINISH: usize = 6;
const DROP: usize = 7;
const PROBE: usize = 8;
const QUEUE: usize = 9;
const CLONE: usize = 10;
const POLL: usize = 11;
const CHECKOUT_SUBMIT: usize = 12;
const LABELS: [&str; 17] = [
    "checkout_inline",
    "checkout_job",
    "command_spawn",
    "spawn_job",
    "spawn_poll",
    "wait_poll",
    "finish",
    "group_drop",
    "probe",
    "queue_wait",
    "clone3",
    "action_poll",
    "checkout_submit",
    "spawn_submit",
    "probe_submit",
    "cgroup.events",
    "memory.events",
];
static SAMPLES: [Mutex<Vec<u64>>; LABELS.len()] = [const { Mutex::new(Vec::new()) }; LABELS.len()];
static PENDING: AtomicUsize = AtomicUsize::new(0);
static PROBE_PENDING: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

pub(crate) struct Clock(usize, Instant);
impl Clock {
    pub(crate) fn new(k: usize) -> Self {
        Self(k, Instant::now())
    }
}
impl Drop for Clock {
    fn drop(&mut self) {
        let ns = self.1.elapsed().as_nanos() as u64;
        SAMPLES[self.0].lock().push(ns);
    }
}
pub(crate) fn record_clone(start: Instant) {
    drop(Clock(CLONE, start));
}

// Count submissions until the first instruction in the blocking closure.
pub(crate) fn queued<T>(k: usize, f: impl FnOnce() -> T) -> impl FnOnce() -> T {
    PEAK.fetch_max(PENDING.fetch_add(1, Relaxed) + 1, Relaxed);
    let queued = Clock::new(QUEUE);
    move || {
        PENDING.fetch_sub(1, Relaxed);
        drop(queued);
        let _job = Clock::new(k);
        f()
    }
}

async fn measure<F: Future>(k: usize, f: F) -> F::Output {
    let mut f = std::pin::pin!(f);
    std::future::poll_fn(|cx| {
        let _poll = Clock::new(k);
        f.as_mut().poll(cx)
    })
    .await
}

async fn action(registry: Arc<ActionProcesses>, sleep: bool) -> Result<(), Error> {
    let watch = Arc::new(ActionMemoryWatch::default());
    let namespace: Option<Arc<dyn Fn() -> std::io::Result<()> + Send + Sync>> = None;
    let command_directory = PathBuf::from(".");
    let priority = crate::constants::LANDING_PRIORITY_THRESHOLD;
    let program = PathBuf::from(if sleep {
        "/run/current-system/sw/bin/sleep"
    } else {
        "/run/current-system/sw/bin/true"
    });
    let args = if sleep {
        vec![OsStr::new("sleep"), OsStr::new("0.05")]
    } else {
        vec![OsStr::new("true")]
    };
    let environment = BTreeMap::new();
    // INSERT_KILL
    // INSERT_EXECUTE
    let mut child = child_process;
    assert!(measure(WAIT, child.wait()).await?.success());
    let finish = Clock::new(FINISH);
    process_group.finish(ActionEnd::Exited);
    drop((
        child,
        stdout_reader,
        stderr_reader,
        process_group,
        _owned_child,
        finish,
    ));
    let _cleanup = Clock::new(DROP);
    drop(action_group);
    Ok(())
}

fn show(label: &str, data: &mut [u64], scale: f64) {
    if data.is_empty() {
        return;
    }
    data.sort_unstable();
    let q = |pct| data[(data.len() - 1) * pct / 100] as f64 / scale;
    println!(
        "{label} n={} p50={:.3} p95={:.3} p99={:.3} max={:.3}",
        data.len(),
        q(50usize),
        q(95),
        q(99),
        q(100)
    );
}

pub async fn run() {
    let registry = Arc::new(ActionProcesses::default());
    let metrics = tokio::runtime::Handle::current().metrics();
    let busy = move || {
        (0..metrics.num_workers())
            .map(|i| metrics.worker_total_busy_duration(i))
            .sum::<Duration>()
    };
    std::fs::write("probe", [0u8; 4096]).unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let flag = done.clone();
    let sampler = std::thread::spawn(move || {
        let mut depth = Vec::new();
        let mut io_depth = Vec::new();
        let origin = (Instant::now(), busy());
        let mut last = origin.0;
        let mut utilization = Vec::new();
        while !flag.load(Relaxed) {
            depth.push(PENDING.load(Relaxed) as u64);
            io_depth.push(PROBE_PENDING.load(Relaxed) as u64);
            if last.elapsed() >= Duration::from_millis(100) {
                let now = (Instant::now(), busy());
                utilization.push(
                    ((now.1 - origin.1).as_secs_f64() * 10000.0
                        / (now.0 - origin.0).as_secs_f64()
                        / 256.0) as u64,
                );
                last = now.0;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        (depth, io_depth, utilization, busy())
    });
    let flag = done.clone();
    let probe = tokio::spawn(async move {
        while !flag.load(Relaxed) {
            let timer = Clock::new(PROBE);
            // A single blocking job, including pool delay and resume on a worker.
            submission(14, || tokio::task::spawn_blocking(queued_io()))
                .await
                .unwrap();
            drop(timer);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    let mut tasks = tokio::task::JoinSet::new();
    let start = Instant::now();
    for i in 0..LANES {
        let registry = registry.clone();
        tasks.spawn(async move {
            for j in 0..ROUNDS {
                measure(POLL, action(registry.clone(), (i + j) % 2 == 0))
                    .await
                    .unwrap();
            }
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    let elapsed = start.elapsed().as_secs_f64();
    done.store(true, Relaxed);
    let (mut depth, mut io_depth, mut utilization, busy) = sampler.join().unwrap();
    probe.await.unwrap();
    println!(
        "actions={} elapsed={elapsed:.3} rate={:.2}/s busy={:.3}% peak_pending={}",
        LANES * ROUNDS,
        (LANES * ROUNDS) as f64 / elapsed,
        busy.as_secs_f64() * 100.0 / 256.0 / elapsed,
        PEAK.load(Relaxed)
    );
    show("cumulative_busy_pct", &mut utilization, 100.0);
    show("pending_jobs", &mut depth, 1.0);
    show("pending_io", &mut io_depth, 1.0);
    for (k, label) in LABELS.iter().enumerate() {
        show(label, &mut SAMPLES[k].lock(), 1000.0);
    }
}

fn queued_io() -> impl FnOnce() {
    PROBE_PENDING.store(1, Relaxed);
    PEAK.fetch_max(PENDING.fetch_add(1, Relaxed) + 1, Relaxed);
    move || {
        PENDING.fetch_sub(1, Relaxed);
        PROBE_PENDING.store(0, Relaxed);
        assert_eq!(std::fs::read("probe").unwrap().len(), 4096);
    }
}

pub(crate) fn submission<T>(k: usize, f: impl FnOnce() -> T) -> T {
    let _timer = Clock::new(k);
    f()
}
