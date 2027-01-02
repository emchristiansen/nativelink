// Copyright 2024 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The worker's action future is a long chain of combinators; proving it
// Send for the spawn walks the whole chain, and the default limit of 128 is
// a few steps short of it on the sanitizer toolchain.
#![recursion_limit = "256"]

use clap::Parser;
use futures::future::try_join_all;
use mimalloc::MiMalloc;
use nativelink_config::cas_server::{CasConfig, GlobalConfig};
use nativelink_config::stores::ConfigDigestHashFunction;
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_util::common::fs::set_open_file_limit;
use nativelink_util::constants::{BLOCKING_THREAD_KEEP_ALIVE, MAX_BLOCKING_THREADS};
use nativelink_util::digest_hasher::{DigestHasherFunc, set_default_digest_hasher_func};
use nativelink_util::fs;
use nativelink_util::shutdown_guard::ShutdownGuard;
use nativelink_util::store_trait::{
    DEFAULT_DIGEST_SIZE_HEALTH_CHECK_CFG, set_default_digest_size_health_check,
};
use nativelink_util::telemetry::{init_stderr_tracing, init_tracing};
use tokio::select;
#[cfg(target_family = "unix")]
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::oneshot::Sender;
use tokio::sync::{broadcast, oneshot};
use tracing::trace_span;
use tracing::warn;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Broadcast Channel Capacity
/// Note: The actual capacity may be greater than the provided capacity.
const BROADCAST_CAPACITY: usize = 1;

fn install_default_rustls_crypto_provider() {
    drop(tokio_rustls::rustls::crypto::ring::default_provider().install_default());
}

/// Backend for bazel remote execution / cache API.
#[derive(Parser, Debug)]
#[clap(
    author = "Trace Machina, Inc. <nativelink@tracemachina.com>",
    version,
    about,
    long_about = None
)]
struct Args {
    /// Config file to use.
    #[clap(value_parser)]
    config_file: String,

    /// Validate the configuration and exit without starting any services.
    #[clap(long)]
    check: bool,
}

async fn inner_main(
    cfg: CasConfig,
    shutdown_tx: broadcast::Sender<ShutdownGuard>,
    scheduler_shutdown_tx: Sender<()>,
    signal_rx: oneshot::Receiver<i32>,
) -> Result<Option<i32>, Error> {
    let mut server =
        nativelink::build_server(cfg, shutdown_tx.clone(), scheduler_shutdown_tx).await?;

    let mut roots = try_join_all(core::mem::take(&mut server.root_futures));
    let result = select! {
        biased;
        Ok(code) = signal_rx => {
            return Ok(Some(server.finish_signal_shutdown(&shutdown_tx, code)));
        }
        result = &mut roots => result.map(|_| ()),
        result = &mut server.single_use_complete_rx, if server.single_use_enabled => {
            result.map_err(|err| make_err!(Code::Internal, "Single-use worker completion channel closed: {err}"))
        },
    };
    if let Err(e) = result {
        panic!("{e:?}");
    }

    Ok(None)
}

// sharded-slab DefaultConfig::MAX_THREADS depends on pointer width.
const REGISTRY_LIMIT: usize = if usize::BITS == 64 { 4_096 } else { 128 };
// The main thread and OpenTelemetry log, metric and trace exporters run outside Tokio.
// Linux adds the placement pool and a single launcher reaper.
// The two-worker QoS runtime only exists in tests.
#[cfg(target_os = "linux")]
const OTHER_THREADS: usize = 1 + 3 + nativelink_worker::action_cgroup::PLACEMENT_THREADS + 1;
#[cfg(not(target_os = "linux"))]
const OTHER_THREADS: usize = 1 + 3;
// Reserve space for transient threads and future library changes.
const THREAD_MARGIN: usize = if usize::BITS == 64 { 232 } else { 8 };

#[derive(Debug)]
struct ThreadBudgetExceeded {
    workers: usize,
    blocking: usize,
    other: usize,
    margin: usize,
    registry_limit: usize,
}

impl core::fmt::Display for ThreadBudgetExceeded {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "need {} workers + {} blocking + {} other threads + {} margin below tracing registry limit {}",
            self.workers, self.blocking, self.other, self.margin, self.registry_limit
        )
    }
}

impl core::error::Error for ThreadBudgetExceeded {}

fn blocking_threads(workers: usize) -> Result<usize, ThreadBudgetExceeded> {
    // Tokio needs at least one blocking thread even when the workers consume the budget.
    let available = REGISTRY_LIMIT.saturating_sub(OTHER_THREADS + THREAD_MARGIN + 1);
    let blocking = available
        .saturating_sub(workers)
        .clamp(1, MAX_BLOCKING_THREADS);
    if workers.saturating_add(blocking + OTHER_THREADS + THREAD_MARGIN) >= REGISTRY_LIMIT {
        return Err(ThreadBudgetExceeded {
            workers,
            blocking,
            other: OTHER_THREADS,
            margin: THREAD_MARGIN,
            registry_limit: REGISTRY_LIMIT,
        });
    }
    Ok(blocking)
}

fn main() -> Result<(), Box<dyn core::error::Error>> {
    nativelink_util::abort::exit_on_abort();

    #[cfg(unix)]
    {
        use std::ffi::OsStr;

        use nativelink_store::executable_copy;
        #[cfg(target_os = "linux")]
        use nativelink_worker::action_cgroup::launcher;

        let mut args = std::env::args_os().skip(1);
        let command = args.next();
        if command.as_deref() == Some(OsStr::new(executable_copy::SUBCOMMAND)) {
            executable_copy::enter();
        }
        #[cfg(target_os = "linux")]
        if command.as_deref() == Some(OsStr::new(launcher::SUBCOMMAND)) {
            return Ok(launcher::enter(args)?);
        }
    }

    install_default_rustls_crypto_provider();

    let args = Args::parse();

    // `--check` runs before any runtime is built, so it validates fully
    // offline and exits without starting a serving runtime, binding a
    // socket, connecting to a backend, or creating any store directories.
    if args.check {
        // The parser logs deprecations through `tracing`; without a
        // subscriber they would be dropped.
        init_stderr_tracing();
        let code = nativelink::check_config(
            &args.config_file,
            &mut std::io::stdout().lock(),
            &mut std::io::stderr().lock(),
        )?;
        std::process::exit(code);
    }

    // Set QoS to USER_INITIATED on the main thread *before* the tokio
    // runtime is built so the spawned worker threads inherit P-core
    // scheduling preference via pthread QoS inheritance on Apple
    // Silicon. `on_thread_start` below is a belt-and-suspenders hook
    // for any thread that misses the inherited class (e.g. tokio
    // blocking pool threads created lazily). No-op on non-macOS.
    let _ = nativelink_worker::qos::set_user_initiated();

    // Resolve Tokio's default once so the builder uses exactly the count we checked.
    let workers = match std::env::var("TOKIO_WORKER_THREADS") {
        Ok(value) => value.parse::<core::num::NonZeroUsize>()?.get(),
        Err(std::env::VarError::NotPresent) => {
            std::thread::available_parallelism().map_or(1, core::num::NonZeroUsize::get)
        }
        Err(error) => return Err(error.into()),
    };
    let blocking = blocking_threads(workers)?;
    #[expect(clippy::disallowed_methods, reason = "starting main runtime")]
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    // An unoptimized build keeps copies of each awaited future on the stack,
    // and a worker's deepest store reads come close to the 2 MiB default.
    // `RUST_MIN_STACK` still decides when it is set.
    if cfg!(debug_assertions) && std::env::var_os("RUST_MIN_STACK").is_none() {
        builder.thread_stack_size(8 * 1024 * 1024);
    }
    let runtime = builder
        .worker_threads(workers)
        .max_blocking_threads(blocking)
        .thread_keep_alive(BLOCKING_THREAD_KEEP_ALIVE)
        .on_thread_start(|| {
            let _ = nativelink_worker::qos::set_user_initiated();
        })
        .enable_all()
        .build()?;

    // The OTLP exporters need to run in a Tokio context
    // Do this first so all the other logging works
    #[expect(clippy::disallowed_methods, reason = "tracing init on main runtime")]
    runtime.block_on(async { tokio::spawn(async { init_tracing().await }).await? })?;

    // Move the server into `<service>/scheduler` and enable delegated controllers
    // before any worker starts or action runs. Falls back cleanly with one log line
    // if the service cgroup is not delegated.
    nativelink_worker::action_cgroup::setup_delegated_cgroups();
    #[expect(
        clippy::disallowed_methods,
        reason = "cgroup reporting on main runtime"
    )]
    runtime.spawn(nativelink_worker::action_cgroup::log_group_churn());
    #[expect(
        clippy::disallowed_methods,
        reason = "sample the main runtime after OTLP initialization"
    )]
    runtime.spawn(nativelink_util::metrics::sample_runtime(runtime.metrics()));

    // Parse after tracing is up, so the parser's warnings are logged.
    let mut cfg = CasConfig::try_from_json5_file(&args.config_file)?;

    let global_cfg = if let Some(global_cfg) = &mut cfg.global {
        if global_cfg.max_open_files == 0 {
            global_cfg.max_open_files = fs::DEFAULT_OPEN_FILE_LIMIT;
        }
        if global_cfg.default_digest_size_health_check == 0 {
            global_cfg.default_digest_size_health_check = DEFAULT_DIGEST_SIZE_HEALTH_CHECK_CFG;
        }

        *global_cfg
    } else {
        GlobalConfig {
            max_open_files: fs::DEFAULT_OPEN_FILE_LIMIT,
            default_digest_hash_function: None,
            default_digest_size_health_check: DEFAULT_DIGEST_SIZE_HEALTH_CHECK_CFG,
        }
    };
    set_open_file_limit(global_cfg.max_open_files);
    set_default_digest_hasher_func(DigestHasherFunc::from(
        global_cfg
            .default_digest_hash_function
            .unwrap_or(ConfigDigestHashFunction::Sha256),
    ))?;
    set_default_digest_size_health_check(global_cfg.default_digest_size_health_check)?;

    // Connected clients receive the shutdown broadcast as the serving tasks are dropped.
    let (shutdown_tx, _) = broadcast::channel::<ShutdownGuard>(BROADCAST_CAPACITY);

    let (scheduler_shutdown_tx, _scheduler_shutdown_rx) = oneshot::channel();
    let (signal_tx, signal_rx) = oneshot::channel();

    // Not used on platforms without a signal handler
    #[cfg(not(any(target_family = "unix", windows)))]
    drop(signal_tx);

    // SIGINT takes the SIGTERM path: a worker stopped from a terminal
    // drains like one stopped by its supervisor. A second SIGINT during
    // the drain exits at once, for the operator who meant it.
    #[cfg(target_family = "unix")]
    #[expect(clippy::disallowed_methods, reason = "signal handler on main runtime")]
    runtime.spawn(async move {
        let mut sigterm = signal(SignalKind::terminate()).expect("Failed to listen to SIGTERM");
        let mut sigint = signal(SignalKind::interrupt()).expect("Failed to listen to SIGINT");
        let exit_code = tokio::select! {
            _ = sigterm.recv() => { warn!("Process terminated via SIGTERM"); nativelink::SIGTERM_EXIT_CODE }
            _ = sigint.recv() => { warn!("Process terminated via SIGINT; send it again to exit at once"); 130 }
        };
        tokio::spawn(async move {
            sigint.recv().await;
            eprintln!("User terminated process via second SIGINT");
            std::process::exit(130);
        });
        let _ = signal_tx.send(exit_code);
    });

    // Keep shutdown_tx alive on Windows and drain cleanly on console/supervisor
    // termination signals. CTRL_LOGOFF is deliberately omitted because Windows
    // delivers it to services whenever any interactive user logs off.
    #[cfg(windows)]
    #[expect(clippy::disallowed_methods, reason = "signal handler on main runtime")]
    runtime.spawn(async move {
        use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};

        let mut sig_ctrl_c = ctrl_c().expect("Failed to listen to CTRL_C");
        let mut sig_ctrl_break = ctrl_break().expect("Failed to listen to CTRL_BREAK");
        let mut sig_ctrl_close = ctrl_close().expect("Failed to listen to CTRL_CLOSE");
        let mut sig_ctrl_shutdown = ctrl_shutdown().expect("Failed to listen to CTRL_SHUTDOWN");
        let exit_code = tokio::select! {
            _ = sig_ctrl_c.recv() => { warn!("Process terminated via CTRL_C; send it again to exit at once"); 130 }
            _ = sig_ctrl_break.recv() => { warn!("Process terminated via CTRL_BREAK"); nativelink::SIGTERM_EXIT_CODE }
            _ = sig_ctrl_close.recv() => { warn!("Process terminated via CTRL_CLOSE"); nativelink::SIGTERM_EXIT_CODE }
            _ = sig_ctrl_shutdown.recv() => { warn!("Process terminated via CTRL_SHUTDOWN"); nativelink::SIGTERM_EXIT_CODE }
        };
        tokio::spawn(async move {
            sig_ctrl_c.recv().await;
            eprintln!("User terminated process via second CTRL_C");
            std::process::exit(130);
        });
        let _ = signal_tx.send(exit_code);
    });

    #[expect(clippy::disallowed_methods, reason = "waiting on everything to finish")]
    let exit_code = runtime
        .block_on(async {
            trace_span!("main")
                .in_scope(|| async {
                    inner_main(cfg, shutdown_tx, scheduler_shutdown_tx, signal_rx).await
                })
                .await
        })
        .err_tip(|| "main() function failed")?;
    if let Some(code) = exit_code {
        std::process::exit(code);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_budget_is_strict_even_for_large_worker_counts() {
        let last = REGISTRY_LIMIT - OTHER_THREADS - THREAD_MARGIN - 2;
        assert_eq!(blocking_threads(last).unwrap(), 1);
        let error = blocking_threads(last + 1).unwrap_err();
        assert_eq!(
            error.workers + error.blocking + error.other + error.margin,
            error.registry_limit
        );
        assert!(blocking_threads(usize::MAX).is_err());
    }

    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    #[test]
    fn blocking_pool_shrinks_above_256_workers() {
        assert_eq!(blocking_threads(1).unwrap(), 3_584);
        assert_eq!(blocking_threads(256).unwrap(), 3_584);
        assert_eq!(blocking_threads(512).unwrap(), 3_328);
    }

    #[nativelink_macro::nativelink_test]
    async fn signal_returns_exit_code_at_once_and_writes_nothing() -> Result<(), Error> {
        let root = nativelink_util::common::make_temp_path("shutdown").replace('\\', "/");
        let config = CasConfig::try_from_json5_str(&format!(
            r#"{{
            stores: [{{name: "cas", fast_slow: {{
                fast: {{filesystem: {{content_path: "{root}/fast", temp_path: "{root}/fast-tmp"}}}},
                slow: {{filesystem: {{content_path: "{root}/slow", temp_path: "{root}/slow-tmp"}}}}
            }} }}], servers: []
        }}"#
        ))?;
        let (shutdown, _) = broadcast::channel(1);
        let (scheduler, _receiver) = oneshot::channel();
        let (signal, received) = oneshot::channel();
        signal.send(nativelink::SIGTERM_EXIT_CODE).unwrap();
        assert_eq!(
            inner_main(config, shutdown, scheduler, received).await?,
            Some(nativelink::SIGTERM_EXIT_CODE)
        );
        for tier in ["fast", "slow"] {
            assert!(
                !std::path::Path::new(&root)
                    .join(tier)
                    .join(".nativelink-index")
                    .exists()
            );
        }
        Ok(())
    }
}
