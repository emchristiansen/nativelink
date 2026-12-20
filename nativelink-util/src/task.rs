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

use core::pin::Pin;
use core::sync::atomic::{AtomicU64, Ordering};
use core::task::{Context as TaskContext, Poll};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::Future;
use hyper::rt::Executor;
use hyper_util::rt::tokio::TokioExecutor;
use opentelemetry::context::{Context, FutureExt};
use tokio::task::{JoinError, JoinHandle, spawn_blocking};
pub use tracing::error_span as __error_span;
use tracing::{Instrument, Span};

pub fn __spawn_with_span_and_context<F, T>(f: F, span: Span, ctx: Option<Context>) -> JoinHandle<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    // Entering a span makes the span's own OpenTelemetry context current, so
    // the context is attached inside the span and must be made inside it.
    let ctx = ctx.unwrap_or_else(|| span.in_scope(Context::current));
    let future = f.with_context(ctx).instrument(span);

    #[expect(clippy::disallowed_methods, reason = "purpose of the method")]
    match BLOCKING_STATS.try_with(Arc::clone) {
        Ok(stats) => tokio::spawn(BLOCKING_STATS.scope(stats, future)),
        Err(_) => tokio::spawn(future),
    }
}

pub fn __spawn_with_span<F, T>(f: F, span: Span) -> JoinHandle<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    // The span was created under the current context, so it already carries it.
    let future = f.instrument(span).with_current_context();

    #[expect(clippy::disallowed_methods, reason = "purpose of the method")]
    match BLOCKING_STATS.try_with(Arc::clone) {
        Ok(stats) => tokio::spawn(BLOCKING_STATS.scope(stats, future)),
        Err(_) => tokio::spawn(future),
    }
}

/// Sum before rounding so thousands of short waits remain visible.
#[derive(Debug, Default)]
pub struct Elapsed(AtomicU64);

impl Elapsed {
    pub(crate) fn add(&self, duration: Duration) {
        self.0
            .fetch_add(duration.as_nanos() as u64, Ordering::Relaxed);
    }

    pub fn millis(&self) -> u64 {
        Duration::from_nanos(self.0.load(Ordering::Relaxed)).as_millis() as u64
    }
}

/// Concurrent calls overlap, so these totals can exceed wall time.
#[derive(Debug, Default)]
pub struct BlockingStats {
    pub file_permit_wait: Elapsed,
    pub blocking_queue_wait: Elapsed,
    pub blocking_run: Elapsed,
}

tokio::task_local! {
    pub static BLOCKING_STATS: Arc<BlockingStats>;
}

pub fn __spawn_blocking<F, T>(f: F, span: Span) -> JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    #[expect(clippy::disallowed_methods, reason = "purpose of the method")]
    {
        let timing = BLOCKING_STATS
            .try_with(|stats| (stats.clone(), Instant::now()))
            .ok();
        spawn_blocking(move || {
            let Some((stats, queued)) = timing else {
                return span.in_scope(f);
            };
            let started = Instant::now();
            let result = span.in_scope(f);
            stats.blocking_run.add(started.elapsed());
            stats
                .blocking_queue_wait
                .add(started.duration_since(queued));
            result
        })
    }
}

#[macro_export]
macro_rules! background_spawn {
    ($name:expr, $fut:expr) => {{
        $crate::task::__spawn_with_span($fut, $crate::task::__error_span!($name))
    }};
    ($name:expr, $fut:expr, $($fields:tt)*) => {{
        $crate::task::__spawn_with_span($fut, $crate::task::__error_span!($name, $($fields)*))
    }};
    (name: $name:expr, fut: $fut:expr, target: $target:expr, $($fields:tt)*) => {{
        $crate::task::__spawn_with_span($fut, $crate::task::__error_span!(target: $target, $name, $($fields)*))
    }};
    (span: $span:expr, ctx: $ctx:expr, fut: $fut:expr) => {{
        $crate::task::__spawn_with_span_and_context($fut, $span, $ctx)
    }};
}

#[macro_export]
macro_rules! spawn {
    ($name:expr, $fut:expr) => {{
        $crate::task::JoinHandleDropGuard::new($crate::background_spawn!($name, $fut))
    }};
    ($name:expr, $fut:expr, $($fields:tt)*) => {{
        $crate::task::JoinHandleDropGuard::new($crate::background_spawn!($name, $fut, $($fields)*))
    }};
    (name: $name:expr, fut: $fut:expr, target: $target:expr, $($fields:tt)*) => {{
        $crate::task::JoinHandleDropGuard::new($crate::background_spawn!($name, $fut, target: $target, $($fields)*))
    }};
}

/// Runs a blocking closure on the blocking pool without waiting for it: unlike
/// [`spawn_blocking!`], dropping the returned handle does not abort the
/// closure. If the runtime shuts down before the closure starts, it is dropped
/// without running, so anything it must release has to be released by `Drop`.
#[macro_export]
macro_rules! background_spawn_blocking {
    ($name:expr, $fut:expr) => {{ $crate::task::__spawn_blocking($fut, $crate::task::__error_span!($name)) }};
}

#[macro_export]
macro_rules! spawn_blocking {
    ($name:expr, $fut:expr) => {{
        $crate::task::JoinHandleDropGuard::new($crate::task::__spawn_blocking($fut, $crate::task::__error_span!($name)))
    }};
    ($name:expr, $fut:expr, $($fields:tt)*) => {{
        $crate::task::JoinHandleDropGuard::new($crate::task::__spawn_blocking($fut, $crate::task::__error_span!($name, $($fields)*)))
    }};
    ($name:expr, $fut:expr, target: $target:expr) => {{
        $crate::task::JoinHandleDropGuard::new($crate::task::__spawn_blocking($fut, $crate::task::__error_span!(target: $target, $name)))
    }};
    ($name:expr, $fut:expr, target: $target:expr, $($fields:tt)*) => {{
        $crate::task::JoinHandleDropGuard::new($crate::task::__spawn_blocking($fut, $crate::task::__error_span!(target: $target, $name, $($fields)*)))
    }};
}

/// Simple wrapper that will abort a future that is running in another spawn in the
/// event that this handle gets dropped.
#[derive(Debug)]
#[must_use]
pub struct JoinHandleDropGuard<T> {
    inner: JoinHandle<T>,
}

impl<T> JoinHandleDropGuard<T> {
    pub const fn new(inner: JoinHandle<T>) -> Self {
        Self { inner }
    }
}

impl<T> Future for JoinHandleDropGuard<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.inner).poll(cx)
    }
}

impl<T> Drop for JoinHandleDropGuard<T> {
    fn drop(&mut self) {
        self.inner.abort();
    }
}

#[derive(Debug, Clone)]
pub struct TaskExecutor(TokioExecutor);

impl TaskExecutor {
    pub fn new() -> Self {
        Self(TokioExecutor::new())
    }
}

impl Default for TaskExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl<F> Executor<F> for TaskExecutor
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, fut: F) {
        background_spawn!("http_executor", fut);
    }
}
#[cfg(test)]
mod tests {
    use core::sync::atomic::Ordering;
    use std::sync::Arc;

    use nativelink_macro::nativelink_test;
    use opentelemetry::Context;
    use opentelemetry::trace::{SpanContext, TraceContextExt, TracerProvider};
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use tracing::instrument::WithSubscriber;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::layer::SubscriberExt;

    use super::{BLOCKING_STATS, BlockingStats};
    use crate::digest_hasher::{DigestHasherFunc, digest_hasher_func_from_context};

    fn seen() -> (DigestHasherFunc, SpanContext) {
        (
            digest_hasher_func_from_context(),
            Context::current().span().span_context().clone(),
        )
    }

    #[nativelink_test("crate")]
    async fn spawned_child_charges_blocking_io_to_parent() -> Result<(), Box<dyn core::error::Error>>
    {
        let stats = Arc::new(BlockingStats::default());
        let child = BLOCKING_STATS
            .scope(stats.clone(), async {
                crate::spawn!("child_metadata", crate::fs::metadata("."))
            })
            .await;
        assert!(child.await??.is_dir());

        // A single metadata call can finish before the first whole millisecond.
        assert!(stats.blocking_queue_wait.0.load(Ordering::Relaxed) > 0);
        assert!(stats.blocking_run.0.load(Ordering::Relaxed) > 0);
        Ok(())
    }

    #[nativelink_test("crate")]
    async fn spawned_task_runs_in_its_span_with_the_context_given() {
        let tracer = SdkTracerProvider::builder().build().tracer("test");
        let ((given, given_span), (not_given, not_given_span)) = async {
            let span = tracing::info_span!("given");
            let ctx = span.in_scope(|| Context::current_with_value(DigestHasherFunc::Blake3));
            let given_span = span.context().span().span_context().clone();
            let given = background_spawn!(span: span, ctx: Some(ctx), fut: async { seen() });

            let span = tracing::info_span!("not_given");
            let not_given_span = span.context().span().span_context().clone();
            let not_given = background_spawn!(span: span, ctx: None, fut: async { seen() });
            (
                (given.await.unwrap(), given_span),
                (not_given.await.unwrap(), not_given_span),
            )
        }
        .with_subscriber(
            tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer)),
        )
        .await;
        assert_eq!(given, (DigestHasherFunc::Blake3, given_span));
        assert_eq!(not_given.1, not_given_span);
    }
}
