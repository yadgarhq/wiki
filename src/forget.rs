//! The forget loop (wiki plan W12 and WO10 (f2) as amended by docs#411;
//! ADR-1918, yaadgaar #1505).
//!
//! **WHY A LOOP.** wiki-db leaves a tombstone's forget marker unset on every
//! delete, and W11's sweep erases no tombstone whose marker is unset. The
//! marker says graph was told to forget the page. So something must set it,
//! or every deleted page is kept for ever.
//!
//! **MARK-ONLY, AND ONLY MARK-ONLY IN THIS BUILD.** While `graph.enqueue` is
//! false, each tick lists the tombstones whose marker is unset
//! (`ListPendingForgets`, at most [`ForgetLoop::batch`]) and records each marker
//! (`RecordForgetEnqueued`) without enqueueing anything: there is no graph to
//! tell. The enqueue arm (a `GRAPH_FORGET` job, then the marker) waits for
//! wiki to join graph's indexers allow-list and for `yadgar/graphapi/v1` to
//! exist (W12, yaadgaar #1017). Until then `graph.enqueue` true refuses the
//! boot: a mark-only loop running with it true would mark tombstones whose
//! forget was never enqueued, and graph would keep their excerpts.
//!
//! **THE EDGE (ADR-1918).** If `graph.enqueue` was true, a forget failed to
//! enqueue, and the knob is then turned false, mark-only marks that tombstone
//! with no forget ever enqueued, and graph keeps the excerpt.
//!
//! **ONE PAGE PER TICK.** A tick reads one page of at most `B` and records
//! each; a marked tombstone is never listed again, so the next tick reads the
//! next ones. A failed record leaves its marker unset, is counted, and a later
//! tick lists it again. Two replicas may record the same marker; the record is
//! idempotent by convergence in wiki-db, so that costs one extra call.
//!
//! **NO COMPILED-IN DEFAULT (ADR-0569).** The three knobs are required; each
//! refusal names its variable and its chart key.

use std::time::Duration;

use yadgar_dial::Deadline;

use crate::pb::yadgar::wiki::v1::{
    ListPendingForgetsRequest, PendingForget, RecordForgetEnqueuedRequest,
};
use crate::service::Wiki;

/// `graph.enqueue`, rendered "1" or "0".
pub const ENQUEUE_VARIABLE: &str = "GRAPH_ENQUEUE";
const ENQUEUE_CHART_KEY: &str = "graph.enqueue";
/// `forgetLoop.intervalSeconds`.
pub const INTERVAL_VARIABLE: &str = "WIKI_FORGET_LOOP_INTERVAL_SECONDS";
const INTERVAL_CHART_KEY: &str = "forgetLoop.intervalSeconds";
/// `forgetLoop.batchSize`.
pub const BATCH_VARIABLE: &str = "WIKI_FORGET_LOOP_BATCH_SIZE";
const BATCH_CHART_KEY: &str = "forgetLoop.batchSize";

/// The interval's bounds, in whole seconds: at least one tick a second at
/// most, and at least one an hour.
pub const MIN_INTERVAL_SECS: u64 = 1; // ADR-0569-EXCEPTION(CB): the schema's bound, held by tests/chart_forget_loop.rs.
pub const MAX_INTERVAL_SECS: u64 = 3600; // ADR-0569-EXCEPTION(CB): the schema's bound, held by tests/chart_forget_loop.rs.
/// The batch's cap: wiki-db's page cap for `ListPendingForgets`.
pub const MAX_BATCH: u32 = 500; // ADR-0569-EXCEPTION(CB): contract bound in wiki.proto.

/// What marks a tombstone once it is listed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Record the marker and enqueue nothing (`graph.enqueue` false).
    MarkOnly,
}

/// The loop's configuration, read from the environment at boot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgetLoop {
    pub mode: Mode,
    pub interval: Duration,
    /// The page size of each tick's list, `B`.
    pub batch: u32,
}

/// What one tick did, for the tests and the log.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Tick {
    /// Tombstones the list returned.
    pub listed: usize,
    /// Markers recorded.
    pub marked: usize,
    /// Calls that failed: the list, or one record each.
    pub failed: usize,
}

/// Records the loop marks, and the calls that failed by step.
const MARKED: &str = "yadgar_wiki_forget_marked_total";
const FAILURES: &str = "yadgar_wiki_forget_loop_failures_total";

impl ForgetLoop {
    /// The three knobs, read through `lookup`. Every one is required.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mode = match required(&lookup, ENQUEUE_VARIABLE, ENQUEUE_CHART_KEY)?.as_str() {
            "0" => Mode::MarkOnly,
            "1" => {
                return Err(format!(
                    "{ENQUEUE_VARIABLE} is \"1\", and this build cannot enqueue GRAPH_FORGET or \
                     GRAPH_INDEX: that arm waits for wiki to join graph's indexers allow-list \
                     (wiki plan W12, yaadgaar #1017). Set `{ENQUEUE_CHART_KEY}` to false. A \
                     mark-only loop running with it true would mark tombstones whose forget \
                     was never enqueued."
                ))
            }
            other => {
                return Err(format!(
                    "{ENQUEUE_VARIABLE} must be \"1\" or \"0\" and is {other:?}. The chart \
                     renders it from `{ENQUEUE_CHART_KEY}`, which has no default (ADR-0569)."
                ))
            }
        };
        let interval = bounded(
            &lookup,
            INTERVAL_VARIABLE,
            INTERVAL_CHART_KEY,
            MIN_INTERVAL_SECS,
            MAX_INTERVAL_SECS,
        )?;
        let batch = bounded(
            &lookup,
            BATCH_VARIABLE,
            BATCH_CHART_KEY,
            1,
            u64::from(MAX_BATCH),
        )?;
        Ok(Self {
            mode,
            interval: Duration::from_secs(interval),
            batch: u32::try_from(batch).map_err(|e| format!("{BATCH_VARIABLE}: {e}"))?,
        })
    }

    /// [`ForgetLoop::from_lookup`] over the process environment.
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }
}

/// A set, non-empty value, or a refusal naming the variable and chart key.
fn required(
    lookup: &impl Fn(&str) -> Option<String>,
    variable: &str,
    chart_key: &str,
) -> Result<String, String> {
    match lookup(variable) {
        Some(value) if !value.is_empty() => Ok(value),
        Some(_) => Err(format!(
            "{variable} is set but EMPTY. It has no compiled-in default (ADR-0569); the chart \
             renders it from `{chart_key}`."
        )),
        None => Err(format!(
            "{variable} is NOT SET. It has no compiled-in default (ADR-0569); the chart renders \
             it from `{chart_key}`."
        )),
    }
}

/// A whole number from `min` to `max`, or a refusal naming the variable.
fn bounded(
    lookup: &impl Fn(&str) -> Option<String>,
    variable: &str,
    chart_key: &str,
    min: u64,
    max: u64,
) -> Result<u64, String> {
    let raw = required(lookup, variable, chart_key)?;
    let n: u64 = raw.parse().map_err(|e| {
        format!("{variable} is {raw:?}, not a whole number ({e}); the chart renders it from `{chart_key}`.")
    })?;
    if n < min || n > max {
        return Err(format!(
            "{variable} is {n}; it is {min} to {max}. The chart renders it from `{chart_key}`."
        ));
    }
    Ok(n)
}

impl Wiki {
    /// One tick: list at most `B` tombstones whose marker is unset, and mark
    /// each. Never fails: a failed call is counted, logged and left for a
    /// later tick.
    pub async fn forget_tick(&self, config: &ForgetLoop) -> Tick {
        let request = ListPendingForgetsRequest {
            page_size: i32::try_from(config.batch).unwrap_or(i32::MAX),
            page_token: String::new(),
        };
        let listed = self
            .db(
                Deadline::none(),
                "ListPendingForgets",
                request,
                |mut c, r| async move { c.list_pending_forgets(r).await },
            )
            .await;
        let pages = match listed {
            Ok(response) => response.pages,
            Err(status) => {
                metrics::counter!(FAILURES, "step" => "list").increment(1);
                tracing::warn!(code = ?status.code(), message = status.message(),
                    "the forget loop could not list pending forgets; the next tick tries again");
                return Tick {
                    failed: 1,
                    ..Tick::default()
                };
            }
        };
        let mut tick = Tick {
            listed: pages.len(),
            ..Tick::default()
        };
        for page in pages {
            match config.mode {
                Mode::MarkOnly => {
                    if self.mark(page).await {
                        tick.marked += 1;
                    } else {
                        tick.failed += 1;
                    }
                }
            }
        }
        tick
    }

    /// Record one marker. `false` when wiki-db refused or was unreachable.
    async fn mark(&self, page: PendingForget) -> bool {
        let request = RecordForgetEnqueuedRequest {
            id: page.id.clone(),
            version: page.version,
        };
        let recorded = self
            .db(
                Deadline::none(),
                "RecordForgetEnqueued",
                request,
                |mut c, r| async move { c.record_forget_enqueued(r).await },
            )
            .await;
        match recorded {
            Ok(_) => {
                metrics::counter!(MARKED).increment(1);
                true
            }
            Err(status) => {
                metrics::counter!(FAILURES, "step" => "record").increment(1);
                tracing::warn!(id = %page.id, version = page.version, code = ?status.code(),
                    message = status.message(),
                    "the forget loop could not record a marker; a later tick tries again");
                false
            }
        }
    }
}

/// Tick every `config.interval`, for ever. The first tick runs one interval
/// after boot. A tick that overruns the interval delays the next one; ticks
/// never overlap.
pub async fn run(wiki: Wiki, config: ForgetLoop) {
    let mut ticker = tokio::time::interval_at(
        tokio::time::Instant::now() + config.interval,
        config.interval,
    );
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        let tick = wiki.forget_tick(&config).await;
        if tick.listed > 0 || tick.failed > 0 {
            tracing::info!(
                listed = tick.listed,
                marked = tick.marked,
                failed = tick.failed,
                mode = ?config.mode,
                "forget loop tick"
            );
        }
    }
}
