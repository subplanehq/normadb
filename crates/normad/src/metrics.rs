//! A small Prometheus registry (`GET /metrics`).
//!
//! No metrics crate: plain atomics for the unlabeled values and
//! `parking_lot::Mutex`-guarded maps for labeled counters and histograms.
//! Every map is keyed by a bounded label set (route templates, error codes,
//! database names, fixed task and outcome names), so cardinality stays
//! bounded. With [`MetricsDbLabelMode::ConfiguredOnly`] databases opened
//! from `db_root` share the [`DYNAMIC_DB_LABEL`] label, and with
//! [`MetricsDbLabelMode::Aggregate`] every database shares
//! [`AGGREGATE_DB_LABEL`]. [`Metrics::render`] produces the text exposition format,
//! version 0.0.4.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

pub use crate::config::MetricsDbLabelMode;

/// The `db` label of databases opened from `db_root` under
/// [`MetricsDbLabelMode::ConfiguredOnly`].
pub const DYNAMIC_DB_LABEL: &str = "__dynamic__";

/// The `db` label of every database under [`MetricsDbLabelMode::Aggregate`].
pub const AGGREGATE_DB_LABEL: &str = "__all__";

/// The `Content-Type` of the exposition format.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Upper bounds of the latency histogram buckets, in seconds.
pub const LATENCY_BUCKETS: [f64; 12] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Upper bounds of the `normad_wal_group_size` buckets, in operations.
pub const GROUP_SIZE_BUCKETS: [f64; 8] = [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0];

const LATENCY_LEN: usize = LATENCY_BUCKETS.len();
const GROUP_SIZE_LEN: usize = GROUP_SIZE_BUCKETS.len();

/// A maintenance task run by the background loops.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MaintenanceTask {
    /// Write-ahead log flush to a level-0 segment.
    WalFlush,
    /// Compaction.
    Compact,
    /// Garbage collection (plan + sweep).
    Gc,
    /// Verification.
    Verify,
}

impl MaintenanceTask {
    /// The label value.
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WalFlush => "wal_flush",
            Self::Compact => "compact",
            Self::Gc => "gc",
            Self::Verify => "verify",
        }
    }
}

/// The outcome of one maintenance run.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MaintenanceOutcome {
    /// The task ran and succeeded.
    Ok,
    /// There was nothing to do (no plan, no commit yet).
    Skipped,
    /// The task failed.
    Error,
}

impl MaintenanceOutcome {
    /// The label value.
    #[must_use]
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Skipped => "skipped",
            Self::Error => "error",
        }
    }
}

/// A fixed-bucket histogram over `bounds` (non-cumulative counts;
/// cumulated on render).
#[derive(Clone, Debug)]
struct Histogram<const N: usize> {
    buckets: [u64; N],
    count: u64,
    sum: f64,
}

impl<const N: usize> Default for Histogram<N> {
    fn default() -> Self {
        Self {
            buckets: [0; N],
            count: 0,
            sum: 0.0,
        }
    }
}

impl<const N: usize> Histogram<N> {
    fn observe(&mut self, bounds: &[f64; N], secs: f64) {
        if let Some(i) = bounds.iter().position(|b| secs <= *b) {
            if let Some(slot) = self.buckets.get_mut(i) {
                *slot = slot.saturating_add(1);
            }
        }
        self.count = self.count.saturating_add(1);
        self.sum += secs;
    }
}

#[derive(Debug, Default)]
struct Family {
    counters: BTreeMap<Vec<String>, u64>,
}

#[derive(Debug)]
struct HistFamily<const N: usize = LATENCY_LEN> {
    hists: BTreeMap<Vec<String>, Histogram<N>>,
}

impl<const N: usize> Default for HistFamily<N> {
    fn default() -> Self {
        Self {
            hists: BTreeMap::new(),
        }
    }
}

/// A histogram family over [`GROUP_SIZE_BUCKETS`].
type SizeFamily = HistFamily<GROUP_SIZE_LEN>;

/// The process-wide registry.
#[derive(Debug)]
pub struct Metrics {
    started: Instant,
    http_requests: Mutex<Family>,
    http_duration: Mutex<HistFamily>,
    errors: Mutex<Family>,
    queries: Mutex<Family>,
    query_duration: Mutex<HistFamily>,
    commits: Mutex<Family>,
    commit_duration: Mutex<HistFamily>,
    maintenance: Mutex<Family>,
    wal_flushes: Mutex<Family>,
    wal_commit_duration: Mutex<HistFamily>,
    wal_group_size: Mutex<SizeFamily>,
    /// Per open database: its `db` label and the write-ahead log entries of
    /// the newest head it observed.
    wal_entries: Mutex<BTreeMap<String, (String, u64)>>,
    /// Requests currently being served.
    in_flight: AtomicU64,
    /// Database handles evicted to stay within `max_open_databases`.
    handles_evicted: AtomicU64,
    /// Database handles currently open.
    databases_open: AtomicU64,
    /// Committers currently running.
    committers_active: AtomicU64,
    /// Idle committers stopped while their handle stayed open.
    committers_evicted: AtomicU64,
    /// How the `db` label is filled.
    db_label_mode: MetricsDbLabelMode,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Decrements the in-flight gauge when dropped.
#[derive(Debug)]
pub struct InFlightGuard<'a>(&'a AtomicU64);

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Builds an owned label key. Callers build it before taking a family lock,
/// so the allocations stay outside the critical section.
fn key<const N: usize>(values: [&str; N]) -> Vec<String> {
    values.iter().map(|v| (*v).to_owned()).collect()
}

/// Increments the counter at `key`.
fn bump(family: &Mutex<Family>, key: Vec<String>) {
    let mut fam = family.lock();
    let n = fam.counters.entry(key).or_default();
    *n = n.saturating_add(1);
    drop(fam);
}

/// Records `elapsed` in the histogram at `key`.
fn observe(family: &Mutex<HistFamily>, key: Vec<String>, elapsed: Duration) {
    let secs = elapsed.as_secs_f64();
    family
        .lock()
        .hists
        .entry(key)
        .or_default()
        .observe(&LATENCY_BUCKETS, secs);
}

impl Metrics {
    /// An empty registry; uptime counts from now.
    #[must_use]
    pub fn new() -> Self {
        Self {
            started: Instant::now(),
            http_requests: Mutex::default(),
            http_duration: Mutex::default(),
            errors: Mutex::default(),
            queries: Mutex::default(),
            query_duration: Mutex::default(),
            commits: Mutex::default(),
            commit_duration: Mutex::default(),
            maintenance: Mutex::default(),
            wal_flushes: Mutex::default(),
            wal_commit_duration: Mutex::default(),
            wal_group_size: Mutex::default(),
            wal_entries: Mutex::default(),
            in_flight: AtomicU64::new(0),
            handles_evicted: AtomicU64::new(0),
            databases_open: AtomicU64::new(0),
            committers_active: AtomicU64::new(0),
            committers_evicted: AtomicU64::new(0),
            db_label_mode: MetricsDbLabelMode::All,
        }
    }

    /// The same registry filling the `db` label as `mode` says.
    #[must_use]
    pub fn with_db_label_mode(mut self, mode: MetricsDbLabelMode) -> Self {
        self.db_label_mode = mode;
        self
    }

    /// How the `db` label is filled.
    #[must_use]
    #[inline]
    pub fn db_label_mode(&self) -> MetricsDbLabelMode {
        self.db_label_mode
    }

    /// The `db` label of database `db`; `configured` is false for a
    /// database opened from `db_root`.
    #[must_use]
    #[inline]
    pub fn effective_db_label<'a>(&self, db: &'a str, configured: bool) -> &'a str {
        match self.db_label_mode {
            MetricsDbLabelMode::All => db,
            MetricsDbLabelMode::ConfiguredOnly if configured => db,
            MetricsDbLabelMode::ConfiguredOnly => DYNAMIC_DB_LABEL,
            MetricsDbLabelMode::Aggregate => AGGREGATE_DB_LABEL,
        }
    }

    /// Records a committer started.
    pub fn committer_started(&self) {
        self.committers_active.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a committer stopped (evicted, or dropped with its handle).
    pub fn committer_stopped(&self) {
        let _ = self
            .committers_active
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                Some(n.saturating_sub(1))
            });
    }

    /// Records an idle committer evicted.
    pub fn record_committer_eviction(&self) {
        self.committers_evicted.fetch_add(1, Ordering::Relaxed);
    }

    /// How many committers are running.
    #[must_use]
    pub fn committers_active(&self) -> u64 {
        self.committers_active.load(Ordering::Relaxed)
    }

    /// How many idle committers were evicted since start-up.
    #[must_use]
    pub fn committers_evicted(&self) -> u64 {
        self.committers_evicted.load(Ordering::Relaxed)
    }

    /// Marks a request in flight until the guard drops.
    #[must_use = "the request counts as in flight only while the guard lives"]
    pub fn track_in_flight(&self) -> InFlightGuard<'_> {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        InFlightGuard(&self.in_flight)
    }

    /// Records one HTTP request.
    pub fn record_http(&self, route: &str, method: &str, status: u16, elapsed: Duration) {
        bump(
            &self.http_requests,
            vec![route.to_owned(), method.to_owned(), status.to_string()],
        );
        observe(&self.http_duration, key([route]), elapsed);
    }

    /// Records one error response by its envelope code.
    pub fn record_error(&self, code: &str) {
        bump(&self.errors, key([code]));
    }

    /// Records one query served by the engine.
    pub fn record_query(&self, db: &str, endpoint: &str, elapsed: Duration) {
        bump(&self.queries, key([db, endpoint]));
        observe(&self.query_duration, key([db, endpoint]), elapsed);
    }

    /// Records one commit of `kind` (`batch`, `reviews`, `compaction`, ...).
    pub fn record_commit(&self, db: &str, kind: &str, elapsed: Duration) {
        bump(&self.commits, key([db, kind]));
        observe(&self.commit_duration, key([db, kind]), elapsed);
    }

    /// Records one background maintenance run.
    pub fn record_maintenance(&self, db: &str, task: MaintenanceTask, outcome: MaintenanceOutcome) {
        bump(
            &self.maintenance,
            key([db, task.as_str(), outcome.as_str()]),
        );
    }

    /// Records one write-ahead log flush of database `db` for `reason`
    /// (`entries`, `bytes`, `passages`, `age`, `forced`, `erasure`).
    pub fn record_wal_flush(&self, db: &str, reason: &str) {
        bump(&self.wal_flushes, key([db, reason]));
    }

    /// Records one operation committed through the write-ahead log of
    /// database `db`, from submission to its durable outcome.
    pub fn record_wal_commit(&self, db: &str, elapsed: Duration) {
        observe(&self.wal_commit_duration, key([db]), elapsed);
    }

    /// Records the number of operations one group commit of database `db`
    /// carried.
    pub fn record_wal_group_size(&self, db: &str, ops: u64) {
        let n = ops as f64;
        self.wal_group_size
            .lock()
            .hists
            .entry(key([db]))
            .or_default()
            .observe(&GROUP_SIZE_BUCKETS, n);
    }

    /// Sets the write-ahead log entries held by the newest head of
    /// database `db` observed, reported under the `db` label `label`.
    pub fn set_wal_entries(&self, db: &str, label: &str, entries: u64) {
        if let Some(slot) = self.wal_entries.lock().get_mut(db) {
            slot.1 = entries;
            return;
        }
        let (db, label) = (db.to_owned(), label.to_owned());
        self.wal_entries.lock().insert(db, (label, entries));
    }

    /// Stops reporting the write-ahead log entries of database `db` (its
    /// handle closed).
    pub fn forget_wal_entries(&self, db: &str) {
        self.wal_entries.lock().remove(db);
    }

    /// The write-ahead log entries reported under the `db` label `label`,
    /// summed over the databases sharing it (for tests and diagnostics).
    #[must_use]
    pub fn wal_entries(&self, label: &str) -> u64 {
        self.wal_entries
            .lock()
            .values()
            .filter(|(l, _)| l == label)
            .fold(0u64, |a, (_, n)| a.saturating_add(*n))
    }

    /// How many write-ahead log flushes of database `db` were recorded,
    /// over every reason (for tests and diagnostics).
    #[must_use]
    pub fn wal_flushes(&self, db: &str) -> u64 {
        self.wal_flushes
            .lock()
            .counters
            .iter()
            .filter(|(k, _)| k.first().is_some_and(|d| d == db))
            .fold(0u64, |a, (_, n)| a.saturating_add(*n))
    }

    /// The count of maintenance runs with these labels (for tests and
    /// diagnostics).
    #[must_use]
    pub fn maintenance_runs(
        &self,
        db: &str,
        task: MaintenanceTask,
        outcome: MaintenanceOutcome,
    ) -> u64 {
        let k = key([db, task.as_str(), outcome.as_str()]);
        self.maintenance
            .lock()
            .counters
            .get(&k)
            .copied()
            .unwrap_or(0)
    }

    /// Records `count` database handles evicted.
    pub fn record_evictions(&self, count: usize) {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        self.handles_evicted.fetch_add(count, Ordering::Relaxed);
    }

    /// How many database handles were evicted since start-up.
    #[must_use]
    pub fn handles_evicted(&self) -> u64 {
        self.handles_evicted.load(Ordering::Relaxed)
    }

    /// Sets how many database handles are open.
    pub fn set_databases_open(&self, count: usize) {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        self.databases_open.store(count, Ordering::Relaxed);
    }

    /// How many database handles are open.
    #[must_use]
    pub fn databases_open(&self) -> u64 {
        self.databases_open.load(Ordering::Relaxed)
    }

    /// Seconds since the registry was created.
    #[must_use]
    pub fn uptime(&self) -> Duration {
        self.started.elapsed()
    }

    /// Renders every metric in the text exposition format.
    ///
    /// Everything is written straight into one pre-sized buffer
    /// (`mem-write-over-format`): no per-line `format!`, label `Vec` or
    /// `join`. Each family lock is held only while that family is written.
    #[must_use]
    pub fn render(&self, databases_registered: usize) -> String {
        let mut out = String::with_capacity(8192);
        counter_family(
            &mut out,
            "normad_http_requests_total",
            "HTTP requests served, by route template, method and status.",
            &["route", "method", "status"],
            &self.http_requests.lock(),
        );
        hist_family(
            &mut out,
            "normad_http_request_duration_seconds",
            "HTTP request latency, by route template.",
            &["route"],
            &self.http_duration.lock(),
            bucket_labels(),
        );
        counter_family(
            &mut out,
            "normad_errors_total",
            "Error responses, by error envelope code.",
            &["code"],
            &self.errors.lock(),
        );
        counter_family(
            &mut out,
            "normad_queries_total",
            "Reads served by the query engine, by database and endpoint.",
            &["db", "endpoint"],
            &self.queries.lock(),
        );
        hist_family(
            &mut out,
            "normad_query_duration_seconds",
            "Query engine latency, by database and endpoint.",
            &["db", "endpoint"],
            &self.query_duration.lock(),
            bucket_labels(),
        );
        counter_family(
            &mut out,
            "normad_commits_total",
            "Commits made by this process, by database and kind.",
            &["db", "kind"],
            &self.commits.lock(),
        );
        hist_family(
            &mut out,
            "normad_commit_duration_seconds",
            "Commit latency, by database and kind.",
            &["db", "kind"],
            &self.commit_duration.lock(),
            bucket_labels(),
        );
        counter_family(
            &mut out,
            "normad_maintenance_runs_total",
            "Background maintenance runs, by database, task and outcome.",
            &["db", "task", "outcome"],
            &self.maintenance.lock(),
        );
        counter_family(
            &mut out,
            "normad_wal_flushes_total",
            "Write-ahead log flushes to level-0 segments, by database and reason.",
            &["db", "reason"],
            &self.wal_flushes.lock(),
        );
        hist_family(
            &mut out,
            "normad_wal_commit_duration_seconds",
            "Latency of operations committed through the write-ahead log, by database.",
            &["db"],
            &self.wal_commit_duration.lock(),
            bucket_labels(),
        );
        hist_family(
            &mut out,
            "normad_wal_group_size",
            "Operations carried by one write-ahead log group commit, by database (observed when the next group commits).",
            &["db"],
            &self.wal_group_size.lock(),
            size_bucket_labels(),
        );
        {
            let mut by_label: BTreeMap<String, u64> = BTreeMap::new();
            let map = self.wal_entries.lock();
            for (label, n) in map.values() {
                match by_label.get_mut(label) {
                    Some(slot) => *slot = slot.saturating_add(*n),
                    None => {
                        by_label.insert(label.clone(), *n);
                    }
                }
            }
            drop(map);
            header(
                &mut out,
                "normad_wal_entries",
                "Write-ahead log entries held by the newest head observed, by database.",
                "gauge",
            );
            for (label, n) in by_label {
                out.push_str("normad_wal_entries{db=\"");
                write_escaped(&mut out, &label);
                let _ = writeln!(out, "\"}} {n}");
            }
        }
        gauge(
            &mut out,
            "normad_databases_registered",
            "Databases registered in this process.",
            GaugeValue::Int(u64::try_from(databases_registered).unwrap_or(u64::MAX)),
        );
        gauge(
            &mut out,
            "normad_databases_open",
            "Database handles currently open in this process.",
            GaugeValue::Int(self.databases_open()),
        );
        header(
            &mut out,
            "normad_database_handles_evicted_total",
            "Idle database handles evicted to stay within max_open_databases.",
            "counter",
        );
        let _ = writeln!(
            out,
            "normad_database_handles_evicted_total {}",
            self.handles_evicted()
        );
        gauge(
            &mut out,
            "normad_committers_active",
            "Committers currently running in this process.",
            GaugeValue::Int(self.committers_active()),
        );
        header(
            &mut out,
            "normad_committers_evicted_total",
            "Idle committers stopped while their database handle stayed open.",
            "counter",
        );
        let _ = writeln!(
            out,
            "normad_committers_evicted_total {}",
            self.committers_evicted()
        );
        gauge(
            &mut out,
            "normad_http_requests_in_flight",
            "HTTP requests currently being served.",
            GaugeValue::Int(self.in_flight.load(Ordering::Relaxed)),
        );
        gauge(
            &mut out,
            "normad_uptime_seconds",
            "Seconds since the process started serving.",
            GaugeValue::Float(self.uptime().as_secs_f64()),
        );
        out
    }
}

/// Writes `v` as an escaped label value (backslash, double quote,
/// newline) directly into `out`.
fn write_escaped(out: &mut String, v: &str) {
    if !v.contains(['\\', '"', '\n']) {
        out.push_str(v);
        return;
    }
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
}

/// Escapes a label value (backslash, double quote, newline).
#[cfg(test)]
fn escape(v: &str) -> String {
    let mut s = String::with_capacity(v.len());
    write_escaped(&mut s, v);
    s
}

/// Writes `{k="v",...}` (plus an optional trailing `le` label) into `out`;
/// nothing when there are no labels.
fn write_labels(out: &mut String, names: &[&str], values: &[String], le: Option<&str>) {
    if names.is_empty() && le.is_none() {
        return;
    }
    out.push('{');
    let mut first = true;
    for (k, v) in names.iter().zip(values) {
        if !first {
            out.push(',');
        }
        first = false;
        out.push_str(k);
        out.push_str("=\"");
        write_escaped(out, v);
        out.push('"');
    }
    if let Some(le) = le {
        if !first {
            out.push(',');
        }
        out.push_str("le=\"");
        out.push_str(le);
        out.push('"');
    }
    out.push('}');
}

/// Writes a sample value: `+Inf`, `-Inf`, `NaN` or Rust's shortest
/// round-trip decimal (`0.005`, `10`, ...).
fn write_f64(out: &mut String, v: f64) {
    if v.is_infinite() {
        out.push_str(if v > 0.0 { "+Inf" } else { "-Inf" });
    } else if v.is_nan() {
        out.push_str("NaN");
    } else {
        let _ = write!(out, "{v}");
    }
}

fn header(out: &mut String, name: &str, help: &str, kind: &str) {
    for (tag, text) in [("# HELP ", help), ("# TYPE ", kind)] {
        out.push_str(tag);
        out.push_str(name);
        out.push(' ');
        out.push_str(text);
        out.push('\n');
    }
}

/// The value of a gauge.
#[derive(Clone, Copy)]
enum GaugeValue {
    Int(u64),
    Float(f64),
}

fn gauge(out: &mut String, name: &str, help: &str, value: GaugeValue) {
    header(out, name, help, "gauge");
    out.push_str(name);
    out.push(' ');
    match value {
        GaugeValue::Int(n) => {
            let _ = write!(out, "{n}");
        }
        GaugeValue::Float(v) => write_f64(out, v),
    }
    out.push('\n');
}

fn counter_family(out: &mut String, name: &str, help: &str, names: &[&str], fam: &Family) {
    header(out, name, help, "counter");
    for (values, n) in &fam.counters {
        out.push_str(name);
        write_labels(out, names, values, None);
        let _ = writeln!(out, " {n}");
    }
}

/// The `le` label of each bucket, formatted once.
fn bucket_labels() -> &'static [String; LATENCY_BUCKETS.len()] {
    static LABELS: std::sync::OnceLock<[String; LATENCY_BUCKETS.len()]> =
        std::sync::OnceLock::new();
    LABELS.get_or_init(|| {
        LATENCY_BUCKETS.map(|b| {
            let mut s = String::new();
            write_f64(&mut s, b);
            s
        })
    })
}

/// The `le` label of each group-size bucket, formatted once.
fn size_bucket_labels() -> &'static [String; GROUP_SIZE_BUCKETS.len()] {
    static LABELS: std::sync::OnceLock<[String; GROUP_SIZE_BUCKETS.len()]> =
        std::sync::OnceLock::new();
    LABELS.get_or_init(|| {
        GROUP_SIZE_BUCKETS.map(|b| {
            let mut s = String::new();
            write_f64(&mut s, b);
            s
        })
    })
}

fn hist_family<const N: usize>(
    out: &mut String,
    name: &str,
    help: &str,
    names: &[&str],
    fam: &HistFamily<N>,
    les: &[String; N],
) {
    header(out, name, help, "histogram");
    for (values, h) in &fam.hists {
        let mut cumulative = 0u64;
        for (n, le) in h.buckets.iter().zip(les) {
            cumulative = cumulative.saturating_add(*n);
            out.push_str(name);
            out.push_str("_bucket");
            write_labels(out, names, values, Some(le));
            let _ = writeln!(out, " {cumulative}");
        }
        out.push_str(name);
        out.push_str("_bucket");
        write_labels(out, names, values, Some("+Inf"));
        let _ = writeln!(out, " {}", h.count);
        out.push_str(name);
        out.push_str("_sum");
        write_labels(out, names, values, None);
        out.push(' ');
        write_f64(out, h.sum);
        out.push('\n');
        out.push_str(name);
        out.push_str("_count");
        write_labels(out, names, values, None);
        let _ = writeln!(out, " {}", h.count);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_exposition_format() {
        let m = Metrics::new();
        m.record_http("/v1/db/{db}/query", "POST", 200, Duration::from_millis(3));
        m.record_http("/v1/db/{db}/query", "POST", 200, Duration::from_secs(20));
        m.record_error("invalid_request");
        m.record_query("law", "query", Duration::from_millis(2));
        m.record_commit("law", "batch", Duration::from_millis(40));
        m.record_maintenance("law", MaintenanceTask::Gc, MaintenanceOutcome::Ok);
        m.record_evictions(2);
        m.set_databases_open(1);
        let text = m.render(3);
        assert!(text.contains(
            "normad_http_requests_total{route=\"/v1/db/{db}/query\",method=\"POST\",status=\"200\"} 2"
        ));
        assert!(text.contains(
            "normad_http_request_duration_seconds_bucket{route=\"/v1/db/{db}/query\",le=\"0.005\"} 1"
        ));
        assert!(text.contains(
            "normad_http_request_duration_seconds_bucket{route=\"/v1/db/{db}/query\",le=\"10\"} 1"
        ));
        assert!(text.contains(
            "normad_http_request_duration_seconds_bucket{route=\"/v1/db/{db}/query\",le=\"+Inf\"} 2"
        ));
        assert!(text
            .contains("normad_http_request_duration_seconds_count{route=\"/v1/db/{db}/query\"} 2"));
        assert!(text.contains("normad_errors_total{code=\"invalid_request\"} 1"));
        assert!(text.contains("normad_queries_total{db=\"law\",endpoint=\"query\"} 1"));
        assert!(text.contains("normad_commits_total{db=\"law\",kind=\"batch\"} 1"));
        assert!(
            text.contains("normad_maintenance_runs_total{db=\"law\",task=\"gc\",outcome=\"ok\"} 1")
        );
        assert!(text.contains("normad_databases_registered 3"));
        assert!(text.contains("normad_databases_open 1"));
        assert!(text.contains("# TYPE normad_database_handles_evicted_total counter"));
        assert!(text.contains("normad_database_handles_evicted_total 2"));
        assert_eq!(m.handles_evicted(), 2);
        assert!(text.contains("# TYPE normad_uptime_seconds gauge"));
        assert_eq!(
            m.maintenance_runs("law", MaintenanceTask::Gc, MaintenanceOutcome::Ok),
            1
        );
    }

    #[test]
    fn db_label_modes_and_committer_gauge() {
        let all = Metrics::new();
        assert_eq!(all.effective_db_label("t1", false), "t1");
        let bounded = Metrics::new().with_db_label_mode(MetricsDbLabelMode::ConfiguredOnly);
        assert_eq!(bounded.effective_db_label("law", true), "law");
        assert_eq!(bounded.effective_db_label("t1", false), DYNAMIC_DB_LABEL);
        let agg = Metrics::new().with_db_label_mode(MetricsDbLabelMode::Aggregate);
        assert_eq!(agg.effective_db_label("law", true), AGGREGATE_DB_LABEL);
        all.committer_started();
        all.committer_started();
        all.committer_stopped();
        all.record_committer_eviction();
        let text = all.render(0);
        assert!(text.contains("normad_committers_active 1"), "{text}");
        assert!(text.contains("normad_committers_evicted_total 1"), "{text}");
        all.committer_stopped();
        all.committer_stopped();
        assert_eq!(all.committers_active(), 0);
    }

    #[test]
    fn escapes_label_values() {
        assert_eq!(escape("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }

    #[test]
    fn renders_write_ahead_log_families() {
        let m = Metrics::new();
        m.record_wal_commit("law", Duration::from_millis(4));
        m.record_wal_commit("law", Duration::from_millis(30));
        m.record_wal_group_size("law", 3);
        m.record_wal_group_size("law", 200);
        m.record_wal_flush("law", "forced");
        m.record_wal_flush("law", "age");
        m.record_wal_flush("other", "forced");
        let text = m.render(1);
        assert!(text.contains("# TYPE normad_wal_flushes_total counter"));
        assert!(text.contains("normad_wal_flushes_total{db=\"law\",reason=\"forced\"} 1"));
        assert!(text.contains("normad_wal_flushes_total{db=\"law\",reason=\"age\"} 1"));
        assert_eq!(m.wal_flushes("law"), 2);
        assert_eq!(m.wal_flushes("other"), 1);
        assert!(text.contains("# TYPE normad_wal_commit_duration_seconds histogram"));
        assert!(
            text.contains("normad_wal_commit_duration_seconds_bucket{db=\"law\",le=\"0.005\"} 1")
        );
        assert!(text.contains("normad_wal_commit_duration_seconds_count{db=\"law\"} 2"));
        assert!(text.contains("# TYPE normad_wal_group_size histogram"));
        assert!(text.contains("normad_wal_group_size_bucket{db=\"law\",le=\"2\"} 0"));
        assert!(text.contains("normad_wal_group_size_bucket{db=\"law\",le=\"4\"} 1"));
        assert!(text.contains("normad_wal_group_size_bucket{db=\"law\",le=\"128\"} 1"));
        assert!(text.contains("normad_wal_group_size_bucket{db=\"law\",le=\"+Inf\"} 2"));
        assert!(text.contains("normad_wal_group_size_sum{db=\"law\"} 203"));
    }

    #[test]
    fn wal_entries_gauge_sums_shared_labels_and_forgets_closed_databases() {
        let m = Metrics::new().with_db_label_mode(MetricsDbLabelMode::ConfiguredOnly);
        m.set_wal_entries("law", "law", 3);
        m.set_wal_entries("t1", DYNAMIC_DB_LABEL, 2);
        m.set_wal_entries("t2", DYNAMIC_DB_LABEL, 5);
        m.set_wal_entries("law", "law", 4);
        let text = m.render(3);
        assert!(text.contains("# TYPE normad_wal_entries gauge"), "{text}");
        assert!(text.contains("normad_wal_entries{db=\"law\"} 4"), "{text}");
        assert!(
            text.contains("normad_wal_entries{db=\"__dynamic__\"} 7"),
            "{text}"
        );
        m.forget_wal_entries("t2");
        assert_eq!(m.wal_entries(DYNAMIC_DB_LABEL), 2);
        m.forget_wal_entries("t1");
        let text = m.render(1);
        assert!(!text.contains("__dynamic__"), "{text}");
        assert_eq!(m.wal_entries("law"), 4);
    }
}
