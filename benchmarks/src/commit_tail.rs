//! Synthetic commit-tail workload: a Delta log with a long tail of JSON commits and no
//! checkpoint, shaped like an append-heavy production table.
//!
//! Each commit appends files whose JSON stats cover most columns. File event-time windows overlap
//! neighbouring commits, and the read predicate keeps only the newest files, so scan metadata cost
//! is dominated by parsing and data-skipping commit adds. The table has no data files.

use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

use chrono::{DateTime, TimeDelta};
use serde_json::{Map, Value, json};
use test_utils::delta_path_for_version;

/// Tag of the generated table in its `tableInfo.json`.
const TAG: &str = "commit-tail";
const TABLE_DIR_NAME: &str = "215kAdds750CommitsNoChkpt";
/// Read specs of the table: the case name, and the one column whose stats the spec requests
/// (`None` requests every indexed column).
const SPECS: [(&str, Option<&str>); 2] = [
    ("eventTimeWindowAllStats", None),
    ("eventTimeWindowFilterStats", Some("event_time")),
];

const MS_US: i64 = 1_000;
const SEC_US: i64 = 1_000_000;
const HOUR_US: i64 = 3_600 * SEC_US;
/// 2026-11-16T03:00:00Z: the table's `createdTime` and the base of every commit timestamp.
const START_US: i64 = 1_794_798_000_000_000;
const COMMIT_INTERVAL_US: i64 = 1_300_000;
/// Exclusive upper bound of the predicate's event-time window. It is after every generated file,
/// so it prunes no file; it makes the predicate a bounded window, like typical time-range queries.
const WINDOW_END_US: i64 = START_US + 100_000 * SEC_US;
/// String stats are cut to this many characters, as writers truncate long string stats.
const STATS_STRING_LEN: usize = 22;
/// Percent of files in which each sparse column is entirely NULL, so its stats carry only
/// `nullCount`.
const SPARSE_NULL_PERCENT: u64 = 60;

/// Columns with stats and their Delta types. `delta.dataSkippingStatsColumns` lists all of them.
const INDEXED_COLUMNS: [(&str, &str); 26] = [
    ("source_time", "timestamp"),
    ("event_time", "timestamp"),
    ("ingest_time", "timestamp"),
    ("region", "string"),
    ("event_date", "date"),
    ("event_hour", "timestamp"),
    ("service", "string"),
    ("namespace", "string"),
    ("pod", "string"),
    ("level", "string"),
    ("cluster_kind", "string"),
    ("plane", "string"),
    ("tenant_id", "long"),
    ("shard", "string"),
    ("project", "string"),
    ("app_instance", "string"),
    ("app_spec", "string"),
    ("app", "string"),
    ("container", "string"),
    ("node", "string"),
    ("cluster", "string"),
    ("logger", "string"),
    ("request_id", "string"),
    ("trace_id", "string"),
    ("span_id", "string"),
    ("node_id", "string"),
];
/// Schema column outside `delta.dataSkippingStatsColumns`, so adds carry no stats for it.
const UNINDEXED_COLUMN: (&str, &str) = ("message", "string");

/// Writes the commit-tail workload into `benchmarks_dir` unless `required_tags` excludes it.
/// `staging_dir` must be outside `benchmarks_dir` and on the same filesystem.
///
/// The table is rewritten on every selected run, so it matches this binary's generator.
/// Generation takes about 10 s in a release build.
pub(crate) fn write_if_selected(
    benchmarks_dir: &Path,
    staging_dir: &Path,
    required_tags: Option<&[String]>,
) -> Result<(), Box<dyn Error>> {
    if required_tags.is_some_and(|tags| !tags.iter().any(|tag| tag == TAG)) {
        return Ok(());
    }
    TableShape::PRODUCTION.publish(benchmarks_dir, staging_dir)?;
    Ok(())
}

/// Returns whether `table`/`case` names a workload of this module, which exists on disk only
/// after a benchmark run has generated it.
#[cfg(test)]
pub(crate) fn is_generated_workload(table: &str, case: &str) -> bool {
    table == TABLE_DIR_NAME && SPECS.iter().any(|(name, _)| *name == case)
}

struct TableShape {
    num_commits: u64,
    adds_per_commit: u64,
    /// Target fraction of adds whose max event time reaches the predicate's lower bound. Adds
    /// that tie at the bound make the kept fraction slightly larger.
    surviving_fraction: f64,
    seed: u64,
}

impl TableShape {
    const PRODUCTION: Self = Self {
        num_commits: 750,
        adds_per_commit: 287,
        surviving_fraction: 0.05,
        seed: 1,
    };

    /// Writes the workload into `staging_dir`, then renames it into `benchmarks_dir`, replacing
    /// the previous table. Returns the number of adds the predicate keeps.
    ///
    /// The workload loader treats every directory in `benchmarks_dir` as a complete table. Each
    /// rename is atomic, so an interrupted run leaves either the old or the new table there,
    /// never a partly written or partly deleted one.
    fn publish(&self, benchmarks_dir: &Path, staging_dir: &Path) -> Result<usize, Box<dyn Error>> {
        let staged = staging_dir.join(TABLE_DIR_NAME);
        let replaced = staging_dir.join(format!("{TABLE_DIR_NAME}.replaced"));
        for leftover in [&staged, &replaced] {
            if leftover.exists() {
                fs::remove_dir_all(leftover)?;
            }
        }
        let num_surviving = self.write_workload(&staged)?;

        fs::create_dir_all(benchmarks_dir)?;
        let table_dir = benchmarks_dir.join(TABLE_DIR_NAME);
        if table_dir.exists() {
            fs::rename(&table_dir, &replaced)?;
        }
        fs::rename(&staged, &table_dir)?;
        if replaced.exists() {
            fs::remove_dir_all(&replaced)?;
        }
        Ok(num_surviving)
    }

    /// Writes `tableInfo.json`, `specs/`, and `delta/` into `table_dir`, which must be empty or
    /// absent. Returns the number of adds the predicate keeps.
    fn write_workload(&self, table_dir: &Path) -> Result<usize, Box<dyn Error>> {
        let delta_dir = table_dir.join("delta");
        fs::create_dir_all(delta_dir.join("_delta_log"))?;

        let protocol = protocol();
        let configuration = configuration();
        let metadata = json!({
            "id": "00000000-0000-4000-8000-000000000001",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema().to_string(),
            "partitionColumns": [],
            "createdTime": START_US / MS_US,
            "configuration": configuration,
        });
        let version_zero = format!(
            "{}\n{}\n",
            json!({"protocol": protocol}),
            json!({"metaData": metadata})
        );
        fs::write(commit_path(&delta_dir, 0), version_zero)?;

        let mut files = ActionGenerator::new(self.seed);
        let num_adds = (self.num_commits * self.adds_per_commit) as usize;
        let mut max_event_times = Vec::with_capacity(num_adds);
        for version in 1..=self.num_commits {
            let commit_time = START_US + version as i64 * COMMIT_INTERVAL_US;
            let mut commit = files.commit_info(commit_time).to_string();
            commit.push('\n');
            for _ in 0..self.adds_per_commit {
                let (add, max_event_time) = files.add_action(version, commit_time);
                max_event_times.push(max_event_time);
                commit.push_str(&add.to_string());
                commit.push('\n');
            }
            fs::write(commit_path(&delta_dir, version), commit)?;
        }

        max_event_times.sort_unstable();
        let cutoff_index = ((1.0 - self.surviving_fraction) * num_adds as f64) as usize;
        let lower_bound = max_event_times[cutoff_index];
        let num_surviving = num_adds - max_event_times.partition_point(|t| *t < lower_bound);

        let table_info = json!({
            "name": TABLE_DIR_NAME,
            "description": format!(
                "Synthetic append-only table: a protocol and metadata commit followed by {} JSON \
                 commits of {} adds each, with no checkpoint and no data files. Adds carry JSON \
                 stats on {} columns; the event_time predicate keeps {num_surviving} of \
                 {num_adds} adds.",
                self.num_commits,
                self.adds_per_commit,
                INDEXED_COLUMNS.len(),
            ),
            "schema": schema(),
            "protocol": protocol,
            "logInfo": {
                "numAddFiles": num_adds,
                "numRemoveFiles": 0,
                "numCommits": self.num_commits + 1,
                "numActions": 2 + self.num_commits * (1 + self.adds_per_commit),
            },
            "properties": configuration,
            "dataLayout": {},
            "tags": [TAG],
        });
        fs::write(table_dir.join("tableInfo.json"), table_info.to_string())?;

        let predicate = format!(
            "event_time >= TIMESTAMP'{}' AND event_time < TIMESTAMP'{}'",
            format_time(lower_bound, "%Y-%m-%d %H:%M:%S%.3f"),
            format_time(WINDOW_END_US, "%Y-%m-%d %H:%M:%S%.3f"),
        );
        let specs_dir = table_dir.join("specs");
        fs::create_dir_all(&specs_dir)?;
        for (case, stats_column) in SPECS {
            let mut spec = json!({"type": "read", "predicate": predicate});
            if let Some(column) = stats_column {
                spec["statsColumns"] = json!([column]);
            }
            fs::write(specs_dir.join(format!("{case}.json")), spec.to_string())?;
        }

        Ok(num_surviving)
    }
}

/// Generates the actions of each commit from one seeded random stream.
struct ActionGenerator {
    rng: SplitMix64,
    services: Vec<String>,
    namespaces: Vec<String>,
    loggers: Vec<String>,
    next_row_id: u64,
}

impl ActionGenerator {
    fn new(seed: u64) -> Self {
        let services = [
            "ingest",
            "query",
            "catalog",
            "scheduler",
            "frontend",
            "gateway",
            "storage",
        ];
        let tiers = ["prod", "shared", "edge"];
        let packages = ["rpc", "sql", "catalog", "storage"];
        let handlers = ["Request", "Query", "Catalog", "File"];
        Self {
            rng: SplitMix64(seed),
            services: (0..150)
                .map(|i| format!("{}-service-{i}", services[i % services.len()]))
                .collect(),
            namespaces: (0..60)
                .map(|i| format!("ns-{}-{i}", tiers[i % tiers.len()]))
                .collect(),
            loggers: (0..300)
                .map(|i| {
                    let package = packages[i % packages.len()];
                    let handler = handlers[i % handlers.len()];
                    format!("org.example.{package}.{handler}Handler{i}")
                })
                .collect(),
            next_row_id: 0,
        }
    }

    fn commit_info(&mut self, commit_time: i64) -> Value {
        json!({"commitInfo": {
            "timestamp": commit_time / MS_US,
            "operation": "WRITE",
            "operationParameters": {"mode": "Append"},
            "isolationLevel": "WriteSerializable",
            "isBlindAppend": true,
            "engineInfo": "synthetic-commit-tail",
            "txnId": self.rng.hex(32),
        }})
    }

    /// Returns an add action for a file written at `commit_time`, and the file's max event time.
    fn add_action(&mut self, version: u64, commit_time: i64) -> (Value, i64) {
        let num_records = 20_000 + self.rng.below(40_000);
        let min_event_time =
            commit_time - self.rng.below(20) as i64 * SEC_US - self.rng.below(1_000) as i64 * MS_US;
        let max_event_time = min_event_time + (1 + self.rng.below(20) as i64) * SEC_US;
        let stats = self.stats(min_event_time, max_event_time, num_records);

        let rng = &mut self.rng;
        let path = format!(
            "{}/part-{:05}-{}-{}-{}-{}-c000.zstd.parquet",
            rng.hex(2),
            rng.below(100_000),
            rng.hex(8),
            rng.hex(4),
            rng.hex(4),
            rng.hex(12),
        );
        let add = json!({"add": {
            "path": path,
            "partitionValues": {},
            "size": 1_000_000 + rng.below(60_000_000),
            "modificationTime": commit_time / MS_US,
            "dataChange": true,
            "stats": stats,
            "tags": {"INSERTION_TIME": commit_time.to_string(), "OPTIMIZE_TARGET_SIZE": "67108864"},
            "baseRowId": self.next_row_id,
            "defaultRowCommitVersion": version,
        }});
        self.next_row_id += num_records;
        (add, max_event_time)
    }

    fn stats(&mut self, min_event_time: i64, max_event_time: i64, num_records: u64) -> String {
        let rng = &mut self.rng;
        let service = pick(rng, &self.services);
        let namespace = pick(rng, &self.namespaces);
        let mut stats = AddStats::new(num_records);

        let timestamp = |us: i64| format_time(us, "%Y-%m-%dT%H:%M:%S%.3fZ");
        let date = |us: i64| format_time(us, "%Y-%m-%d");
        let ingest_lag = (1 + rng.below(4) as i64) * SEC_US;
        stats.bounded(
            "source_time",
            timestamp(min_event_time - 2 * SEC_US),
            timestamp(max_event_time - SEC_US),
            0,
        );
        stats.bounded(
            "event_time",
            timestamp(min_event_time),
            timestamp(max_event_time),
            0,
        );
        stats.bounded(
            "ingest_time",
            timestamp(min_event_time + ingest_lag),
            timestamp(max_event_time + ingest_lag),
            0,
        );
        stats.bounded("region", "region-01", "region-01", 0);
        stats.bounded("event_date", date(min_event_time), date(max_event_time), 0);
        stats.bounded(
            "event_hour",
            timestamp(min_event_time.div_euclid(HOUR_US) * HOUR_US),
            timestamp(max_event_time.div_euclid(HOUR_US) * HOUR_US),
            0,
        );

        let (min, max) = prefix_range(rng, service, 2);
        stats.bounded("service", min, max, 0);
        let (min, max) = prefix_range(rng, namespace, 2);
        stats.bounded("namespace", min, max, 0);
        let pod = format!("{service}-{}-{}", rng.hex(10), rng.hex(5));
        let (min, max) = prefix_range(rng, &pod, 6);
        stats.bounded("pod", min, max, rng.below(2));
        stats.bounded("level", "ERROR", "WARN", 0);
        stats.bounded("cluster_kind", "dataplane", "dataplane", 0);
        stats.bounded("plane", "data", "data", 0);
        let tenant_id = 1_000_000_000_000_000 + rng.below(9_000_000_000_000_000);
        stats.bounded(
            "tenant_id",
            tenant_id,
            tenant_id + rng.below(1_000),
            rng.below(3),
        );
        let (min, max) = string_bounds(
            &format!("shard-{}", rng.below(40)),
            &format!("shard-{}", 40 + rng.below(40)),
        );
        stats.bounded("shard", min, max, rng.below(5));
        stats.bounded(
            "project",
            truncate(service),
            truncate(service),
            rng.below(3),
        );
        let app_instance = format!("{namespace}-{}", rng.hex(12));
        let (min, max) = prefix_range(rng, &app_instance, 5);
        stats.bounded("app_instance", min, max, rng.below(4));
        for column in ["app_spec", "app", "container"] {
            let (min, max) = prefix_range(rng, service, 3);
            stats.bounded(column, min, max, rng.below(3));
        }
        let (min, max) = string_bounds(
            &format!("cloud-region-01-prod-{}", rng.below(30)),
            &format!("cloud-region-01-prod-{}", 30 + rng.below(30)),
        );
        stats.bounded("cluster", min, max, 0);

        let node = format!(
            "node-10-{}-{}-{}.cluster.local",
            rng.below(250),
            rng.below(250),
            rng.below(250)
        );
        let (min, max) = prefix_range(rng, &node, 9);
        stats.sparse(rng, "node", min, max, 0);
        let (min, max) = string_bounds(pick(rng, &self.loggers), pick(rng, &self.loggers));
        let null_count = rng.below(10);
        stats.sparse(rng, "logger", min, max, null_count);
        for column in ["request_id", "trace_id"] {
            let (min, max) = string_bounds(
                &format!("{}-{}", rng.hex(8), rng.hex(23)),
                &format!("f{}-{}", rng.hex(7), rng.hex(23)),
            );
            let null_count = rng.below(num_records);
            stats.sparse(rng, column, min, max, null_count);
        }
        let (min, max) = string_bounds(&rng.hex(16), &rng.hex(16));
        let null_count = rng.below(num_records);
        stats.sparse(rng, "span_id", min, max, null_count);
        let (min, max) = string_bounds(
            &format!("{}-{}", rng.hex(8), rng.hex(23)),
            &format!("f{}", rng.hex(31)),
        );
        let null_count = rng.below(num_records);
        stats.sparse(rng, "node_id", min, max, null_count);

        stats.into_json()
    }
}

/// Per-file stats in the Delta `add.stats` JSON format.
struct AddStats {
    num_records: u64,
    min_values: Map<String, Value>,
    max_values: Map<String, Value>,
    null_count: Map<String, Value>,
}

impl AddStats {
    fn new(num_records: u64) -> Self {
        Self {
            num_records,
            min_values: Map::new(),
            max_values: Map::new(),
            null_count: Map::new(),
        }
    }

    fn bounded(
        &mut self,
        column: &str,
        min: impl Into<Value>,
        max: impl Into<Value>,
        null_count: u64,
    ) {
        self.min_values.insert(column.to_owned(), min.into());
        self.max_values.insert(column.to_owned(), max.into());
        self.null_count.insert(column.to_owned(), null_count.into());
    }

    /// Records `column` as entirely NULL in [`SPARSE_NULL_PERCENT`] percent of files, and with
    /// the given bounds otherwise.
    fn sparse(
        &mut self,
        rng: &mut SplitMix64,
        column: &str,
        min: impl Into<Value>,
        max: impl Into<Value>,
        null_count: u64,
    ) {
        if rng.below(100) < SPARSE_NULL_PERCENT {
            self.null_count
                .insert(column.to_owned(), self.num_records.into());
        } else {
            self.bounded(column, min, max, null_count);
        }
    }

    fn into_json(self) -> String {
        json!({
            "numRecords": self.num_records,
            "minValues": self.min_values,
            "maxValues": self.max_values,
            "nullCount": self.null_count,
            "tightBounds": true,
        })
        .to_string()
    }
}

/// Deterministic SplitMix64 generator, so the table is identical across runs and platforms.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }

    fn hex_digit(&mut self) -> char {
        b"0123456789abcdef"[self.below(16) as usize] as char
    }

    fn hex(&mut self, len: usize) -> String {
        (0..len).map(|_| self.hex_digit()).collect()
    }
}

fn protocol() -> Value {
    json!({
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": ["deletionVectors", "v2Checkpoint"],
        "writerFeatures": [
            "appendOnly", "invariants", "deletionVectors", "v2Checkpoint", "domainMetadata",
            "rowTracking",
        ],
    })
}

fn configuration() -> Value {
    let stats_columns: Vec<&str> = INDEXED_COLUMNS.iter().map(|(name, _)| *name).collect();
    json!({
        "delta.dataSkippingStatsColumns": stats_columns.join(","),
        "delta.checkpointPolicy": "v2",
        "delta.enableDeletionVectors": "true",
        "delta.enableRowTracking": "true",
        "delta.appendOnly": "true",
    })
}

fn schema() -> Value {
    let fields: Vec<Value> = INDEXED_COLUMNS
        .iter()
        .chain([&UNINDEXED_COLUMN])
        .map(|(name, data_type)| {
            json!({"name": name, "type": data_type, "nullable": true, "metadata": {}})
        })
        .collect();
    json!({"type": "struct", "fields": fields})
}

fn commit_path(delta_dir: &Path, version: u64) -> PathBuf {
    delta_dir.join(delta_path_for_version(version, "json").as_ref())
}

fn format_time(micros: i64, format: &str) -> String {
    (DateTime::UNIX_EPOCH + TimeDelta::microseconds(micros))
        .format(format)
        .to_string()
}

fn pick<'a>(rng: &mut SplitMix64, pool: &'a [String]) -> &'a str {
    &pool[rng.below(pool.len() as u64) as usize]
}

/// Returns truncated min/max bounds for `base` and a random variant of it that differs in the
/// last `spread` characters, as files of one clustered writer share long prefixes.
fn prefix_range(rng: &mut SplitMix64, base: &str, spread: usize) -> (String, String) {
    let keep = base.len().saturating_sub(spread);
    let variant: String = base[..keep]
        .chars()
        .chain((keep..base.len()).map(|_| rng.hex_digit()))
        .collect();
    string_bounds(base, &variant)
}

/// Returns the min/max stats of a column whose values in a file span `a` and `b`, in either
/// order. Truncation keeps the order of two strings, so min <= max still holds after it.
fn string_bounds(a: &str, b: &str) -> (String, String) {
    let (min, max) = if a <= b { (a, b) } else { (b, a) };
    (truncate(min), truncate(max))
}

fn truncate(value: &str) -> String {
    value.chars().take(STATS_STRING_LEN).collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use delta_kernel::Snapshot;
    use delta_kernel::expressions::ColumnName;
    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::scan::StatsOptions;
    use delta_kernel_default_engine::DefaultEngine;
    use delta_kernel_workloads::models::{Spec, TableInfo};
    use delta_kernel_workloads::predicate_parser::parse_predicate;
    use rstest::rstest;
    use tempfile::TempDir;

    use super::*;

    const SMALL_SHAPE: TableShape = TableShape {
        num_commits: 20,
        adds_per_commit: 50,
        surviving_fraction: 0.05,
        seed: 1,
    };

    fn write_small_table() -> (TempDir, usize) {
        let dir = tempfile::tempdir().unwrap();
        let num_surviving = SMALL_SHAPE.write_workload(dir.path()).unwrap();
        (dir, num_surviving)
    }

    fn read_commit(table_dir: &Path, version: u64) -> Vec<Value> {
        fs::read_to_string(commit_path(&table_dir.join("delta"), version))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    #[test]
    fn generated_workload_is_identical_across_runs() {
        let (first, _) = write_small_table();
        let (second, _) = write_small_table();
        let files = [
            "tableInfo.json",
            "delta/_delta_log/00000000000000000001.json",
        ]
        .map(String::from)
        .into_iter()
        .chain(SPECS.map(|(case, _)| format!("specs/{case}.json")));
        for file in files {
            let read = |dir: &TempDir| fs::read(dir.path().join(&file)).unwrap();
            assert_eq!(read(&first), read(&second), "{file} differs");
        }
    }

    #[test]
    fn generated_string_stats_have_min_at_most_max() {
        let (dir, _) = write_small_table();
        for version in 1..=SMALL_SHAPE.num_commits {
            for action in read_commit(dir.path(), version) {
                let Some(stats) = action["add"]["stats"].as_str() else {
                    continue;
                };
                let stats: Value = serde_json::from_str(stats).unwrap();
                let (min_values, max_values) = (&stats["minValues"], &stats["maxValues"]);
                for (column, min) in min_values.as_object().unwrap() {
                    if let (Some(min), Some(max)) = (min.as_str(), max_values[column].as_str()) {
                        assert!(min <= max, "{column}: min {min} > max {max}");
                    }
                }
            }
        }
    }

    #[test]
    fn publish_replaces_the_table_and_keeps_staging_outside_the_benchmarks_dir() {
        // GIVEN: a stale table in the benchmarks dir, and a partial table that an interrupted
        // run left in the staging dir
        let root = tempfile::tempdir().unwrap();
        let benchmarks_dir = root.path().join("benchmarks");
        let staging_dir = root.path().join("staging");
        let table_dir = benchmarks_dir.join(TABLE_DIR_NAME);
        fs::create_dir_all(table_dir.join("stale")).unwrap();
        fs::create_dir_all(staging_dir.join(TABLE_DIR_NAME).join("partial")).unwrap();

        // WHEN: the table is published
        SMALL_SHAPE.publish(&benchmarks_dir, &staging_dir).unwrap();

        // THEN: the benchmarks dir holds only the new complete table, and staging is empty
        assert_eq!(fs::read_dir(&benchmarks_dir).unwrap().count(), 1);
        assert!(!table_dir.join("stale").exists());
        assert!(table_dir.join("tableInfo.json").is_file());
        assert!(table_dir.join("specs").is_dir());
        assert_eq!(fs::read_dir(&staging_dir).unwrap().count(), 0);
    }

    #[rstest]
    #[case::all_stats("eventTimeWindowAllStats", StatsOptions::all_struct())]
    #[case::filter_stats(
        "eventTimeWindowFilterStats",
        StatsOptions::struct_columns(vec![ColumnName::new(["event_time"])])
    )]
    fn spec_requests_its_stats_and_keeps_the_newest_adds(
        #[case] spec_name: &str,
        #[case] expected_stats: StatsOptions,
    ) {
        // GIVEN: a generated table of 1000 adds, whose predicate keeps the newest 5%
        let (dir, num_surviving) = write_small_table();
        assert_eq!(num_surviving, 50);
        let table_info = TableInfo::from_json_path(dir.path().join("tableInfo.json")).unwrap();
        assert_eq!(table_info.tags, [TAG]);

        // WHEN: the spec is parsed
        let spec_json =
            fs::read_to_string(dir.path().join(format!("specs/{spec_name}.json"))).unwrap();
        let Spec::Read(read_spec) = serde_json::from_str(&spec_json).unwrap() else {
            panic!("{spec_name} must be a read spec");
        };

        // THEN: it requests its own stats columns
        assert_eq!(read_spec.stats_options().unwrap(), expected_stats);

        // WHEN: the spec's scan runs on the table
        let engine = DefaultEngine::builder(Arc::new(LocalFileSystem::new())).build();
        let snapshot = Snapshot::builder_for(table_info.resolved_table_root())
            .build(&engine)
            .unwrap();
        let predicate =
            parse_predicate(read_spec.predicate.as_deref().unwrap(), &snapshot.schema()).unwrap();
        let scan = snapshot
            .scan_builder()
            .with_predicate(Arc::new(predicate))
            .with_stats(expected_stats)
            .build()
            .unwrap();

        // THEN: data skipping keeps exactly the adds that the generator counted
        let num_selected: usize = scan
            .scan_metadata(&engine)
            .unwrap()
            .map(|metadata| {
                let metadata = metadata.unwrap();
                metadata.scan_files.apply_selection_vector().unwrap().len()
            })
            .sum();
        assert_eq!(num_selected, num_surviving);
    }
}
