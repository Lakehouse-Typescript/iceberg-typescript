mod http;

use std::io::Read;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use arrow_array::{
    Array, Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray,
    StringViewArray,
};
use arrow_cast::cast;
use arrow_schema::DataType;
use futures::TryStreamExt;
use iceberg::TableIdent;
use iceberg::arrow::ArrowReaderOptions;
use iceberg::expr::Reference;
use iceberg::io::FileIO;
use iceberg::scan::FileScanTaskColumnStats;
use iceberg::spec::Datum;
use iceberg::table::StaticTable;
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Case {
    metadata: String,
    format_version: Option<u8>,
    mode: String,
    columns: Vec<String>,
    stats_fields: Option<Vec<String>>,
    filter: Option<Filter>,
    limit: Option<usize>,
    batch_size: Option<usize>,
    repetitions: Option<usize>,
    origin: Option<String>,
    delay: Option<u64>,
    concurrency: Option<usize>,
    #[serde(default)]
    ordered: bool,
    #[serde(default)]
    verify: bool,
    #[serde(default)]
    consume_plan_metrics: bool,
    #[serde(default)]
    count_rows_only: bool,
}

#[derive(Deserialize)]
struct Filter {
    column: String,
    lower: i32,
    upper: i32,
}

fn string_hash(value: &str) -> u32 {
    value.encode_utf16().fold(2166136261u32, |hash, unit| {
        (hash ^ u32::from(unit)).wrapping_mul(0x01000193)
    })
}

fn long_hash(value: Option<i64>) -> u32 {
    value.map_or(0x9e3779b9, |value| {
        let low = (value as u32).wrapping_mul(0x01000193);
        (low ^ (value >> 32) as u32).wrapping_mul(0x01000193)
    })
}

fn add_plan_metrics(
    sums: &mut [u32; 6],
    stats: &FileScanTaskColumnStats,
    path_hash: u32,
) -> Result<()> {
    const PRIME: u32 = 0x01000193;
    let counts = [
        stats.column_sizes(),
        stats.value_counts(),
        stats.null_value_counts(),
        stats.nan_value_counts(),
    ];
    for (sum, map) in sums[..4].iter_mut().zip(counts) {
        for (&id, &count) in map {
            let hash = (path_hash ^ id as u32).wrapping_mul(PRIME);
            let low = (hash ^ count as u32).wrapping_mul(PRIME);
            let high = (low ^ (count >> 32) as u32).wrapping_mul(PRIME);
            *sum = sum.wrapping_add(high);
        }
    }
    let bounds = [stats.lower_bounds(), stats.upper_bounds()];
    for (sum, map) in sums[4..].iter_mut().zip(bounds) {
        for (&id, bound) in map {
            let mut hash = (path_hash ^ id as u32).wrapping_mul(PRIME);
            for &byte in bound.to_bytes()?.as_ref() {
                hash = (hash ^ u32::from(byte)).wrapping_mul(PRIME);
            }
            *sum = sum.wrapping_add(hash);
        }
    }
    Ok(())
}

fn add_values(
    fingerprint: &mut [u32],
    batch: &RecordBatch,
    count: usize,
    ids: &Int32Array,
) -> Result<()> {
    for (sum, column) in fingerprint.iter_mut().zip(batch.columns()) {
        let logical;
        let encoded = column.data_type();
        let column = if let DataType::RunEndEncoded(_, values) = encoded {
            logical = cast(column, values.data_type())?;
            &logical
        } else {
            column
        };
        let integers = column.as_any().downcast_ref::<Int32Array>();
        let longs = column.as_any().downcast_ref::<Int64Array>();
        let strings = column.as_any().downcast_ref::<StringArray>();
        let large = column.as_any().downcast_ref::<LargeStringArray>();
        let views = column.as_any().downcast_ref::<StringViewArray>();
        for row in 0..count {
            let hash = if column.is_null(row) {
                0x9e3779b9
            } else if let Some(values) = integers {
                (values.value(row) as u32).wrapping_mul(0x01000193)
            } else if let Some(values) = longs {
                long_hash(Some(values.value(row)))
            } else {
                let value = if let Some(values) = strings {
                    values.value(row)
                } else if let Some(values) = large {
                    values.value(row)
                } else {
                    views.context("expected projected strings")?.value(row)
                };
                string_hash(value)
            };
            let row_id = (ids.value(row) as u32).wrapping_add(1);
            *sum = sum.wrapping_add(row_id.wrapping_mul(hash));
        }
    }
    Ok(())
}

fn resident_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    line.split_whitespace().next()?.parse().ok()
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let case: Case = serde_json::from_str(&input)?;
    let io = match case.origin {
        Some(origin) => http::file_io(origin, case.delay.unwrap_or_default()),
        None => FileIO::new_with_fs(),
    };
    let has_lineage = case.format_version == Some(3);
    let batch_size = case.batch_size.unwrap_or(16_384);
    let mut fingerprint = vec![
        0u32;
        if case.mode == "plan" {
            if has_lineage { 3 } else { 2 }
        } else {
            case.columns.len()
        }
    ];
    let rss_at_start_kib = resident_kib();
    let start = Instant::now();
    let table = StaticTable::from_metadata_file(
        &case.metadata,
        TableIdent::from_strs(["bench", "fixture"])?,
        io,
    )
    .await?;
    if case.verify
        && let Some(expected) = case.format_version
    {
        ensure!(table.metadata().format_version() as u8 == expected);
    }
    let verify_columns = case.verify.then(|| case.columns.clone());
    let mut builder = table.scan().select(case.columns);
    let mut metrics = ((case.verify || case.consume_plan_metrics)
        && case
            .stats_fields
            .as_ref()
            .is_some_and(|fields| !fields.is_empty()))
    .then_some([0u32; 6]);
    if let Some(fields) = case.stats_fields.filter(|fields| !fields.is_empty())
    {
        builder = builder.with_column_stats(fields);
    }
    if case.ordered {
        builder = builder.with_concurrency_limit(1);
    } else if let Some(concurrency) = case.concurrency {
        builder = builder.with_concurrency_limit(concurrency);
    }
    if let Some(filter) = case.filter {
        let field = Reference::new(&filter.column);
        builder = builder.with_filter(
            field
                .clone()
                .greater_than_or_equal_to(Datum::int(filter.lower))
                .and(field.less_than(Datum::int(filter.upper))),
        );
    }
    let scan = builder.build()?;
    let mut units = 0usize;
    let mut rows = 0u64;
    let mut sum = 0i64;
    let mut first_ms = None;
    for _ in 0..case.repetitions.unwrap_or(1) {
        fingerprint.fill(0);
        if let Some(sums) = &mut metrics {
            sums.fill(0);
        }
        let mut current_units = 0usize;
        let mut current_rows = 0u64;
        let mut current_sum = 0i64;
        if case.mode == "plan" {
            let mut tasks = scan.plan_files().await?;
            let mut planned = Vec::new();
            while let Some(task) = tasks.try_next().await? {
                first_ms.get_or_insert_with(|| {
                    start.elapsed().as_secs_f64() * 1000.0
                });
                planned.push(task);
            }
            current_units = planned.len();
            current_rows = planned
                .iter()
                .map(|task| task.record_count().unwrap_or(0))
                .sum();
            if case.verify || metrics.is_some() {
                for task in &planned {
                    let data_hash = string_hash(task.data_file_path());
                    if case.verify {
                        fingerprint[0] = fingerprint[0].wrapping_add(data_hash);
                        for delete in task.deletes() {
                            let mut hash = string_hash(delete.file_path());
                            let range = (delete.content_offset(),
                                delete.content_size_in_bytes());
                            if let (Some(offset), Some(size)) = range {
                                hash = (hash ^ long_hash(Some(offset as i64)))
                                    .wrapping_mul(0x01000193);
                                hash = (hash ^ long_hash(Some(size as i64)))
                                    .wrapping_mul(0x01000193);
                            }
                            fingerprint[1] = fingerprint[1].wrapping_add(
                                data_hash.wrapping_mul(hash),
                            );
                        }
                        if has_lineage {
                            let hash = long_hash(task.first_row_id());
                            fingerprint[2] = fingerprint[2]
                                .wrapping_add(data_hash.wrapping_mul(hash));
                        }
                    }
                    if let (Some(sums), Some(stats)) =
                        (&mut metrics, task.column_stats())
                    {
                        add_plan_metrics(sums, stats, data_hash)?;
                    }
                }
            }
        } else {
            let mut settings = ArrowReaderOptions::builder()
                .with_batch_size(batch_size)
                .with_row_selection_enabled(true)
                .build();
            if case.ordered || case.concurrency.is_some() {
                settings = ArrowReaderOptions::builder()
                    .with_batch_size(batch_size)
                    .with_row_selection_enabled(true)
                    .with_data_file_concurrency_limit(if case.ordered {
                        1
                    } else {
                        case.concurrency.unwrap()
                    })
                    .build();
            }
            let mut batches = scan.to_arrow(settings).await?;
            while let Some(batch) = batches.try_next().await? {
                if batch.num_rows() == 0 {
                    continue;
                }
                first_ms.get_or_insert_with(|| {
                    start.elapsed().as_secs_f64() * 1000.0
                });
                let remaining = case
                    .limit
                    .map_or(usize::MAX, |limit| limit - current_rows as usize);
                let count = remaining.min(batch.num_rows());
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int32Array>()
                    .context("expected int IDs")?;
                if !case.count_rows_only || case.verify {
                    current_sum += ids.values()[..count]
                        .iter()
                        .map(|&value| i64::from(value))
                        .sum::<i64>();
                }
                if let Some(columns) = &verify_columns {
                    ensure!(batch.schema().fields().iter().map(|f| f.name())
                        .eq(columns));
                    add_values(&mut fingerprint, &batch, count, ids)?;
                }
                current_units += 1;
                current_rows += count as u64;
                if current_rows as usize == case.limit.unwrap_or(usize::MAX) {
                    break;
                }
            }
        }
        units = current_units;
        rows = current_rows;
        sum = current_sum;
    }
    println!(
        "{}",
        json!({
            "units": units, "rows": rows, "sum": sum,
            "fingerprint": fingerprint,
            "metricsFingerprint": metrics,
            "firstMs": first_ms, "rssAtStartKiB": rss_at_start_kib,
            "ms": start.elapsed().as_secs_f64() * 1000.0,
        })
    );
    Ok(())
}
