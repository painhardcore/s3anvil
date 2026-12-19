use anyhow::{Context, Result, ensure};
use chrono::{DateTime, FixedOffset};
use csv::{Reader, StringRecord, Writer};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

const COLUMNS: [&str; 15] = [
    "idx",
    "thread",
    "op",
    "client_id",
    "n_objects",
    "bytes",
    "endpoint",
    "file",
    "error",
    "start",
    "first_byte",
    "last_byte",
    "end",
    "duration_ns",
    "cat",
];
const MAX_ROWS: usize = 16_384;
const MAX_CHUNK_BYTES: usize = 8 * 1024 * 1024;
const MERGE_FAN_IN: usize = 32;

struct Row {
    start: DateTime<FixedOffset>,
    record: StringRecord,
}

impl Row {
    fn read(reader: &mut Reader<Box<dyn Read>>) -> Result<Option<Self>> {
        let mut record = StringRecord::new();
        if !reader.read_record(&mut record)? {
            return Ok(None);
        }
        let start = DateTime::parse_from_rfc3339(&record[9]).context("invalid Warp start time")?;
        Ok(Some(Self { start, record }))
    }
}

fn reader(path: &Path) -> Result<Reader<Box<dyn Read>>> {
    let source = crate::report::warp_input(path)?;
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(b'\t')
        .comment(Some(b'#'))
        .from_reader(source);
    ensure!(
        reader.headers()?.iter().eq(COLUMNS),
        "{} does not have the Warp raw trace header",
        path.display()
    );
    Ok(reader)
}

fn writer<W: Write>(sink: W) -> Result<Writer<W>> {
    let mut writer = csv::WriterBuilder::new().delimiter(b'\t').from_writer(sink);
    writer.write_record(COLUMNS)?;
    Ok(writer)
}

pub fn merge(paths: &[PathBuf], output: &Path) -> Result<()> {
    ensure!(paths.len() >= 2, "supply at least two Warp captures");
    let is_aggregate = crate::report::is_warp_aggregate(output);
    ensure!(
        paths
            .iter()
            .all(|path| crate::report::is_warp_aggregate(path) == is_aggregate),
        "use .json or .json.zst for aggregate inputs and output, or raw traces throughout"
    );
    if is_aggregate {
        write_output(output, |sink| crate::warp_aggregate::merge(paths, sink))
    } else {
        sort(paths, output, MAX_ROWS)
    }
}

fn sort(paths: &[PathBuf], output: &Path, max_rows: usize) -> Result<()> {
    ensure!(paths.len() >= 2, "supply at least two Warp raw traces");
    ensure!(!output.try_exists()?, "{} already exists", output.display());
    let parent = output
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let scratch = tempfile::tempdir_in(parent)?;
    let mut runs = collect_runs(paths, scratch.path(), max_rows)?;
    ensure!(!runs.is_empty(), "Warp raw traces contain no operations");
    let mut pass = 0;
    while runs.len() > MERGE_FAN_IN {
        let mut next = Vec::new();
        for (group, inputs) in runs.chunks(MERGE_FAN_IN).enumerate() {
            let path = scratch.path().join(format!("pass-{pass}-{group}.tsv"));
            merge_runs(inputs, File::create_new(&path)?)?;
            for input in inputs {
                fs::remove_file(input)?;
            }
            next.push(path);
        }
        runs = next;
        pass += 1;
    }
    write_output(output, |sink| {
        merge_runs(&runs, sink)?;
        Ok(())
    })
}

fn write_output(output: &Path, write: impl FnOnce(&mut dyn Write) -> Result<()>) -> Result<()> {
    ensure!(!output.try_exists()?, "{} already exists", output.display());
    let parent = output
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    if output.extension().is_some_and(|ext| ext == "zst") {
        let mut compressed = zstd::Encoder::new(temporary.as_file_mut(), 1)?;
        write(&mut compressed)?;
        compressed.finish()?;
    } else {
        write(temporary.as_file_mut())?;
    }
    temporary.as_file().sync_all()?;
    temporary.persist_noclobber(output)?;
    Ok(())
}

fn collect_runs(paths: &[PathBuf], scratch: &Path, max_rows: usize) -> Result<Vec<PathBuf>> {
    let mut runs = Vec::new();
    let mut rows = Vec::new();
    let mut bytes = 0;
    let mut thread_offset = 0u32;
    for path in paths {
        let mut input = reader(path)?;
        let mut last_thread = None;
        while let Some(mut row) =
            Row::read(&mut input).with_context(|| path.display().to_string())?
        {
            let thread = row.record[1]
                .parse::<u32>()
                .context("invalid Warp thread")?
                .checked_add(thread_offset)
                .context("Warp thread number overflow")?;
            last_thread = Some(last_thread.map_or(thread, |last: u32| last.max(thread)));
            let thread = thread.to_string();
            ensure!(
                row.record
                    .iter()
                    .enumerate()
                    .all(|(index, field)| index == 8 || !crate::diagnostic::sensitive(field)),
                "sensitive label in Warp input, remove credentials before merging"
            );
            let error = crate::diagnostic::clean(row.record[8].to_owned());
            row.record = row
                .record
                .iter()
                .enumerate()
                .map(|(index, field)| match index {
                    1 => thread.as_str(),
                    8 => error.as_str(),
                    _ => field,
                })
                .collect();
            bytes += row.record.as_slice().len();
            rows.push(row);
            if rows.len() == max_rows || bytes >= MAX_CHUNK_BYTES {
                spill(&mut rows, scratch, &mut runs)?;
                bytes = 0;
            }
        }
        if let Some(thread) = last_thread {
            thread_offset = thread
                .checked_add(1)
                .context("Warp thread number overflow")?;
        }
    }
    if !rows.is_empty() {
        spill(&mut rows, scratch, &mut runs)?;
    }
    Ok(runs)
}

fn spill(rows: &mut Vec<Row>, scratch: &Path, runs: &mut Vec<PathBuf>) -> Result<()> {
    rows.sort_by_key(|row| row.start);
    let path = scratch.join(format!("run-{}.tsv", runs.len()));
    let mut writer = writer(File::create_new(&path)?)?;
    for row in rows.drain(..) {
        writer.write_record(&row.record)?;
    }
    writer.flush()?;
    runs.push(path);
    Ok(())
}

fn merge_runs<W: Write>(paths: &[PathBuf], sink: W) -> Result<W> {
    let mut readers = paths
        .iter()
        .map(|path| reader(path))
        .collect::<Result<Vec<_>>>()?;
    let mut rows = readers
        .iter_mut()
        .map(Row::read)
        .collect::<Result<Vec<_>>>()?;
    let mut queue = BinaryHeap::new();
    for (stream, row) in rows.iter().enumerate() {
        if let Some(row) = row {
            queue.push(Reverse((row.start, stream)));
        }
    }
    let mut writer = writer(sink)?;
    let mut index = 0u64;
    while let Some(Reverse((_, stream))) = queue.pop() {
        let row = rows[stream].take().context("missing sorted Warp record")?;
        writer.write_record(
            std::iter::once(index.to_string().as_str()).chain(row.record.iter().skip(1)),
        )?;
        index = index.checked_add(1).context("Warp row index overflow")?;
        rows[stream] = Row::read(&mut readers[stream])?;
        if let Some(row) = &rows[stream] {
            queue.push(Reverse((row.start, stream)));
        }
    }
    Ok(writer.into_inner().map_err(|err| err.into_error())?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_signed_urls_before_spilling() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let input = dir.path().join("input.tsv");
        let output = dir.path().join("output.tsv");
        let mut file = writer(File::create(&input)?)?;
        file.write_record([
            "0",
            "0",
            "GET",
            "node",
            "1",
            "0",
            "host",
            "key?X-Amz-Signature=hidden",
            "",
            "2026-01-01T00:00:00Z",
            "",
            "",
            "2026-01-01T00:00:01Z",
            "1000000000",
            "0",
        ])?;
        file.flush()?;
        let error = sort(&[input.clone(), input], &output, 1).unwrap_err();
        assert!(error.to_string().contains("sensitive label") && !output.exists());
        Ok(())
    }

    #[test]
    fn merge_orders_unsorted_captures_across_multiple_passes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let first = dir.path().join("first.tsv");
        let second = dir.path().join("second.csv.zst");
        let output = dir.path().join("merged.csv.zst");
        for (input, numbers) in [
            (&first, (0..20).rev().collect::<Vec<_>>()),
            (&second, (20..40).rev().collect()),
        ] {
            let file = File::create(input)?;
            let file: Box<dyn Write> = if input == &second {
                Box::new(zstd::Encoder::new(file, 1)?.auto_finish())
            } else {
                Box::new(file)
            };
            let mut writer = writer(file)?;
            for number in numbers {
                let start = format!("2026-01-01T00:00:{number:02}Z");
                let end = format!("2026-01-01T00:00:{number:02}.001Z");
                writer.write_record([
                    "0",
                    "0",
                    "GET",
                    "node",
                    "1",
                    "4096",
                    "endpoint\tname",
                    "object",
                    "Authorization: Bearer hidden",
                    &start,
                    "",
                    "",
                    &end,
                    "1000000",
                    "0",
                ])?;
            }
            writer.flush()?;
        }
        sort(&[first, second], &output, 1)?;
        let output_rows = reader(&output)?
            .records()
            .collect::<std::result::Result<Vec<_>, _>>()?;
        assert_eq!(output_rows.len(), 40);
        for (index, row) in output_rows.iter().enumerate() {
            assert_eq!(row[0].parse::<usize>()?, index);
            assert_eq!(&row[1], if index < 20 { "0" } else { "1" });
            assert!(!row[8].is_empty() && !row[8].contains("hidden"));
            assert_eq!(&row[6], "endpoint\tname");
            assert_eq!(&row[9], format!("2026-01-01T00:00:{index:02}Z"));
        }
        Ok(())
    }
}
