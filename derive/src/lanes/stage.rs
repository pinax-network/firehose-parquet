//! One private scratch directory per closed source date. A lane never opens
//! a Delta output. A retry sees either no date or the entire immutable date.
//! Only trusted workers and the publisher may access this shared filesystem.

use std::fs::{self, File};
use std::io::{self, BufReader, Read, Seek};
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};
use deltalake_core::arrow::array::{Array, Int64Array, RecordBatch};
use deltalake_core::arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::scan::{self, Sink, SinkError, Step};
use crate::source::{Pinned, Source, BLOCK_NUM};
use crate::table::{FileKind, Table};
use crate::tables::{TableSpec, Tier};
use crate::writer::{FileWriter, Written};

const RECEIPT: &str = "receipt.json";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    plan: String,
    date: String,
    after: i64,
    through: i64,
    tables: Vec<Entry>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    name: String,
    decoder_version: i64,
    rows: u64,
    sha256: String,
}

// Derive names only from the plan's date and the compiled table registry.
// Check the date directory separately so a dangling symlink is never
// mistaken for an absent date.
fn directory(path: &Path) -> Result<()> {
    ensure!(
        path.symlink_metadata()?.is_dir(),
        "expected a real staging directory"
    );
    Ok(())
}

fn open(path: &Path) -> Result<File> {
    ensure!(
        path.symlink_metadata()?.is_file(),
        "expected a regular staging file"
    );
    Ok(File::open(path)?)
}

fn path(dir: &Path, spec: &TableSpec) -> PathBuf {
    dir.join(format!("{}.arrow", spec.name))
}

fn digest(file: &mut File) -> Result<String> {
    let mut hash = Sha256::new();
    io::copy(file, &mut hash)?;
    Ok(hex::encode(hash.finalize()))
}

struct Scratch {
    spec: TableSpec,
    writer: StreamWriter<File>,
}

impl Scratch {
    fn new(dir: &Path, spec: TableSpec) -> Result<Self> {
        ensure!(spec.tier == Tier::Protocols, "expected a Protocols table");
        let file = File::create_new(path(dir, &spec))?;
        let writer = StreamWriter::try_new(file, &spec.file_schema())?;
        Ok(Self { spec, writer })
    }

    fn finish(self, dir: &Path, rows: u64) -> Result<Entry> {
        // Finish even a table with no rows. Its schema and explicit zero
        // count distinguish an empty partition from a missing result.
        self.writer.into_inner()?.sync_all()?;
        Ok(Entry {
            name: self.spec.name.to_owned(),
            decoder_version: self.spec.decoder_version,
            rows,
            sha256: digest(&mut open(&path(dir, &self.spec))?)?,
        })
    }
}

impl Sink for Scratch {
    async fn write(&mut self, batch: RecordBatch) -> Result<(), SinkError> {
        Ok(self.writer.write(&batch)?)
    }

    async fn restart(&mut self) -> Result<(), SinkError> {
        // A source file was replaced. Start a fresh IPC stream on the same
        // private inode, discarding all batches from the first attempt.
        let mut file = self.writer.get_ref().try_clone()?;
        file.set_len(0)?;
        file.rewind()?;
        self.writer = StreamWriter::try_new(file, &self.spec.file_schema())?;
        Ok(())
    }
}

pub(super) async fn stage(
    root: &Path,
    id: &str,
    source: &Source,
    pinned: &Pinned,
    specs: &[TableSpec],
    step: Step,
) -> Result<()> {
    directory(root)?;
    ensure!(
        pinned.dates.is_closed(step.date)
            && pinned.dates.get(step.date).is_some_and(|d| {
                step.after.checked_add(1) == Some(d.first) && step.through == d.last
            }),
        "a lane requires a complete closed source date"
    );
    let date = step.date.to_string();
    let dest = root.join(&date);
    match dest.symlink_metadata() {
        Ok(_) => return verify(root, id, specs, step),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }

    let tmp = tempfile::Builder::new().prefix(".lane-").tempdir_in(root)?;
    let dir = tmp.path();
    let mut sinks = specs
        .iter()
        .map(|&spec| Scratch::new(dir, spec))
        .collect::<Result<Vec<_>>>()?;
    let inputs = source.input_snapshots()?;
    let derived =
        scan::derive_all(source, pinned, specs, step, scan::BATCH_ROWS, &mut sinks).await?;
    ensure!(
        source.covers_inputs(&inputs)?,
        "a source table changed during staging"
    );
    ensure!(derived.len() == specs.len(), "incomplete date scan");
    let tables = sinks
        .into_iter()
        .zip(derived)
        .map(|(sink, result)| sink.finish(dir, result?.counters.rows))
        .collect::<Result<Vec<_>>>()?;
    let receipt = Receipt {
        plan: id.to_owned(),
        date,
        after: step.after,
        through: step.through,
        tables,
    };
    let file = File::create_new(dir.join(RECEIPT))?;
    serde_json::to_writer(&file, &receipt)?;
    file.sync_all()?;
    File::open(dir)?.sync_all()?;
    // Every installed directory is nonempty. A concurrent winner cannot
    // be replaced by rename. Check its receipt before accepting the retry.
    match fs::rename(dir, &dest) {
        Ok(()) => File::open(root)?.sync_all()?,
        Err(_) if dest.symlink_metadata().is_ok() => return verify(root, id, specs, step),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

fn receipt(root: &Path, id: &str, step: Step) -> Result<(PathBuf, Receipt)> {
    directory(root)?;
    let dir = root.join(step.date.to_string());
    directory(&dir)?;
    let file = open(&dir.join(RECEIPT))?;
    ensure!(
        file.metadata()?.len() <= 256 * 1024,
        "oversized lane receipt"
    );
    let receipt: Receipt = serde_json::from_reader(BufReader::new(file))?;
    ensure!(
        receipt.plan == id
            && receipt.date == step.date.to_string()
            && receipt.after == step.after
            && receipt.through == step.through,
        "lane receipt does not match the planned date"
    );
    Ok((dir, receipt))
}

/// Verify and publish through the same checks. Recheck the checksum on
/// every open, before parsing IPC message lengths, then rewind that handle.
struct Batches {
    reader: StreamReader<BufReader<File>>,
    previous: i64,
    remaining: u64,
    step: Step,
}

impl Batches {
    fn new(dir: &Path, spec: &TableSpec, entry: &Entry, step: Step) -> Result<Self> {
        ensure!(
            entry.name == spec.name && entry.decoder_version == spec.decoder_version,
            "staged table or decoder mismatch for {}",
            spec.name
        );
        let mut file = open(&path(dir, spec))?;
        ensure!(
            entry.sha256 == digest(&mut file)?,
            "staged checksum mismatch for {}",
            spec.name
        );
        file.rewind()?;
        let reader = StreamReader::try_new_buffered(file, None)?;
        ensure!(
            reader.schema() == spec.file_schema(),
            "staged schema mismatch for {}",
            spec.name
        );
        Ok(Self {
            reader,
            previous: step.after,
            remaining: entry.rows,
            step,
        })
    }

    fn next(&mut self) -> Result<Option<RecordBatch>> {
        let Some(batch) = self.reader.next().transpose()? else {
            ensure!(self.remaining == 0, "missing staged rows");
            ensure!(
                self.reader.get_mut().read(&mut [0])? == 0,
                "trailing staged IPC bytes"
            );
            return Ok(None);
        };
        self.remaining = self
            .remaining
            .checked_sub(batch.num_rows() as u64)
            .context("extra staged rows")?;
        let blocks = batch
            .column_by_name(BLOCK_NUM)
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
            .context("missing block numbers in staged batch")?;
        ensure!(
            blocks.null_count() == 0,
            "null block number in staged batch"
        );
        for &block in blocks.values() {
            ensure!(
                block > self.step.after && block <= self.step.through && block >= self.previous,
                "out-of-range or unordered block in staged batch"
            );
            self.previous = block;
        }
        Ok(Some(batch))
    }
}

pub(super) fn verify(root: &Path, id: &str, specs: &[TableSpec], step: Step) -> Result<()> {
    let (dir, receipt) = receipt(root, id, step)?;
    ensure!(
        !specs.is_empty() && receipt.tables.len() == specs.len(),
        "wrong staged table count"
    );
    // Every expected file is opened below, and no other files are allowed.
    let files = fs::read_dir(&dir)?.try_fold(0, |n, item| item.map(|_| n + 1))?;
    ensure!(files == specs.len() + 1, "unexpected staged file inventory");
    for (entry, spec) in receipt.tables.iter().zip(specs) {
        let mut batches = Batches::new(&dir, spec, entry, step)?;
        while batches.next()?.is_some() {}
    }
    Ok(())
}

pub(super) async fn materialize(
    root: &Path,
    id: &str,
    table: &Table,
    step: Step,
    file_rows: u64,
) -> Result<Written> {
    let (dir, receipt) = receipt(root, id, step)?;
    let mut matching = receipt
        .tables
        .iter()
        .filter(|t| t.name == table.spec().name);
    let entry = matching.next().context("staged table missing")?;
    ensure!(matching.next().is_none(), "duplicate staged table");
    let mut batches = Batches::new(&dir, table.spec(), entry, step)?;
    let mut writer = FileWriter::new(table, step.date, FileKind::Whole, file_rows)?;
    let result: Result<()> = async {
        while let Some(batch) = batches.next()? {
            writer
                .write(batch)
                .await
                .map_err(anyhow::Error::from_boxed)?;
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        writer.abort().await;
        return Err(error);
    }
    Ok(writer.finish().await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::derived::{create, day, files_on_disk, rows, temp_root};

    fn step() -> Step {
        Step {
            date: day(20),
            after: 99,
            through: 199,
        }
    }

    #[tokio::test]
    async fn restart_discards_every_previous_batch_even_when_the_retry_is_empty() {
        let (_temp, dir) = temp_root();
        let spec = crate::tables::protocols()[0];
        let mut sink = Scratch::new(&dir, spec).unwrap();
        sink.write(rows(&spec, 100..=110, 1, "old")).await.unwrap();
        sink.restart().await.unwrap();
        let entry = sink.finish(&dir, 0).unwrap();
        let mut batches = Batches::new(&dir, &spec, &entry, step()).unwrap();
        assert!(batches.next().unwrap().is_none());
    }

    #[test]
    fn empty_tables_still_require_exact_order_counts_and_files() {
        let (_scratch, root) = temp_root();
        let step = step();
        let dir = root.join(step.date.to_string());
        fs::create_dir(&dir).unwrap();
        let specs = &crate::tables::protocols()[..2];
        let mut receipt = Receipt {
            plan: "id".into(),
            date: step.date.to_string(),
            after: step.after,
            through: step.through,
            tables: specs
                .iter()
                .map(|&spec| Scratch::new(&dir, spec).unwrap().finish(&dir, 0).unwrap())
                .collect(),
        };
        let check = |value: &Receipt| {
            fs::write(dir.join(RECEIPT), serde_json::to_vec(value).unwrap()).unwrap();
            verify(&root, "id", specs, step)
        };
        check(&receipt).unwrap();
        receipt.tables.swap(0, 1);
        assert!(check(&receipt).is_err());
        receipt.tables.swap(0, 1);
        receipt.tables[1].rows = 1;
        assert!(check(&receipt).is_err());
        receipt.tables[1].rows = 0;
        let file = path(&dir, &specs[0]);
        let other = root.join("elsewhere");
        fs::rename(&file, &other).unwrap();
        assert!(check(&receipt).is_err());
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&other, file).unwrap();
            assert!(check(&receipt).is_err());
        }
    }

    #[tokio::test]
    async fn publisher_discards_its_own_parquet_on_a_late_bad_batch() {
        let (_scratch, root) = temp_root();
        let (_out, output) = temp_root();
        let step = step();
        let spec = crate::tables::protocols()[0];
        let table = create(&output, &spec).await;
        let dir = root.join(step.date.to_string());
        fs::create_dir(&dir).unwrap();
        // The first batch closes several one-block files. The next batch
        // has valid IPC and hash, but violates order across the boundary.
        let mut sink = Scratch::new(&dir, spec).unwrap();
        sink.write(rows(&spec, 101..=104, 1, "a")).await.unwrap();
        sink.write(rows(&spec, 100..=100, 1, "b")).await.unwrap();
        let receipt = Receipt {
            plan: "id".into(),
            date: step.date.to_string(),
            after: step.after,
            through: step.through,
            tables: vec![sink.finish(&dir, 5).unwrap()],
        };
        fs::write(dir.join(RECEIPT), serde_json::to_vec(&receipt).unwrap()).unwrap();
        assert!(verify(&root, "id", &[spec], step).is_err());
        let error = materialize(&root, "id", &table, step, 1).await.unwrap_err();
        assert!(error.to_string().contains("unordered block"), "{error}");
        assert!(files_on_disk(&output, spec.name).is_empty());
        assert!(table.progress().await.unwrap().is_none());
    }
}
