//! `fireparq backfill`: fill S3 history with parallel writers
//! (#725, [`crate::ingest::backfill`]). `open` runs through the `build`
//! setup, since it binds the dataset's stream; `seal` and `status` need only
//! the dataset root and its S3 settings.

use anyhow::Result;
use clap::{Args, Subcommand};

use crate::cli::BuildArgs;
use crate::recovery::RecoveryStorageArgs;

#[derive(Subcommand, Debug)]
pub enum BackfillCommands {
    /// Open a parallel S3 backfill. Solana can also extend a frozen prefix.
    ///
    /// Takes the settings of `build` and creates tables at a new root.
    /// With --solana-resume-after, keep the original --start-block and
    /// supply the exact durable slot. Get the Solana bounds from
    /// `backfill slot-ranges`. Run one `build` per lane with the same
    /// settings and its exact --start-block and --stop-block. Until
    /// `backfill seal`, every other `build` into the root is refused.
    Open(Box<BackfillOpenArgs>),
    /// Seal a complete backfill into an ordinary dataset.
    ///
    /// Refuses unless every lane is complete and released, and `blocks` holds
    /// exactly the backfill's range, each block once and linked to its
    /// parent. Then `build` without --stop-block continues live from the
    /// backfill's stop block.
    Seal(BackfillSealArgs),
    /// Report a backfill's lanes without changing anything.
    Status(RecoveryStorageArgs),
    /// Print compact JSON start/stop objects for an unsealed Solana plan.
    /// Reads the plan and root checkpoint only. Includes completed lanes.
    SlotRanges(RecoveryStorageArgs),
}

#[derive(Args, Debug)]
pub struct BackfillOpenArgs {
    #[command(flatten)]
    pub build: BuildArgs,
    /// Blocks per lane, or target slot width with --solana-slot-lanes.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..), help_heading = "Block Range")]
    pub lane_blocks: u64,
    /// Plan finalized Solana Raw v1 lanes near each target slot width.
    /// Read exact ranges from backfill status before dispatching workers.
    #[arg(long, help_heading = "Block Range")]
    pub solana_slot_lanes: bool,
    /// Freeze an existing settled Solana prefix at this exact durable slot.
    /// Retain the original --start-block. Omit for a fresh root.
    #[arg(long, requires = "solana_slot_lanes", help_heading = "Block Range")]
    pub solana_resume_after: Option<u64>,
}

#[derive(Args, Debug)]
pub struct BackfillSealArgs {
    #[command(flatten)]
    pub storage: RecoveryStorageArgs,
    /// Dense plans only. Skip the check of `blocks` (first and last block, gaps, duplicates and
    /// parent links across lanes).
    #[arg(long, default_value = "false")]
    pub no_validate: bool,
}

/// `seal` and `status`. `open` is run by the binary, with the mapper.
pub async fn run_backfill(command: &BackfillCommands) -> Result<()> {
    match command {
        BackfillCommands::Open(_) => {
            anyhow::bail!("`backfill open` needs the block mapper; run it through fireparq")
        }
        BackfillCommands::SlotRanges(storage) => {
            let ranges =
                crate::ingest::backfill::slot_ranges(&storage.path, &storage.aws()).await?;
            #[derive(serde::Serialize)]
            struct Range {
                start: u64,
                stop: u64,
            }
            let items: Vec<_> = ranges
                .into_iter()
                .map(|(start, stop)| Range { start, stop })
                .collect();
            println!("{}", serde_json::to_string(&items)?);
        }
        BackfillCommands::Status(storage) => {
            let status = crate::ingest::backfill_status(&storage.path, &storage.aws()).await?;
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        BackfillCommands::Seal(args) => {
            let path = args.storage.path.trim_end_matches('/');
            let aws = args.storage.aws();
            crate::cli::validate_s3_output_credentials(
                path,
                args.storage.aws.aws_access_key_id.as_deref(),
                args.storage.aws.aws_secret_access_key.as_deref(),
            )?;
            // Cheap refusals first, then the read of `blocks`, then the seal
            // itself, which checks every lane again under the owner. A lane
            // that is complete stays complete, so nothing can change between.
            let range = crate::ingest::seal_preflight(path, &aws).await?;
            if let (Some((start, stop)), false) = (range, args.no_validate) {
                let blocks = format!("{path}/blocks");
                let check =
                    crate::cli::validate_block_range(&blocks, Some(&aws), start, stop).await?;
                if !check.is_valid() {
                    let more = check.problem_count - check.problems.len() as u64;
                    anyhow::bail!(
                        "`blocks` does not hold exactly blocks {start} to {} (version {}, {} \
                         blocks in {} files); the dataset was not sealed: {}{}",
                        stop - 1,
                        check.version,
                        check.total_blocks,
                        check.files_scanned,
                        check.problems.join("; "),
                        if more > 0 {
                            format!("; and {more} more")
                        } else {
                            String::new()
                        }
                    );
                }
            }
            let sealed = crate::ingest::seal_backfill(path, &aws).await?;
            println!("{}", serde_json::to_string_pretty(&sealed)?);
        }
    }
    Ok(())
}
