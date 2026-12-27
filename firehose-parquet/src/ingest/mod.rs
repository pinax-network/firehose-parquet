//! Authoritative ingestion transactions and accepted stream progress.

pub(crate) mod backfill;
pub(crate) mod binding;
pub(crate) mod controller;
pub(crate) mod eligibility;
pub(crate) mod frontier;
pub(crate) mod maintenance;
pub(crate) mod mirror;
pub(crate) mod parts;
pub(crate) mod rebind;
pub(crate) mod session;
pub(crate) mod state;
pub(crate) mod store;

pub use backfill::{
    backfill_status, ensure_backfill_sealed, enter_backfill_lane, open_backfill,
    open_solana_backfill, parse_lane, seal_backfill, seal_preflight, BackfillOpened, BackfillPlan,
    BackfillSealed, BackfillStatus, LaneReport, LaneState,
};
pub use controller::{CommittedFlush, FlushWorkStats};
pub use session::{
    declare_data_schemas, declare_inventory, ingestion_mutation_scopes, load_authoritative_resume,
    IngestionSession, MapperSemantics, CURSOR_OVERRIDE_REFUSED, PRE_V1_DEFAULT_MIRROR,
};
pub use state::{BlockFamily, Digest, SOLANA_GENESIS_ROUTING_SECONDS};

/// Verify a Solana Raw v1 Delta log's descriptor without opening the private
/// ingest journal. Omitted failed transactions cannot be detected by counting
/// rows because the original transaction indices also skip standalone votes.
pub fn verify_solana_v1(
    expected: &str,
    root: &str,
    aws: &crate::cli::AwsConfig,
    origin_start: u64,
    tables: &std::collections::BTreeMap<String, Digest>,
) -> anyhow::Result<()> {
    use state::*;
    let mut descriptor = StreamDescriptor {
        format_version: FORMAT_VERSION,
        mapper_epoch: MAPPER_EPOCH.into(),
        chain: "solana-mainnet-beta".into(),
        family: BlockFamily::Solana,
        bytes_encoding: "base58".into(),
        extended: false,
        with_votes: false,
        include_failed_transactions: true,
        tables: tables.clone(),
        partition: PartitionPolicy::Date,
        origin_start,
        final_blocks_only: true,
        routing_policy: RoutingPolicy::SolanaLastKnownV1,
        output: binding::resolve_output_identity(root, aws)?,
        mirror: MirrorBinding::Disabled,
    };
    if descriptor.id()?.as_str() == expected {
        return Ok(());
    }
    descriptor.mirror =
        binding::resolve_mirror_binding(root, Some(crate::artifacts::DEFAULT_CURSOR_MIRROR), aws)?;
    anyhow::ensure!(descriptor.id()?.as_str() == expected,
        "expected finalized Solana Raw v1 at its original root with --without-votes --include-failed-transactions and the default or disabled cursor");
    Ok(())
}
