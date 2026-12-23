//! Rewrite the schema reference, or export the Solana v1 contracts to stdout.
use anyhow::Result;
use clap::Parser;

#[derive(Parser)]
struct Options {
    /// Print Solana v1 Raw and proposed derived Delta schemas without writing files.
    #[arg(long)]
    solana_v1_json: bool,
}

fn main() -> Result<()> {
    if Options::parse().solana_v1_json {
        let catalog = blocks::schema_docs::solana_v1_json()?;
        serde_json::to_writer_pretty(std::io::stdout().lock(), &catalog)?;
        println!();
        return Ok(());
    }
    for path in blocks::schema_docs::write_all(&blocks::schema_docs::docs_dir())? {
        println!("wrote {}", path.display());
    }
    Ok(())
}
