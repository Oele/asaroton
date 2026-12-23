//! `asaroton convert-database`: copy the server's data into another kind of database.

use anyhow::Context as _;
use asaroton_store::convert::{Progress, convert};

use crate::config::Config;

#[derive(Debug, clap::Args)]
pub struct ConvertArgs {
    /// URL of the Asaroton database to copy. It is only read. No server may be using it. The
    /// environment variable keeps a password out of the list of processes.
    #[arg(long, env = "ASAROTON_CONVERT_FROM", hide_env_values = true)]
    from: String,
}

pub async fn run(config: Config, args: ConvertArgs) -> anyhow::Result<()> {
    convert_into(&args.from, &config.database_url).await
}

pub async fn convert_into(from: &str, to: &str) -> anyhow::Result<()> {
    let start = std::time::Instant::now();
    let rows = convert(from, to, &|progress| match progress {
        Progress::Copied { table, rows } if rows > 0 => println!("{table}: {rows}"),
        Progress::Comparing => println!("comparing the two databases"),
        _ => {}
    })
    .await
    .context("converting the database")?;
    println!(
        "done in {} s: {rows} rows are the same in both databases",
        start.elapsed().as_secs()
    );
    Ok(())
}
