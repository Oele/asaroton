//! The Asaroton Matrix homeserver binary.

#![allow(unreachable_pub)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

mod config;
#[cfg(any(feature = "sqlite", feature = "mysql"))]
mod convert_database;
mod import_synapse;
mod livekit_config;
mod log_queue;
mod oauth;
mod server;
mod sfu;
mod tls;

use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(name = "asaroton", version, about = "A modern Matrix homeserver")]
struct Cli {
    /// Path to the configuration file.
    #[arg(short, long, env = "ASAROTON_CONFIG", default_value = "asaroton.toml")]
    config: PathBuf,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run the server (default).
    Serve,
    /// Run database migrations and exit.
    Migrate,
    /// Print the embedded forward migration versions in order, separated by commas.
    MigrationVersions {
        /// Select the migration history without opening a database.
        #[arg(long, value_enum, default_value = "postgres")]
        database: MigrationDatabase,
    },
    /// Issue a single-use registration invitation and print its token.
    RegistrationToken {
        /// How long the invitation is valid, in seconds.
        #[arg(long, default_value_t = 86_400, value_parser = clap::value_parser!(i64).range(1..))]
        valid_for_seconds: i64,
    },
    /// Print the server's signing key ID and public key.
    ShowKey,
    /// Store the plain text of older messages for substring search (see `search.mode`).
    SearchBackfill,
    /// Copy a Synapse homeserver's data into this (empty) database.
    ImportSynapse(import_synapse::ImportArgs),
    /// Copy another Asaroton database into this (empty) one, which may be of a different kind.
    #[cfg(any(feature = "sqlite", feature = "mysql"))]
    ConvertDatabase(convert_database::ConvertArgs),
    /// Print a complete `livekit.yaml` for the SFU described by `[rtc.livekit]`.
    LivekitConfig,
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum MigrationDatabase {
    Postgres,
    #[cfg(feature = "sqlite")]
    Sqlite,
    #[cfg(feature = "mysql")]
    Mysql,
}

fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    if let Some(Command::MigrationVersions { database }) = cli.command {
        let migrations = match database {
            MigrationDatabase::Postgres => &asaroton_store::postgres::MIGRATOR,
            #[cfg(feature = "sqlite")]
            MigrationDatabase::Sqlite => &asaroton_store::sqlite::MIGRATOR,
            #[cfg(feature = "mysql")]
            MigrationDatabase::Mysql => &asaroton_store::mysql::MIGRATOR,
        };
        let versions = migrations
            .iter()
            .filter(|migration| !migration.migration_type.is_down_migration())
            .map(|migration| migration.version.to_string())
            .collect::<Vec<_>>();
        println!("{}", versions.join(","));
        return std::process::ExitCode::SUCCESS;
    }
    let config = match config::Config::load(&cli.config) {
        Ok(config) => config,
        Err(e) => return failed_before_logging(&e),
    };
    if matches!(cli.command, Some(Command::LivekitConfig)) {
        return match livekit_config::print(&config, &cli.config) {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(e) => failed_before_logging(&e),
        };
    }
    if matches!(cli.command, Some(Command::RegistrationToken { .. })) {
        tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .init();
    } else {
        server::init_tracing(&config);
    }
    // Before the runtime starts its threads: this changes the environment.
    let from_systemd = if matches!(cli.command, None | Some(Command::Serve)) {
        server::sockets_from_systemd()
    } else {
        Vec::new()
    };
    if let Err(e) = log_queue::LOG.start(std::io::stdout()) {
        tracing::warn!(error = %e, "the log has no thread of its own: whoever logs waits for it");
    }
    let result = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(anyhow::Error::from)
        .and_then(|runtime| {
            let result = runtime.block_on(async move {
                match cli.command.unwrap_or(Command::Serve) {
                    Command::Serve => server::serve(config, from_systemd).await,
                    Command::Migrate => server::migrate_only(config).await,
                    Command::RegistrationToken { valid_for_seconds } => {
                        server::registration_token(config, valid_for_seconds).await
                    }
                    Command::ShowKey => server::show_key(config).await,
                    Command::SearchBackfill => server::search_backfill(config).await,
                    Command::ImportSynapse(args) => import_synapse::run(config, args).await,
                    #[cfg(any(feature = "sqlite", feature = "mysql"))]
                    Command::ConvertDatabase(args) => convert_database::run(config, args).await,
                    Command::MigrationVersions { .. } | Command::LivekitConfig => {
                        unreachable!("handled before the runtime starts")
                    }
                }
            });
            // What had to be finished is finished by now (a server that stops waits for its
            // requests itself). Dropping the runtime would wait for every blocking call that
            // is still out, and a name lookup for a server that does not answer can be out
            // for half a minute: the process would not end when it is told to.
            runtime.shutdown_background();
            result
        });
    let code = match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            // Through the logger, with every cause: a server that cannot start (database
            // unreachable, a migration that does not apply, a port in use) otherwise leaves
            // nothing with a level in the log, and whoever reads it by level sees a clean one.
            tracing::error!(error = %format!("{e:#}"), "asaroton stopped with an error");
            std::process::ExitCode::FAILURE
        }
    };
    log_queue::LOG.finish();
    code
}

/// Reports an error from before the logger exists (it is set up from the configuration).
/// Under systemd the line gets the prefix that the journal reads as priority "err".
fn failed_before_logging(e: &anyhow::Error) -> std::process::ExitCode {
    let prefix = if std::env::var_os("JOURNAL_STREAM").is_some() {
        "<3>"
    } else {
        ""
    };
    eprintln!("{prefix}ERROR asaroton: {e:#}");
    std::process::ExitCode::FAILURE
}
