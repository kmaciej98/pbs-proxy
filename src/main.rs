use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use hyper::service::service_fn;
use pbs_proxy::api::App;
use pbs_proxy::auth::Auth;
use pbs_proxy::config::Config;
use pbs_proxy::{health, server, tls};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tracing::info;
use tracing_subscriber::EnvFilter;

/// Speaks the Proxmox Backup Server protocol and stores backups on SFTP.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Configuration file; environment variables override it.
    #[arg(
        long,
        env = "PBS_PROXY_CONFIG",
        default_value = "/etc/pbs-proxy/config.toml"
    )]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the server.
    Serve,
    /// Print the certificate fingerprint to enter in Proxmox VE.
    Fingerprint,
    /// Check whether the server is running, for Docker.
    Healthcheck,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<()> {
    let config = Config::load(&args.config, std::env::vars())?;
    match args.command {
        Command::Serve => serve(config).await,
        Command::Fingerprint => {
            println!("{}", load_identity(&config)?.fingerprint());
            Ok(())
        }
        Command::Healthcheck => {
            // An outage of the SFTP server is reported but is no reason to
            // restart the proxy.
            println!("{}", health::check(&config).await?);
            Ok(())
        }
    }
}

fn load_identity(config: &Config) -> Result<tls::Identity> {
    ensure!(
        config.data_dir.is_dir(),
        "{:?} is not a directory",
        config.data_dir
    );
    tls::Identity::load_or_create(&config.data_dir)
}

async fn serve(config: Config) -> Result<()> {
    let filter = EnvFilter::try_from_env("PBS_PROXY_LOG").unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_ansi(false)
        .init();

    let identity = load_identity(&config)?;
    let auth = Auth::new(&config.login.user, &config.password()?, &config.data_dir)?;
    let app = App::new(&config, auth)?;
    let listener = TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("listening on {}", config.listen))?;
    info!(
        "pbs-proxy {} on {}",
        env!("CARGO_PKG_VERSION"),
        config.listen
    );
    info!("certificate fingerprint {}", identity.fingerprint());
    let zone = jiff::tz::TimeZone::system();
    match zone.is_unknown() {
        true => info!("time zone for retention: UTC, because TZ is not set or not known"),
        false => info!(
            "time zone for retention: {}",
            zone.iana_name().unwrap_or("the rule in TZ")
        ),
    }
    if !config.require_encryption {
        info!("unencrypted backups are accepted");
    }

    let service = {
        let app = app.clone();
        service_fn(move |req| app.clone().handle(req))
    };
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        () = server::serve(listener, identity.acceptor()?, service) => {}
        () = app.repo.monitor() => {}
        _ = terminate.recv() => info!("stopping"),
        _ = interrupt.recv() => info!("stopping"),
    }
    Ok(())
}
