// SPDX-License-Identifier: Apache-2.0

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use hyper::service::service_fn;
use pbs_proxy::api::App;
use pbs_proxy::auth::Auth;
use pbs_proxy::config::Config;
use pbs_proxy::repo::Message;
use pbs_proxy::{local, server, tls};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tracing::info;
use tracing_subscriber::EnvFilter;

/// Speaks the Proxmox Backup Server protocol and stores backups on SFTP.
#[derive(Parser)]
#[command(version = pbs_proxy::VERSION)]
struct Args {
    /// Configuration file; environment variables override it.
    #[arg(
        long,
        env = "PBS_PROXY_CONFIG",
        default_value = "/etc/pbs-proxy/config.yaml"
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
    /// Check that the SFTP server has everything that the backups need.
    Check {
        /// Also read all stored data. This downloads everything.
        #[arg(long)]
        read_data: bool,
    },
    /// Find chunks that no backup needs any more, and free the space.
    Gc {
        /// Delete them instead of only showing how many there are.
        #[arg(long)]
        delete: bool,
    },
    /// Rebuild the local index from what is on the SFTP server.
    Reindex {
        /// Take the repository over from another installation that is gone for
        /// good.
        #[arg(long)]
        take_over: bool,
    },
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
            println!("{}", local::health(&config).await?);
            Ok(())
        }
        Command::Check { read_data } => {
            run_job(&config, &format!("/jobs/check?read-data={read_data}")).await
        }
        Command::Gc { delete } => run_job(&config, &format!("/jobs/gc?delete={delete}")).await,
        Command::Reindex { take_over } => {
            run_job(&config, &format!("/jobs/reindex?take-over={take_over}")).await
        }
    }
}

/// Lets the running server do something and shows what it says.
async fn run_job(config: &Config, path: &str) -> Result<()> {
    let auth = Auth::new(
        &config.login.user,
        config.login.password.as_str(),
        &config.data_dir,
    )?;
    let report = |message: &Message| match message {
        Message::Progress(text) => eprintln!("... {text}"),
        Message::Info(text) => println!("{text}"),
        Message::Problem(text) => eprintln!("problem: {text}"),
        Message::Done => {}
    };
    ensure!(
        local::run(config, &auth, path, report).await?,
        "there were problems, see above"
    );
    Ok(())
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
    let auth = Auth::new(
        &config.login.user,
        config.login.password.as_str(),
        &config.data_dir,
    )?;
    let app = App::new(&config, auth)?;
    let listener = TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("listening on {}", config.listen))?;
    info!("pbs-proxy {} on {}", pbs_proxy::VERSION, config.listen);
    info!("certificate fingerprint {}", identity.fingerprint());
    let zone = jiff::tz::TimeZone::system();
    match zone.is_unknown() {
        true => info!("time zone: UTC, because TZ is not set or not known"),
        false => info!(
            "time zone: {}",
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
    // On its own, so that it does not hold up the others.
    let gc = {
        let app = app.clone();
        tokio::spawn(async move {
            match config.gc {
                Some(schedule) => app.repo.schedule_gc(&schedule).await,
                None => {
                    info!("gc is off, space is only freed by hand");
                    std::future::pending().await
                }
            }
        })
    };
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        () = server::serve(listener, identity.acceptor()?, service) => {}
        () = app.repo.monitor() => {}
        result = gc => result.context("scheduled gc")?,
        _ = terminate.recv() => info!("stopping"),
        _ = interrupt.recv() => info!("stopping"),
    }
    Ok(())
}
