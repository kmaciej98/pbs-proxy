// SPDX-License-Identifier: Apache-2.0

//! Client side of the commands that run next to the server, in the same
//! container: the Docker health check and jobs.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::pki_types::ServerName;

use crate::auth::{Auth, LOCAL_HEADER};
use crate::config::Config;
use crate::repo::Message;
use crate::tls::Identity;

const TIMEOUT: Duration = Duration::from_secs(5);
/// Longest silence of a job. Reading a single large index may take a while.
const JOB_TIMEOUT: Duration = Duration::from_secs(600);

/// Returns what the server says about itself, or an error if it does not answer.
pub async fn health(config: &Config) -> Result<String> {
    let request = async {
        let mut stream = connect(config).await?;
        send(&mut stream, "GET", "/health", "").await?;
        let mut reply = String::new();
        // The server may close the connection without a TLS goodbye.
        let _ = stream.read_to_string(&mut reply).await;
        match reply.split_once("\r\n\r\n") {
            Some((head, body)) if is_ok(head) => Ok(body.to_string()),
            _ => bail!("unexpected answer"),
        }
    };
    timeout(TIMEOUT, request).await.context("no answer")?
}

/// Starts a job and hands over what it reports. Returns whether it was completed
/// without finding any problem.
pub async fn run(
    config: &Config,
    auth: &Auth,
    path: &str,
    mut report: impl FnMut(&Message),
) -> Result<bool> {
    let mut stream = timeout(TIMEOUT, connect(config))
        .await
        .context("no answer")?
        .context("the server is not running")?;
    let token = format!("{LOCAL_HEADER}: {}\r\n", auth.local_token());
    send(&mut stream, "POST", path, &token).await?;

    let mut lines = BufReader::new(stream).lines();
    let status = lines.next_line().await?.unwrap_or_default();
    // Skip the headers.
    while lines
        .next_line()
        .await?
        .is_some_and(|line| !line.is_empty())
    {}
    if !is_ok(&status) {
        let message = lines.next_line().await?.unwrap_or(status);
        bail!("{message}");
    }

    let mut good = true;
    loop {
        let line = timeout(JOB_TIMEOUT, lines.next_line()).await;
        // The last message of a failed job is a problem.
        let Some(line) = line.context("no answer")?.ok().flatten() else {
            ensure!(!good, "connection to the server lost");
            return Ok(false);
        };
        let message = serde_json::from_str(&line)?;
        report(&message);
        match message {
            Message::Done => return Ok(good),
            Message::Problem(_) => good = false,
            Message::Info(_) | Message::Progress(_) => {}
        }
    }
}

async fn connect(config: &Config) -> Result<TlsStream<TcpStream>> {
    let mut address = config.listen;
    if address.ip().is_unspecified() {
        address = match address {
            SocketAddr::V4(_) => (Ipv4Addr::LOCALHOST, address.port()).into(),
            SocketAddr::V6(_) => (Ipv6Addr::LOCALHOST, address.port()).into(),
        };
    }
    ensure!(
        config.data_dir.is_dir(),
        "{:?} is not a directory",
        config.data_dir
    );
    let identity = Identity::load(&config.data_dir)?;
    let tls = TlsConnector::from(Arc::new(identity.client_config()?));
    let tcp = TcpStream::connect(address).await?;
    Ok(tls.connect(ServerName::try_from("pbs-proxy")?, tcp).await?)
}

/// Uses HTTP/1.0, in which the content just goes on until the connection is
/// closed.
async fn send(
    stream: &mut TlsStream<TcpStream>,
    method: &str,
    path: &str,
    headers: &str,
) -> Result<()> {
    let request = format!(
        "{method} {path} HTTP/1.0\r\nHost: pbs-proxy\r\n{headers}Content-Length: 0\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

fn is_ok(head: &str) -> bool {
    head.starts_with("HTTP/1.0 200") || head.starts_with("HTTP/1.1 200")
}
