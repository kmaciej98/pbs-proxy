//! Client side of the Docker health check.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;

use crate::config::Config;
use crate::tls::Identity;

const TIMEOUT: Duration = Duration::from_secs(5);

/// Returns what the server says about itself, or an error if it does not answer.
pub async fn check(config: &Config) -> Result<String> {
    let mut address = config.listen;
    if address.ip().is_unspecified() {
        address = match address {
            SocketAddr::V4(_) => (Ipv4Addr::LOCALHOST, address.port()).into(),
            SocketAddr::V6(_) => (Ipv6Addr::LOCALHOST, address.port()).into(),
        };
    }
    let identity = Identity::load(&config.data_dir)?;
    timeout(TIMEOUT, request(address, &identity))
        .await
        .context("no answer")?
}

async fn request(address: SocketAddr, identity: &Identity) -> Result<String> {
    let tls = TlsConnector::from(Arc::new(identity.client_config()?));
    let tcp = TcpStream::connect(address).await?;
    let mut stream = tls.connect(ServerName::try_from("pbs-proxy")?, tcp).await?;
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: pbs-proxy\r\nConnection: close\r\n\r\n")
        .await?;
    let mut reply = Vec::new();
    // The server may close the connection without a TLS goodbye.
    let _ = stream.read_to_end(&mut reply).await;
    let reply = String::from_utf8_lossy(&reply);
    match reply.split_once("\r\n\r\n") {
        Some((head, body)) if head.starts_with("HTTP/1.1 200") => Ok(body.to_string()),
        _ => bail!("unexpected answer"),
    }
}
