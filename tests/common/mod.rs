//! SFTP servers from `compose.test.yaml`, reached through Toxiproxy.
#![allow(dead_code)] // Each test file uses a part of this.

use std::path::Path;
use std::time::Duration;

use anyhow::{Result, ensure};
use pbs_proxy::sftp::Config;
use russh::keys::PublicKey;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const SERVERS: [&str; 2] = ["sftp-openssh:22", "sftp-sftpgo:2022"];
pub const KEYS: &str = "/testenv";
pub const LIMIT: Duration = Duration::from_secs(3);
const TOXIPROXY: &str = "toxiproxy";

/// A Toxiproxy listener in front of one SFTP server.
pub struct Link {
    name: String,
    pub port: u16,
}

impl Link {
    pub async fn new(port: u16, upstream: &str) -> Result<Self> {
        let name = format!("link-{port}");
        let _ = toxiproxy("DELETE", &format!("/proxies/{name}"), "").await;
        let body = format!(
            r#"{{"name":"{name}","listen":"0.0.0.0:{port}","upstream":"{upstream}","enabled":true}}"#
        );
        toxiproxy("POST", "/proxies", &body).await?;
        Ok(Self { name, port })
    }

    pub async fn toxic(&self, kind: &str, stream: &str, attributes: &str) -> Result<()> {
        let body = format!(
            r#"{{"name":"{kind}-{stream}","type":"{kind}","stream":"{stream}","attributes":{attributes}}}"#
        );
        toxiproxy("POST", &format!("/proxies/{}/toxics", self.name), &body).await
    }

    /// Swallows all data in both directions and keeps the connections open.
    pub async fn silence(&self) -> Result<()> {
        self.toxic("timeout", "upstream", r#"{"timeout":0}"#)
            .await?;
        self.toxic("timeout", "downstream", r#"{"timeout":0}"#)
            .await
    }

    pub async fn restore(&self) -> Result<()> {
        for stream in ["upstream", "downstream"] {
            let path = format!("/proxies/{}/toxics/timeout-{stream}", self.name);
            toxiproxy("DELETE", &path, "").await?;
        }
        Ok(())
    }

    /// Closes all connections and stops listening.
    pub async fn cut(&self) -> Result<()> {
        let path = format!("/proxies/{}", self.name);
        toxiproxy("POST", &path, r#"{"enabled":false}"#).await
    }

    /// Accepts connections again after `cut`.
    pub async fn resume(&self) -> Result<()> {
        let path = format!("/proxies/{}", self.name);
        toxiproxy("POST", &path, r#"{"enabled":true}"#).await
    }

    pub fn config(&self) -> Result<Config> {
        Ok(Config {
            host: TOXIPROXY.into(),
            port: self.port,
            user: "proxytest".into(),
            key_file: format!("{KEYS}/client_key").into(),
            host_keys: vec![host_key("host_key.pub")?],
            connect_timeout: LIMIT,
            request_timeout: LIMIT,
            plain: false,
        })
    }
}

pub fn host_key(name: &str) -> Result<PublicKey> {
    Ok(PublicKey::read_openssh_file(Path::new(&format!(
        "{KEYS}/{name}"
    )))?)
}

/// Minimal HTTP client for the Toxiproxy control API.
async fn toxiproxy(method: &str, path: &str, body: &str) -> Result<()> {
    let mut tcp = TcpStream::connect((TOXIPROXY, 8474)).await?;
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {TOXIPROXY}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    tcp.write_all(request.as_bytes()).await?;
    let mut response = String::new();
    tcp.read_to_string(&mut response).await?;
    ensure!(response.starts_with("HTTP/1.1 2"), "{path}: {response}");
    Ok(())
}
