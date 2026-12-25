//! SFTP behaviour against real servers, with failures injected by Toxiproxy.
//!
//! These tests need the services from `compose.test.yaml`; `scripts/test.sh`
//! starts them. Each test uses its own Toxiproxy listener.

use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use pbs_proxy::sftp::{Client, Config, Error};
use russh::keys::PublicKey;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SERVERS: [&str; 2] = ["sftp-openssh:22", "sftp-sftpgo:2022"];
const TOXIPROXY: &str = "toxiproxy";
const KEYS: &str = "/testenv";
const CHUNK: usize = 4 * 1024 * 1024;
const LIMIT: Duration = Duration::from_secs(3);
/// Allowed overrun of a deadline on a busy machine.
const MARGIN: Duration = Duration::from_secs(1);

/// A Toxiproxy listener in front of one SFTP server.
struct Link {
    name: String,
    port: u16,
}

impl Link {
    async fn new(port: u16, upstream: &str) -> Result<Self> {
        let name = format!("link-{port}");
        let _ = toxiproxy("DELETE", &format!("/proxies/{name}"), "").await;
        let body = format!(
            r#"{{"name":"{name}","listen":"0.0.0.0:{port}","upstream":"{upstream}","enabled":true}}"#
        );
        toxiproxy("POST", "/proxies", &body).await?;
        Ok(Self { name, port })
    }

    async fn toxic(&self, kind: &str, stream: &str, attributes: &str) -> Result<()> {
        let body = format!(
            r#"{{"name":"{kind}-{stream}","type":"{kind}","stream":"{stream}","attributes":{attributes}}}"#
        );
        toxiproxy("POST", &format!("/proxies/{}/toxics", self.name), &body).await
    }

    /// Swallows all data in both directions and keeps the connections open.
    async fn silence(&self) -> Result<()> {
        self.toxic("timeout", "upstream", r#"{"timeout":0}"#)
            .await?;
        self.toxic("timeout", "downstream", r#"{"timeout":0}"#)
            .await
    }

    async fn restore(&self) -> Result<()> {
        for stream in ["upstream", "downstream"] {
            let path = format!("/proxies/{}/toxics/timeout-{stream}", self.name);
            toxiproxy("DELETE", &path, "").await?;
        }
        Ok(())
    }

    /// Closes all connections and stops listening.
    async fn cut(&self) -> Result<()> {
        let path = format!("/proxies/{}", self.name);
        toxiproxy("POST", &path, r#"{"enabled":false}"#).await
    }

    fn config(&self) -> Result<Config> {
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

fn host_key(name: &str) -> Result<PublicKey> {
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

fn chunk(seed: u8) -> Vec<u8> {
    (0..CHUNK)
        .map(|i| (i / 7) as u8 ^ (i / 4099) as u8 ^ seed)
        .collect()
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn stores_and_reads_files() -> Result<()> {
    for (index, server) in SERVERS.iter().enumerate() {
        let link = Link::new(21000 + index as u16, server).await?;
        for plain in [false, true] {
            let config = Config {
                plain,
                ..link.config()?
            };
            let client = Client::connect(&config).await?;
            println!("{server}, plain {plain}: {:?}", client.features());
            println!("space: {:?}", client.space(".").await?);

            let dir = format!("files-{plain}");
            client.create_dir(&dir).await?;
            let (temp, path) = (format!("{dir}/temp"), format!("{dir}/file"));
            let data = chunk(1);

            client.put(&temp, &path, &data).await?;
            ensure!(client.get(&path, CHUNK as u64).await? == data);
            // Storing the same chunk again is not an error.
            client.put(&temp, &path, &data).await?;
            ensure!(client.get(&path, CHUNK as u64).await? == data);
            ensure!(client.size(&temp).await.unwrap_err().is_not_found());

            // An odd size that ends in the middle of a block.
            let odd = &data[..100_001];
            client.put(&temp, &format!("{dir}/odd"), odd).await?;
            ensure!(client.get(&format!("{dir}/odd"), 200_000).await? == odd);
            let refused = client.get(&format!("{dir}/odd"), 100_000).await;
            ensure!(matches!(refused, Err(Error::TooLarge { .. })));

            client.put(&temp, &format!("{dir}/empty"), b"").await?;
            ensure!(client.get(&format!("{dir}/empty"), 1).await?.is_empty());

            for name in ["file", "odd", "empty"] {
                client.remove(&format!("{dir}/{name}")).await?;
            }
            client.remove_dir(&dir).await?;
            ensure!(client.is_alive());
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn server_errors_keep_the_connection() -> Result<()> {
    for (index, server) in SERVERS.iter().enumerate() {
        let link = Link::new(21010 + index as u16, server).await?;
        let client = Client::connect(&link.config()?).await?;
        ensure!(client.get("missing", 1).await.unwrap_err().is_not_found());
        let put = client.put("no-dir/temp", "no-dir/file", b"data").await;
        ensure!(put.unwrap_err().is_not_found());
        ensure!(client.is_alive());
        client.size(".").await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn wrong_host_key_or_login_is_refused() -> Result<()> {
    for (index, server) in SERVERS.iter().enumerate() {
        let link = Link::new(21020 + index as u16, server).await?;

        let mut config = link.config()?;
        config.host_keys = vec![host_key("other_key.pub")?];
        let result = Client::connect(&config).await.err();
        ensure!(matches!(result, Some(Error::HostKey)), "{result:?}");

        config.host_keys.clear();
        let result = Client::connect(&config).await.err();
        ensure!(matches!(result, Some(Error::NoHostKey)), "{result:?}");

        let mut config = link.config()?;
        config.key_file = format!("{KEYS}/other_key").into();
        let result = Client::connect(&config).await.err();
        ensure!(matches!(result, Some(Error::Login)), "{result:?}");
    }
    Ok(())
}

/// Ports from `tests/docker/openssh/start.sh`.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn older_key_exchanges_work() -> Result<()> {
    for port in 2201..=2204 {
        let link = Link::new(19000 + port, &format!("sftp-openssh:{port}")).await?;
        let client = Client::connect(&link.config()?).await;
        client
            .with_context(|| format!("port {port}"))?
            .size(".")
            .await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn silent_server_fails_the_connection_attempt() -> Result<()> {
    let link = Link::new(21030, SERVERS[0]).await?;
    link.silence().await?;
    let start = Instant::now();
    let result = Client::connect(&link.config()?).await.err();
    ensure!(
        matches!(result, Some(Error::Timeout { op: "connect", .. })),
        "{result:?}"
    );
    ensure!(start.elapsed() < LIMIT + MARGIN, "{:?}", start.elapsed());
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn silence_during_a_transfer_is_an_error() -> Result<()> {
    for (index, server) in SERVERS.iter().enumerate() {
        let link = Link::new(21040 + index as u16, server).await?;
        let config = link.config()?;
        let client = Client::connect(&config).await?;
        // Slow enough that the server goes silent in the middle of a chunk.
        link.toxic("bandwidth", "upstream", r#"{"rate":1024}"#)
            .await?;

        let data = chunk(2);
        let silence = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            link.silence().await?;
            Ok::<_, anyhow::Error>(Instant::now())
        };
        let transfer = async {
            let result = client.put("silent-temp", "silent-file", &data).await;
            (result, Instant::now())
        };
        let (since, (result, failed)) = tokio::join!(silence, transfer);
        ensure!(
            matches!(result, Err(Error::Timeout { op: "write", .. })),
            "{result:?}"
        );
        let elapsed = failed.duration_since(since?);
        println!("{server}: failed {elapsed:?} after the server went silent");
        ensure!(elapsed < LIMIT + MARGIN, "{elapsed:?}");

        // The connection is given up at once instead of waiting again.
        ensure!(!client.is_alive());
        let start = Instant::now();
        ensure!(client.size(".").await.is_err());
        ensure!(start.elapsed() < Duration::from_millis(100));

        // A new connection works, and the incomplete file is not visible.
        link.restore().await?;
        let client = Client::connect(&config).await?;
        ensure!(client.size("silent-file").await.unwrap_err().is_not_found());
        let _ = client.remove("silent-temp").await;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn silence_during_a_read_is_an_error() -> Result<()> {
    let link = Link::new(21050, SERVERS[0]).await?;
    let config = link.config()?;
    let client = Client::connect(&config).await?;
    client.put("read-temp", "read-file", &chunk(3)).await?;
    link.toxic("bandwidth", "downstream", r#"{"rate":1024}"#)
        .await?;

    let silence = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        link.silence().await
    };
    let start = Instant::now();
    let (silenced, result) = tokio::join!(silence, client.get("read-file", CHUNK as u64));
    silenced?;
    ensure!(
        matches!(result, Err(Error::Timeout { op: "read", .. })),
        "{:?}",
        result.err()
    );
    ensure!(start.elapsed() < Duration::from_secs(1) + LIMIT + MARGIN);

    link.restore().await?;
    Client::connect(&config).await?.remove("read-file").await?;
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn closed_connection_is_reported_at_once() -> Result<()> {
    let link = Link::new(21060, SERVERS[0]).await?;
    let config = link.config()?;
    let client = Client::connect(&config).await?;
    link.cut().await?;
    let start = Instant::now();
    let result = client.size(".").await;
    ensure!(
        matches!(result, Err(Error::Disconnected { .. })),
        "{result:?}"
    );
    ensure!(Client::connect(&config).await.is_err());
    ensure!(start.elapsed() < MARGIN, "{:?}", start.elapsed());
    Ok(())
}

/// Slow is not dead: the transfer takes several times the request limit.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn slow_link_is_not_an_error() -> Result<()> {
    let link = Link::new(21070, SERVERS[0]).await?;
    let client = Client::connect(&link.config()?).await?;
    link.toxic("bandwidth", "upstream", r#"{"rate":400}"#)
        .await?;
    let start = Instant::now();
    client
        .put("slow-temp", "slow-file", &chunk(4))
        .await
        .context("slow transfer")?;
    println!("slow transfer took {:?}", start.elapsed());
    ensure!(start.elapsed() > LIMIT * 2);
    client.remove("slow-file").await?;
    Ok(())
}
