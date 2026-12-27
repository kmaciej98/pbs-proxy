// SPDX-License-Identifier: Apache-2.0

//! SFTP behaviour against real servers, with failures injected by Toxiproxy.
//!
//! These tests need the services from `compose.test.yaml`; `scripts/test.sh`
//! starts them. Each test uses its own Toxiproxy listener.

mod common;

use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use common::{KEYS, LIMIT, Link, SERVERS, host_key};
use pbs_proxy::password::Password;
use pbs_proxy::sftp::{Client, Config, Error};

const CHUNK: usize = 4 * 1024 * 1024;
/// Allowed overrun of a deadline on a busy machine.
const MARGIN: Duration = Duration::from_secs(1);

/// Writes a file the way the repository does.
async fn put(client: &Client, temp: &str, path: &str, data: &[u8]) -> Result<(), Error> {
    client.write(temp, data).await?;
    client.rename(temp, path).await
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

            put(&client, &temp, &path, &data).await?;
            ensure!(client.get(&path, CHUNK as u64).await? == data);
            ensure!(client.size(&temp).await.unwrap_err().is_not_found());

            // An odd size that ends in the middle of a block.
            let odd = &data[..100_001];
            put(&client, &temp, &format!("{dir}/odd"), odd).await?;
            ensure!(client.get(&format!("{dir}/odd"), 200_000).await? == odd);
            let refused = client.get(&format!("{dir}/odd"), 100_000).await;
            ensure!(matches!(refused, Err(Error::TooLarge { .. })));

            put(&client, &temp, &format!("{dir}/empty"), b"").await?;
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
        let put = put(&client, "no-dir/temp", "no-dir/file", b"data").await;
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
        config.key_file = Some(format!("{KEYS}/other_key").into());
        let result = Client::connect(&config).await.err();
        ensure!(matches!(result, Some(Error::Login { .. })), "{result:?}");
    }
    Ok(())
}

/// Ports from `tests/docker/openssh/start.sh`, users from `scripts/test.sh`.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn logs_in_with_key_password_or_both() -> Result<()> {
    // What the server wants, and whether a key, a password and both are enough.
    let servers = [
        ("key", "sftp-openssh:22", "proxytest", [true, false, true]),
        (
            "password",
            "sftp-openssh:2211",
            "proxytest",
            [false, true, true],
        ),
        (
            "key, then password",
            "sftp-openssh:2212",
            "proxytest",
            [false, false, true],
        ),
        (
            "password, then key",
            "sftp-openssh:2213",
            "proxytest",
            [false, false, true],
        ),
        (
            "dialog",
            "sftp-openssh:2214",
            "proxytest",
            [false, true, true],
        ),
        (
            "key, then dialog",
            "sftp-openssh:2215",
            "proxytest",
            [false, false, true],
        ),
        (
            "SFTPGo, password",
            "sftp-sftpgo:2022",
            "password",
            [false, true, true],
        ),
        (
            "SFTPGo, both",
            "sftp-sftpgo:2022",
            "both",
            [false, false, true],
        ),
    ];
    for (index, (name, server, user, expected)) in servers.into_iter().enumerate() {
        let accepts_password = expected[1];
        let link = Link::new(21040 + index as u16, server).await?;
        for (key, password, expected) in [
            (true, None, expected[0]),
            (false, Some("sftp password 100%"), expected[1]),
            (true, Some("sftp password 100%"), expected[2]),
            (false, Some("wrong"), false),
        ] {
            let mut config = link.config()?;
            config.user = user.into();
            config.password = password.map(Password::from);
            if !key {
                config.key_file = None;
            }
            let case = format!("{name}: key {key}, password {password:?}");
            match Client::connect(&config).await {
                Ok(client) if expected => {
                    client.size(".").await?;
                }
                Ok(_) => bail!("{case}: must fail"),
                Err(Error::Login { reason }) if !expected => {
                    println!("{case}: {reason}");
                    if password == Some("wrong") && accepts_password {
                        ensure!(reason.starts_with("password not accepted"), "{case}");
                    }
                }
                Err(err) => return Err(err).context(case),
            }
        }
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
            let result = put(&client, "silent-temp", "silent-file", &data).await;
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
    put(&client, "read-temp", "read-file", &chunk(3)).await?;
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

/// Slow is not dead, even if a full pipeline takes longer than the request limit.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn slow_link_is_not_an_error() -> Result<()> {
    let link = Link::new(21070, SERVERS[0]).await?;
    let client = Client::connect(&link.config()?).await?;
    link.toxic("bandwidth", "upstream", r#"{"rate":80}"#)
        .await?;
    link.toxic("bandwidth", "downstream", r#"{"rate":80}"#)
        .await?;
    let data = &chunk(4)[..1536 * 1024];
    let start = Instant::now();
    put(&client, "slow-temp", "slow-file", data)
        .await
        .context("slow write")?;
    println!("slow write took {:?}", start.elapsed());
    ensure!(start.elapsed() > LIMIT * 4);
    let start = Instant::now();
    let read = client.get("slow-file", CHUNK as u64).await;
    ensure!(read.context("slow read")? == data);
    println!("slow read took {:?}", start.elapsed());
    ensure!(start.elapsed() > LIMIT * 4);
    client.remove("slow-file").await?;
    Ok(())
}
