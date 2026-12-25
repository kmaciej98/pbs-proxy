//! Stage 0 experiment: checks what an SFTP server supports and how the client
//! behaves when the server goes silent.
//!
//! Configured with `SFTP_HOST`, `SFTP_PORT`, `SFTP_USER`, `SFTP_KEY` (private
//! key file), `SFTP_HOST_KEY` (host public key file) and `SFTP_DIR` (existing,
//! empty test directory). `SFTP_BLOCKS` sets the number of 4 MiB blocks.

use std::env::var;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use pbs_proxy::sftp::{Client, Config};
use russh::keys::PublicKey;

const BLOCK: usize = 4 * 1024 * 1024;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("info,pbs_proxy=debug")
        .init();

    let config = Config {
        host: var("SFTP_HOST").context("SFTP_HOST")?,
        port: var("SFTP_PORT").unwrap_or("22".into()).parse()?,
        user: var("SFTP_USER").context("SFTP_USER")?,
        key_file: var("SFTP_KEY").context("SFTP_KEY")?.into(),
        host_keys: vec![PublicKey::read_openssh_file(Path::new(
            &var("SFTP_HOST_KEY").context("SFTP_HOST_KEY")?,
        ))?],
        connect_timeout: Duration::from_secs(10),
        request_timeout: Duration::from_secs(30),
        plain: false,
    };
    let dir = var("SFTP_DIR").unwrap_or(".".into());
    let blocks: usize = var("SFTP_BLOCKS").unwrap_or("8".into()).parse()?;

    let start = Instant::now();
    let client = Client::connect(&config).await?;
    println!(
        "connected in {:?}, {:?}",
        start.elapsed(),
        client.features()
    );
    println!("space: {:?}", client.space(&dir).await?);

    let (temp, path) = (format!("{dir}/probe.tmp"), format!("{dir}/probe.bin"));
    let mut data = vec![0u8; BLOCK];
    for index in 0..blocks {
        data[..8].copy_from_slice(&(index as u64).to_le_bytes());
        let start = Instant::now();
        if let Err(err) = client.put(&temp, &path, &data).await {
            println!("block {index} failed after {:?}: {err}", start.elapsed());
            return Err(err.into());
        }
        println!("block {index} written in {:?}", start.elapsed());
    }

    let start = Instant::now();
    let read = client.get(&path, BLOCK as u64).await?;
    println!("last block read in {:?}", start.elapsed());
    client.remove(&path).await?;
    // Without posix-rename an existing file is kept, so compare the rest only.
    ensure!(
        read.len() == BLOCK && read[8..] == data[8..],
        "data differs"
    );
    println!("OK");
    Ok(())
}
