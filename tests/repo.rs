//! The repository on real SFTP servers: what survives an interruption, and when
//! writing is refused. Needs `compose.test.yaml`, see `scripts/test.sh`.

mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use common::{LIMIT, Link, SERVERS};
use pbs_proxy::format::{Digest, sha256};
use pbs_proxy::index::{Entry, Index, Marker};
use pbs_proxy::pool::Pool;
use pbs_proxy::repo::{Repo, Status, Upload};
use pbs_proxy::sftp::{Client, Config};
use pbs_proxy::snapshot::{Group, Snapshot};
use tempfile::TempDir;

/// Servers and whether to use plain SFTP v3. With that, OpenSSH refuses to
/// rename over an existing file and SFTPGo replaces it.
const VARIANTS: [(&str, bool); 3] = [(SERVERS[0], false), (SERVERS[0], true), (SERVERS[1], true)];

struct Setup {
    link: Link,
    config: Config,
    path: String,
    data: TempDir,
}

impl Setup {
    /// A new repository path on one of the servers.
    async fn new(port: u16, (server, plain): (&str, bool)) -> Result<Self> {
        let link = Link::new(port, server).await?;
        let config = Config {
            plain,
            ..link.config()?
        };
        Ok(Self {
            config,
            link,
            path: format!("repo-{port}/nested"),
            data: TempDir::new()?,
        })
    }

    /// Starts the repository as after a restart, with the index in `data`.
    fn open(&self, data: &Path) -> Result<(Repo, Index)> {
        let index = Index::open(&data.join("index.db"))?;
        let pool = Pool::new(self.config.clone(), 4);
        Ok((Repo::new(pool, &self.path, index.clone()), index))
    }

    /// Direct access, around the proxy.
    async fn client(&self) -> Result<Client> {
        Ok(Client::connect(&self.config).await?)
    }
}

/// An uncompressed, unencrypted chunk.
fn chunk(content: &[u8]) -> (Digest, Vec<u8>) {
    let magic = [66, 171, 56, 7, 190, 131, 112, 161];
    let crc = crc32fast::hash(content).to_le_bytes();
    (sha256(content), [&magic[..], &crc, content].concat())
}

fn chunk_path(setup: &Setup, digest: &Digest) -> String {
    let name = hex::encode(digest);
    format!("{}/.chunks/{}/{name}", setup.path, &name[..4])
}

const MANIFEST: &[u8] = br#"{"backup-type": "vm", "backup-id": "100", "backup-time": 1,
    "files": [{"filename": "disk.img.fidx", "size": 1, "csum": ""}]}"#;

fn entry(time: i64) -> Entry {
    Entry {
        snapshot: Snapshot {
            group: Group::new("vm", "100").unwrap(),
            time,
        },
        owner: "backup@pbs".into(),
        manifest: MANIFEST.to_vec(),
        manifest_size: 2,
    }
}

async fn publish(repo: &Repo, upload: &Upload, time: i64) -> Result<()> {
    repo.store_file(upload, "index.json.blob", b"{}").await?;
    repo.publish(upload, entry(time)).await
}

async fn count(index: &Index) -> Result<usize> {
    Ok(index.snapshots(None, None).await?.len())
}

fn error<T>(result: Result<T>) -> String {
    format!("{:#}", result.err().expect("should fail"))
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn keeps_backups_across_restarts() -> Result<()> {
    for (number, variant) in (0..).zip(VARIANTS) {
        let setup = Setup::new(22000 + number, variant).await?;
        let (digest, data) = chunk(b"some data");
        for time in 1..=2 {
            let (repo, index) = setup.open(setup.data.path())?;
            let upload = repo.begin().await?;
            repo.store_chunk(&digest, &data).await?;
            ensure!(index.has_chunk(digest).await?);
            publish(&repo, &upload, time).await?;
            ensure!(count(&index).await? == time as usize);
            ensure!(repo.load_chunk(&digest).await? == data);
            let snapshot = entry(time).snapshot;
            let file = repo.load_file(&snapshot, "index.json.blob", 10).await?;
            ensure!(file == b"{}");
        }
        let client = setup.client().await?;
        let owner = format!("{}/vm/100/owner", setup.path);
        ensure!(client.get(&owner, 100).await? == b"backup@pbs\n");
        let left = client.list(&format!("{}/.proxy/tmp", setup.path)).await?;
        ensure!(left.is_empty(), "{left:?}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn existing_chunks_are_kept_only_if_intact() -> Result<()> {
    for (number, variant) in (0..).zip(VARIANTS) {
        let setup = Setup::new(22010 + number, variant).await?;
        let (repo, index) = setup.open(setup.data.path())?;
        let _upload = repo.begin().await?;
        let (digest, data) = chunk(b"some data");
        repo.store_chunk(&digest, &data).await?;

        // Damaged behind our back, e.g. by a server that lost power.
        let path = chunk_path(&setup, &digest);
        let client = setup.client().await?;
        client.write(&path, &vec![0; data.len()]).await?;
        let message = error(repo.load_chunk(&digest).await);
        ensure!(message.contains("is damaged"), "{message}");
        repo.store_chunk(&digest, &data).await?;
        ensure!(repo.load_chunk(&digest).await? == data);

        // The same chunk in another encoding: which one stays depends on the
        // server, and either will do.
        let (_, longer) = chunk(b"another encoding of it");
        repo.store_chunk(&digest, &longer).await?;
        let stored = repo.load_chunk(&digest).await?;
        ensure!(stored == data || stored == longer);
        ensure!(index.has_chunk(digest).await?);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn unfinished_backups_are_removed() -> Result<()> {
    let setup = Setup::new(22020, VARIANTS[0]).await?;
    let tmp = format!("{}/.proxy/tmp", setup.path);
    let client = setup.client().await?;
    {
        let (repo, _) = setup.open(setup.data.path())?;
        let first = repo.begin().await?;
        repo.store_file(&first, "disk.img.fidx", b"data").await?;
        // Another backup must not clean up behind the first one.
        let second = repo.begin().await?;
        ensure!(client.list(&tmp).await?.len() == 2);
        publish(&repo, &first, 1).await?;
        repo.discard(&second).await;
        ensure!(client.list(&tmp).await?.is_empty());

        // As if the proxy had been killed.
        let third = repo.begin().await?;
        repo.store_file(&third, "disk.img.fidx", b"data").await?;
    }
    let (repo, index) = setup.open(setup.data.path())?;
    let upload = repo.begin().await?;
    ensure!(client.list(&tmp).await?.len() == 1);
    ensure!(count(&index).await? == 1);
    drop(upload);
    Ok(())
}

/// `publish` is interrupted before or after the server moved the directory.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn interrupted_finish_is_resolved() -> Result<()> {
    let setup = Setup::new(22030, VARIANTS[0]).await?;
    let (repo, index) = setup.open(setup.data.path())?;
    let upload = repo.begin().await?;
    publish(&repo, &upload, 1).await?;
    drop(upload);

    for time in 2..=4 {
        index.announce_snapshot(entry(time)).await?;
    }
    let group = format!("{}/vm/100", setup.path);
    let client = setup.client().await?;
    // One was moved completely, another one only in part.
    for (time, names) in [
        (3, &["index.json.blob", "disk.img.fidx"][..]),
        (4, &["index.json.blob"][..]),
    ] {
        let moved = format!("{group}/1970-01-01T00:00:0{time}Z");
        client.create_dir(&moved).await?;
        for name in names {
            client.write(&format!("{moved}/{name}"), b"{}").await?;
        }
    }
    ensure!(count(&index).await? == 1);

    let _upload = repo.begin().await?;
    let times: Vec<i64> = index
        .snapshots(None, None)
        .await?
        .iter()
        .map(|entry| entry.snapshot.time)
        .collect();
    ensure!(times == [1, 3], "{times:?}");
    ensure!(index.announced().await?.is_empty());
    let partial = client.list(&format!("{group}/1970-01-01T00:00:04Z")).await;
    ensure!(partial.is_err_and(|err| err.is_not_found()));
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn only_one_installation_may_write() -> Result<()> {
    let setup = Setup::new(22040, VARIANTS[0]).await?;
    let (repo, _) = setup.open(setup.data.path())?;
    drop(repo.begin().await?);

    // The lock file was created but the connection broke before its content.
    let lock = format!("{}/.proxy/lock", setup.path);
    setup.client().await?.write(&lock, b"").await?;
    let (repo, _) = setup.open(setup.data.path())?;
    drop(repo.begin().await?);

    // Another installation, or this one after losing its data directory.
    let other = TempDir::new()?;
    let message = error(setup.open(other.path())?.0.begin().await);
    ensure!(message.contains("local index knows nothing"), "{message}");

    setup.client().await?.write(&lock, b"someone else").await?;
    let message = error(repo.begin().await);
    ensure!(message.contains("another installation"), "{message}");
    ensure!(matches!(repo.status(), Status::Blocked(_)));
    // The same after a restart.
    let message = error(setup.open(setup.data.path())?.0.begin().await);
    ensure!(message.contains("another installation"), "{message}");
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn older_copies_are_detected() -> Result<()> {
    for (number, variant) in (0..).zip(VARIANTS) {
        let setup = Setup::new(22050 + number, variant).await?;
        let marker = format!("{}/.proxy/repo.json", setup.path);
        let client = setup.client().await?;
        let (repo, index) = setup.open(setup.data.path())?;
        drop(repo.begin().await?);
        let old = client.get(&marker, 4096).await?;
        drop(repo.begin().await?);
        let new = client.get(&marker, 4096).await?;

        client.write(&marker, &old).await?;
        let message = error(repo.begin().await);
        ensure!(message.contains("do not match"), "{message}");

        // The interruption of `change_epoch` that only plain SFTP allows.
        client.remove(&marker).await?;
        client.write(&format!("{marker}.new"), &new).await?;
        drop(repo.begin().await?);

        // An epoch that arrived although the reply was lost, in the middle of
        // a backup.
        let upload = repo.begin().await?;
        let known = index.marker().await?.expect("marker");
        let mut remote: serde_json::Value =
            serde_json::from_slice(&client.get(&marker, 4096).await?)?;
        remote["epoch"] = "lost".into();
        client.write(&marker, &serde_json::to_vec(&remote)?).await?;
        index
            .set_marker(Marker {
                pending: "lost".into(),
                ..known
            })
            .await?;
        publish(&repo, &upload, 1).await?;
        drop(upload);
        drop(repo.begin().await?);

        client.remove(&marker).await?;
        let _ = client.remove(&format!("{marker}.new")).await;
        let message = error(repo.begin().await);
        ensure!(message.contains("repo.json is missing"), "{message}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn one_lost_connection_is_no_failure() -> Result<()> {
    let setup = Setup::new(22060, VARIANTS[0]).await?;
    let (repo, _) = setup.open(setup.data.path())?;
    let _upload = repo.begin().await?;
    let (digest, data) = chunk(&vec![7; 4 * 1024 * 1024]);
    setup
        .link
        .toxic("bandwidth", "upstream", r#"{"rate":2048}"#)
        .await?;
    let interruption = async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        setup.link.cut().await?;
        setup.link.resume().await
    };
    let (interrupted, stored) = tokio::join!(interruption, repo.store_chunk(&digest, &data));
    interrupted?;
    stored?;
    ensure!(repo.load_chunk(&digest).await? == data);
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn silence_ends_every_operation() -> Result<()> {
    let setup = Setup::new(22070, VARIANTS[0]).await?;
    let (repo, index) = setup.open(setup.data.path())?;
    let upload = repo.begin().await?;
    let (digest, data) = chunk(b"some data");
    setup.link.silence().await?;

    // More operations than connections, so some have to wait for one.
    let start = Instant::now();
    let results = futures_util::future::join_all((0..6).map(|_| repo.store_chunk(&digest, &data)));
    ensure!(results.await.iter().all(Result::is_err));
    println!("chunks failed after {:?}", start.elapsed());
    ensure!(start.elapsed() < LIMIT * 3);
    ensure!(!index.has_chunk(digest).await?);
    ensure!(publish(&repo, &upload, 1).await.is_err());
    ensure!(count(&index).await? == 0);
    drop(upload);

    ensure!(repo.begin().await.is_err());
    // From now on the outage is known.
    let start = Instant::now();
    ensure!(repo.begin().await.is_err());
    ensure!(start.elapsed() < Duration::from_millis(100));
    Ok(())
}
