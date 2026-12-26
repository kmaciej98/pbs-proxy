//! The repository on real SFTP servers: what survives an interruption, and when
//! writing is refused. Needs `compose.test.yaml`, see `scripts/test.sh`.

mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use common::{LIMIT, Link, SERVERS};
use pbs_proxy::format::{Digest, Manifest, encode_blob, sha256};
use pbs_proxy::index::{Entry, Index, Marker, State};
use pbs_proxy::pool::Pool;
use pbs_proxy::repo::{Change, Repo, Status, Upload};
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
        protected: false,
        has_log: false,
    }
}

async fn publish(repo: &Repo, upload: &Upload, time: i64) -> Result<()> {
    repo.store_file(upload, "index.json.blob", b"{}").await?;
    repo.publish(upload, entry(time)).await
}

async fn count(index: &Index) -> Result<usize> {
    Ok(index.snapshots(None, None).await?.len())
}

/// Starts a backup that is newer than all others.
async fn begin(repo: &Repo) -> Result<Upload> {
    Ok(repo.begin(&entry(100).snapshot).await?.0)
}

/// Publishes a backup with a real manifest and returns its directory.
async fn publish_complete(setup: &Setup, repo: &Repo, time: i64) -> Result<String> {
    let upload = begin(repo).await?;
    repo.store_file(&upload, "disk.img.fidx", b"index").await?;
    let manifest = encode_blob(MANIFEST);
    repo.store_file(&upload, "index.json.blob", &manifest)
        .await?;
    repo.publish(&upload, entry(time)).await?;
    Ok(format!("{}/{}", setup.path, entry(time).snapshot))
}

/// Notes as recorded in the index.
async fn notes(index: &Index, time: i64) -> Result<String> {
    let entry = index.snapshot(&entry(time).snapshot).await?;
    let manifest: Manifest = serde_json::from_slice(&entry.expect("listed").manifest)?;
    let notes = manifest.unprotected.get("notes");
    Ok(notes
        .and_then(|notes| notes.as_str())
        .unwrap_or_default()
        .into())
}

async fn names(client: &Client, dir: &str) -> Result<Vec<String>> {
    let entries = client.list(dir).await?;
    let mut names: Vec<_> = entries.into_iter().map(|entry| entry.name).collect();
    names.sort();
    Ok(names)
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
            let upload = begin(&repo).await?;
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
        let _upload = begin(&repo).await?;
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
        let first = begin(&repo).await?;
        repo.store_file(&first, "disk.img.fidx", b"data").await?;
        // Another backup must not clean up behind the first one.
        let second = begin(&repo).await?;
        ensure!(client.list(&tmp).await?.len() == 2);
        publish(&repo, &first, 1).await?;
        repo.discard(&second).await;
        ensure!(client.list(&tmp).await?.is_empty());

        // As if the proxy had been killed.
        let third = begin(&repo).await?;
        repo.store_file(&third, "disk.img.fidx", b"data").await?;
    }
    let (repo, index) = setup.open(setup.data.path())?;
    let upload = begin(&repo).await?;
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
    let upload = begin(&repo).await?;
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

    let _upload = begin(&repo).await?;
    let times: Vec<i64> = index
        .snapshots(None, None)
        .await?
        .iter()
        .map(|entry| entry.snapshot.time)
        .collect();
    ensure!(times == [1, 3], "{times:?}");
    ensure!(index.unsettled().await?.is_empty());
    let partial = client.list(&format!("{group}/1970-01-01T00:00:04Z")).await;
    ensure!(partial.is_err_and(|err| err.is_not_found()));
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn finished_backups_can_be_changed() -> Result<()> {
    for (number, variant) in (0..).zip(VARIANTS) {
        let setup = Setup::new(22080 + number, variant).await?;
        let client = setup.client().await?;
        let snapshot = [entry(1).snapshot];
        let dir = {
            let (repo, index) = setup.open(setup.data.path())?;
            let dir = publish_complete(&setup, &repo, 1).await?;
            publish_complete(&setup, &repo, 2).await?;
            for text in ["first", "second\nline"] {
                repo.change(&snapshot, &Change::Notes(text.into())).await?;
                ensure!(notes(&index, 1).await? == text);
            }
            for _ in 0..2 {
                repo.change(&snapshot, &Change::Protect(true)).await?;
            }
            repo.change(&snapshot, &Change::Log(b"log".to_vec()))
                .await?;
            let again = repo.change(&snapshot, &Change::Log(b"x".to_vec())).await;
            ensure!(error(again).contains("already has a log"));
            let message = error(repo.change(&snapshot, &Change::Delete).await);
            ensure!(message.contains("is protected"), "{message}");
            dir
        };
        let expected = [
            ".protected",
            "client.log.blob",
            "disk.img.fidx",
            "index.json.blob",
        ];
        ensure!(names(&client, &dir).await? == expected);
        ensure!(client.get(&format!("{dir}/client.log.blob"), 100).await? == b"log");
        let raw = client.get(&format!("{dir}/index.json.blob"), 1000).await?;
        let (manifest, _) = Manifest::parse(&raw)?;
        ensure!(manifest.unprotected["notes"] == "second\nline");
        ensure!(manifest.files.len() == 1);

        // After a restart.
        let (repo, index) = setup.open(setup.data.path())?;
        let known = index.snapshot(&snapshot[0]).await?.expect("listed");
        ensure!(known.protected && known.has_log);
        ensure!(known.manifest_size == raw.len() as u64);
        for _ in 0..2 {
            repo.change(&snapshot, &Change::Protect(false)).await?;
        }
        repo.change(&snapshot, &Change::Delete).await?;
        ensure!(client.list(&dir).await.is_err_and(|err| err.is_not_found()));
        ensure!(count(&index).await? == 1);
        ensure!(notes(&index, 2).await?.is_empty());
        let message = error(repo.change(&snapshot, &Change::Delete).await);
        ensure!(message.contains("no such backup"), "{message}");
        drop(begin(&repo).await?);
    }
    Ok(())
}

/// The proxy died or lost the server in the middle of a change.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn interrupted_changes_are_resolved() -> Result<()> {
    for (number, variant) in (0..).zip(VARIANTS) {
        interrupted_changes(Setup::new(22090 + number, variant).await?).await?;
    }
    Ok(())
}

async fn interrupted_changes(setup: Setup) -> Result<()> {
    let client = setup.client().await?;
    let (repo, index) = setup.open(setup.data.path())?;
    let mut dirs = vec![String::new()];
    for time in 1..=7 {
        dirs.push(publish_complete(&setup, &repo, time).await?);
    }
    let set_state = |time, state| index.set_state(entry(time).snapshot, state);
    let manifest = |time: usize| format!("{}/index.json.blob", dirs[time]);

    // 1: replacing the manifest on a server that cannot do that atomically.
    let new = pbs_proxy::format::replace_notes(&encode_blob(MANIFEST), "new")?;
    client.remove(&manifest(1)).await?;
    client.write(&format!("{}.new", manifest(1)), &new).await?;
    set_state(1, State::Changing).await?;
    // 2: deleting had begun. 3: it had not.
    client.remove(&manifest(2)).await?;
    set_state(2, State::Deleting).await?;
    set_state(3, State::Deleting).await?;
    // 4: something else is wrong, which is no reason to remove the rest.
    client.remove(&manifest(4)).await?;
    set_state(4, State::Changing).await?;
    // 5: protected on the server, but the index missed that.
    client
        .write(&format!("{}/.protected", dirs[5]), b"")
        .await?;
    // 6: the same without a manifest.
    client
        .write(&format!("{}/.protected", dirs[6]), b"")
        .await?;
    client.remove(&manifest(6)).await?;
    // 7: deleting cannot be completed, which must not block anything else.
    client.remove(&manifest(7)).await?;
    client.create_dir(&format!("{}/other", dirs[7])).await?;
    client
        .write(&format!("{}/other/file", dirs[7]), b"")
        .await?;
    set_state(7, State::Deleting).await?;

    drop(begin(&repo).await?);
    ensure!(repo.status() == Status::Online);
    let unsettled = index.unsettled().await?;
    ensure!(unsettled.len() == 1 && unsettled[0].0.snapshot == entry(7).snapshot);
    ensure!(notes(&index, 1).await? == "new");
    ensure!(names(&client, &dirs[1]).await? == ["disk.img.fidx", "index.json.blob"]);
    ensure!(client.list(&dirs[2]).await.is_err());
    ensure!(names(&client, &dirs[3]).await?.len() == 2);
    ensure!(names(&client, &dirs[4]).await? == ["disk.img.fidx"]);
    ensure!(count(&index).await? == 6);
    let message = error(repo.change(&[entry(6).snapshot], &Change::Delete).await);
    ensure!(message.contains("is protected"), "{message}");
    ensure!(names(&client, &dirs[6]).await? == [".protected", "disk.img.fidx"]);
    let snapshots = [3, 5].map(|time| entry(time).snapshot);
    let message = error(repo.change(&snapshots, &Change::Delete).await);
    ensure!(message.contains("is protected"), "{message}");
    ensure!(client.list(&dirs[3]).await.is_err());
    ensure!(names(&client, &dirs[5]).await?.len() == 3);
    let known = index.snapshot(&snapshots[1]).await?.expect("listed");
    ensure!(known.protected);

    // Silence: an error in time, and the backup stays on the list until it is
    // known what happened.
    setup.link.silence().await?;
    let start = Instant::now();
    let snapshot = [entry(1).snapshot];
    ensure!(repo.change(&snapshot, &Change::Delete).await.is_err());
    println!("deleting failed after {:?}", start.elapsed());
    ensure!(start.elapsed() < LIMIT * 3);
    ensure!(index.snapshot(&snapshot[0]).await?.is_some());
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn only_one_installation_may_write() -> Result<()> {
    let setup = Setup::new(22040, VARIANTS[0]).await?;
    let (repo, _) = setup.open(setup.data.path())?;
    drop(begin(&repo).await?);

    // The lock file was created but the connection broke before its content.
    let lock = format!("{}/.proxy/lock", setup.path);
    setup.client().await?.write(&lock, b"").await?;
    let (repo, _) = setup.open(setup.data.path())?;
    drop(begin(&repo).await?);

    // Another installation, or this one after losing its data directory.
    let other = TempDir::new()?;
    let message = error(begin(&setup.open(other.path())?.0).await);
    ensure!(message.contains("local index knows nothing"), "{message}");

    setup.client().await?.write(&lock, b"someone else").await?;
    let message = error(begin(&repo).await);
    ensure!(message.contains("another installation"), "{message}");
    ensure!(matches!(repo.status(), Status::Blocked(_)));
    // The same after a restart.
    let message = error(begin(&setup.open(setup.data.path())?.0).await);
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
        drop(begin(&repo).await?);
        let old = client.get(&marker, 4096).await?;
        drop(begin(&repo).await?);
        let new = client.get(&marker, 4096).await?;

        client.write(&marker, &old).await?;
        let message = error(begin(&repo).await);
        ensure!(message.contains("do not match"), "{message}");

        // The interruption of `change_epoch` that only plain SFTP allows.
        client.remove(&marker).await?;
        client.write(&format!("{marker}.new"), &new).await?;
        drop(begin(&repo).await?);

        // An epoch that arrived although the reply was lost, in the middle of
        // a backup.
        let upload = begin(&repo).await?;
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
        drop(begin(&repo).await?);

        client.remove(&marker).await?;
        let _ = client.remove(&format!("{marker}.new")).await;
        let message = error(begin(&repo).await);
        ensure!(message.contains("repo.json is missing"), "{message}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn one_lost_connection_is_no_failure() -> Result<()> {
    let setup = Setup::new(22060, VARIANTS[0]).await?;
    let (repo, _) = setup.open(setup.data.path())?;
    let _upload = begin(&repo).await?;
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
    let upload = begin(&repo).await?;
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

    ensure!(begin(&repo).await.is_err());
    // From now on the outage is known.
    let start = Instant::now();
    ensure!(begin(&repo).await.is_err());
    ensure!(start.elapsed() < Duration::from_millis(100));
    Ok(())
}
