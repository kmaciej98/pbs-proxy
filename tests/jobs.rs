// SPDX-License-Identifier: Apache-2.0

//! `check`, `reindex` and `gc` on real SFTP servers. Above all, `gc` must never
//! delete anything that is needed. Needs `compose.test.yaml`, see
//! `scripts/test.sh`.

mod common;

use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use common::{LIMIT, Link, SERVERS, Setup, VARIANTS, chunk, chunk_path, error, names};
use futures_util::future::join_all;
use jiff::{ToSpan, ZonedDateTime};
use pbs_proxy::format::{Digest, DynamicIndex, encode_blob, sha256};
use pbs_proxy::index::{Entry, Index};
use pbs_proxy::repo::{Change, Message, Repo, Status, Task};
use pbs_proxy::schedule::Schedule;
use pbs_proxy::sftp::{Client, Config};
use pbs_proxy::snapshot::{Group, Snapshot};
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::mpsc;
use tokio::time::timeout;

const CHECK: Task = Task::Check { read_data: false };
const READ: Task = Task::Check { read_data: true };
const REINDEX: Task = Task::Reindex { take_over: false };
const TAKE_OVER: Task = Task::Reindex { take_over: true };
const GC: Task = Task::Gc {
    delete: true,
    min_age: Duration::ZERO,
};
const INDEX_NAME: &str = "root.pxar.didx";

/// What a job said, in parts.
#[derive(Debug, Default)]
struct Report {
    info: String,
    problems: String,
    done: bool,
}

async fn run(repo: &Repo, task: Task) -> Report {
    let (sender, mut messages) = mpsc::unbounded_channel();
    repo.run(task, "someone@pbs", sender).await;
    let mut report = Report::default();
    while let Some(message) = messages.recv().await {
        match message {
            Message::Info(text) => report.info += &format!("{text}\n"),
            Message::Problem(text) => report.problems += &format!("{text}\n"),
            Message::Progress(_) => {}
            Message::Done => report.done = true,
        }
    }
    println!("{task:?}: {report:?}");
    report
}

/// Runs a job that must find nothing wrong and returns what it said.
async fn run_well(repo: &Repo, task: Task) -> Result<String> {
    let report = run(repo, task).await;
    ensure!(report.done && report.problems.is_empty(), "{report:?}");
    Ok(report.info)
}

fn snapshot(id: &str, time: i64) -> Snapshot {
    Snapshot {
        group: Group::new("ct", id).unwrap(),
        time,
    }
}

fn digest(content: &str) -> Digest {
    sha256(content.as_bytes())
}

/// Stores a backup with these chunks, the way the backup session does.
async fn backup(repo: &Repo, index: &Index, id: &str, time: i64, chunks: &[&str]) -> Result<()> {
    let snapshot = snapshot(id, time);
    let (upload, _) = repo.begin(&snapshot).await?;
    let mut file = DynamicIndex::default();
    let mut end = 0;
    for content in chunks {
        let (digest, data) = chunk(content.as_bytes());
        if !index.has_chunk(digest).await? {
            repo.store_chunk(&digest, &data).await?;
        }
        end += content.len() as u64;
        file.push(end, &digest)?;
    }
    let (raw, checksum) = file.finish([0; 16], 0);
    let config = encode_blob(b"configuration");
    let manifest = json!({
        "backup-type": "ct", "backup-id": id, "backup-time": time,
        "files": [
            {"filename": INDEX_NAME, "size": end, "csum": hex::encode(checksum)},
            {"filename": "pct.conf.blob", "size": config.len(),
             "csum": hex::encode(sha256(&config))},
        ],
    });
    let manifest = serde_json::to_vec(&manifest)?;
    let blob = encode_blob(&manifest);
    repo.store_file(&upload, INDEX_NAME, &raw).await?;
    repo.store_file(&upload, "pct.conf.blob", &config).await?;
    repo.store_file(&upload, "index.json.blob", &blob).await?;
    let entry = Entry {
        snapshot,
        owner: "backup@pbs".into(),
        manifest,
        manifest_size: blob.len() as u64,
        protected: false,
        has_log: false,
    };
    repo.publish(&upload, entry).await
}

/// Whether the server and the index have a chunk. They must agree.
async fn has(setup: &Setup, index: &Index, content: &str) -> Result<bool> {
    let client = setup.client().await?;
    let digest = digest(content);
    let stored = client.size(&chunk_path(setup, &digest)).await.is_ok();
    ensure!(index.has_chunk(digest).await? == stored, "{content}");
    Ok(stored)
}

/// The same for many chunks. Returns how many there are.
async fn count(setup: &Setup, index: &Index, contents: &[&str]) -> Result<usize> {
    let client = setup.client().await?;
    let mut count = 0;
    for contents in contents.chunks(50) {
        let paths = contents
            .iter()
            .map(|content| chunk_path(setup, &digest(content)));
        let paths: Vec<_> = paths.collect();
        let sizes = join_all(paths.iter().map(|path| client.size(path))).await;
        for (content, size) in contents.iter().zip(sizes) {
            ensure!(
                index.has_chunk(digest(content)).await? == size.is_ok(),
                "{content}"
            );
            count += usize::from(size.is_ok());
        }
    }
    Ok(count)
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn gc_deletes_only_what_is_not_needed() -> Result<()> {
    for (number, variant) in (0..).zip(VARIANTS) {
        let setup = Setup::new(22200 + number, variant).await?;
        let (repo, index) = setup.open(setup.data.path())?;
        run_well(&repo, GC).await?;
        backup(&repo, &index, "100", 1, &["a", "b"]).await?;
        backup(&repo, &index, "100", 2, &["b", "c"]).await?;
        backup(&repo, &index, "200", 1, &["d", "a"]).await?;
        // A backup that failed.
        let (upload, _) = repo.begin(&snapshot("100", 3)).await?;
        let (orphan, data) = chunk(b"orphan");
        repo.store_chunk(&orphan, &data).await?;
        let report = run(&repo, GC).await;
        ensure!(report.problems.contains("is running"), "{report:?}");
        repo.discard(&upload).await;
        drop(upload);
        // Something from someone else.
        let client = setup.client().await?;
        let other = format!("{}.bad", chunk_path(&setup, &orphan));
        client.write(&other, b"x").await?;

        let dry_run = Task::Gc {
            delete: false,
            min_age: Duration::ZERO,
        };
        let info = run_well(&repo, dry_run).await?;
        ensure!(info.contains("1 chunks (0.0 MiB) are not needed"), "{info}");
        ensure!(has(&setup, &index, "orphan").await?);
        let careful = Task::Gc {
            delete: true,
            min_age: Duration::from_secs(3600),
        };
        let info = run_well(&repo, careful).await?;
        ensure!(info.contains("1 chunks (0.0 MiB) are not needed but too new"));
        ensure!(has(&setup, &index, "orphan").await?);

        let used = index.used();
        let marker = index.marker().await?;
        let info = run_well(&repo, GC).await?;
        ensure!(info.contains("4 chunks (0.0 MiB) are needed"), "{info}");
        ensure!(info.contains("1 chunks (0.0 MiB) were deleted"), "{info}");
        ensure!(!has(&setup, &index, "orphan").await?);
        ensure!(index.used() == used - data.len() as u64);
        ensure!(index.marker().await? != marker, "older indexes stay valid");
        ensure!(client.size(&other).await? == 1);
        for content in ["a", "b", "c", "d"] {
            ensure!(has(&setup, &index, content).await?, "{content}");
        }

        // Scenario 7.
        repo.change(&[snapshot("100", 1)], &Change::Delete).await?;
        run_well(&repo, GC).await?;
        for content in ["a", "b", "c", "d"] {
            ensure!(has(&setup, &index, content).await?, "{content}");
        }
        repo.change(&[snapshot("200", 1)], &Change::Delete).await?;
        run_well(&repo, GC).await?;
        for (content, needed) in [("a", false), ("b", true), ("c", true), ("d", false)] {
            ensure!(has(&setup, &index, content).await? == needed, "{content}");
        }
        run_well(&repo, READ).await?;
        // What was deleted is sent again.
        backup(&repo, &index, "200", 2, &["d", "a"]).await?;
        run_well(&repo, READ).await?;
    }
    Ok(())
}

/// Scenario 8, and everything else that makes the needed chunks uncertain.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn gc_deletes_nothing_when_in_doubt() -> Result<()> {
    for (number, variant) in (0..).zip(VARIANTS) {
        let setup = Setup::new(22210 + number, variant).await?;
        let (repo, index) = setup.open(setup.data.path())?;
        backup(&repo, &index, "100", 1, &["a"]).await?;
        backup(&repo, &index, "100", 2, &["b"]).await?;
        let (orphan, data) = chunk(b"orphan");
        let (upload, _) = repo.begin(&snapshot("100", 3)).await?;
        repo.store_chunk(&orphan, &data).await?;
        drop(upload);
        let client = setup.client().await?;
        let group = format!("{}/ct/100", setup.path);
        let dir = format!("{}/{}", setup.path, snapshot("100", 1));
        let refused = async |reason: &str| {
            let report = run(&repo, GC).await;
            ensure!(
                !report.done && report.problems.contains(reason),
                "{report:?}"
            );
            for content in ["a", "b", "orphan"] {
                ensure!(has(&setup, &index, content).await?, "{content}");
            }
            Ok(())
        };

        let file = format!("{dir}/{INDEX_NAME}");
        let good = client.get(&file, 10_000).await?;
        let mut damaged = good.clone();
        *damaged.last_mut().expect("not empty") ^= 1;
        client.write(&file, &damaged).await?;
        refused("is damaged").await?;
        client.write(&file, &good[..good.len() - 40]).await?;
        refused("is damaged").await?;
        client.write(&file, b"").await?;
        refused("is damaged").await?;
        // Undamaged, but of another backup.
        let other = format!("{}/{}/{INDEX_NAME}", setup.path, snapshot("100", 2));
        client
            .write(&file, &client.get(&other, 10_000).await?)
            .await?;
        refused("differs from the manifest").await?;
        client.remove(&file).await?;
        refused("root.pxar.didx is missing").await?;
        client.create_dir(&file).await?;
        refused("nothing was deleted").await?;
        client.remove_dir(&file).await?;
        client.write(&file, &good).await?;

        let manifest = format!("{dir}/index.json.blob");
        let good = client.get(&manifest, 10_000).await?;
        client.write(&manifest, &good[..20]).await?;
        refused("nothing was deleted").await?;
        client.write(&manifest, &good).await?;

        for path in ["ct/100/copy", "ct/a b", "ns"] {
            let path = format!("{}/{path}", setup.path);
            client.create_dir(&path).await?;
            if path.ends_with("/ns") {
                client.create_dir(&format!("{path}/x")).await?;
            }
            refused("does not belong here").await?;
            let _ = client.remove_dir(&format!("{path}/x")).await;
            client.remove_dir(&path).await?;
        }
        let moved = format!("{}/moved", setup.path);
        client.rename(&group, &moved).await?;
        refused("is missing on the SFTP server").await?;
        client.rename(&moved, &group).await?;

        let lock = format!("{}/.proxy/lock", setup.path);
        let own = client.get(&lock, 100).await?;
        client.write(&lock, b"someone else").await?;
        refused("another installation").await?;
        client.write(&lock, &own).await?;

        client.remove(&manifest).await?;
        refused("has lost its manifest").await?;
        // Unless it is just a leftover. Its chunks stay anyway.
        let report = run(&repo, REINDEX).await;
        ensure!(report.done && report.problems.contains("it has no manifest"));
        let report = run(&repo, GC).await;
        ensure!(report.done && report.problems.contains("is incomplete"));
        ensure!(has(&setup, &index, "a").await?);
        ensure!(!has(&setup, &index, "orphan").await?);
    }
    Ok(())
}

/// Scenario 10.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn check_finds_damage() -> Result<()> {
    for (number, variant) in (0..).zip(VARIANTS) {
        let setup = Setup::new(22220 + number, variant).await?;
        let (repo, index) = setup.open(setup.data.path())?;
        let contents = ["gone", "cut off", "altered", "fine"];
        backup(&repo, &index, "100", 1, &contents).await?;
        backup(&repo, &index, "200", 1, &["fine", "other"]).await?;
        let info = run_well(&repo, READ).await?;
        ensure!(info.contains("2 backups are complete"), "{info}");

        let client = setup.client().await?;
        let path = |content| chunk_path(&setup, &digest(content));
        client.remove(&path("gone")).await?;
        client
            .write(&path("cut off"), &chunk(b"cut off").1[..15])
            .await?;
        let mut altered = chunk(b"altered").1;
        altered[14] ^= 1;
        client.write(&path("altered"), &altered).await?;
        for content in ["gone", "altered"] {
            let message = error(repo.load_chunk(&digest(content)).await);
            println!("{content}: {message}");
        }

        let report = run(&repo, CHECK).await;
        ensure!(report.done, "{report:?}");
        let expected = "ct/100/1970-01-01T00:00:01Z: root.pxar.didx: 2 chunks are missing\n";
        ensure!(report.problems.contains(expected), "{report:?}");
        ensure!(!report.problems.contains("ct/200"), "{report:?}");
        ensure!(index.has_chunk(digest("altered")).await?);
        let report = run(&repo, READ).await;
        ensure!(
            report.problems.contains(": 3 chunks are missing"),
            "{report:?}"
        );
        ensure!(!report.problems.contains("ct/200"), "{report:?}");
        for content in &contents[..3] {
            ensure!(!index.has_chunk(digest(content)).await?, "{content}");
        }

        // The next backup with the same data repairs it.
        backup(&repo, &index, "100", 2, &contents).await?;
        let info = run_well(&repo, READ).await?;
        ensure!(info.contains("3 backups are complete"), "{info}");

        // The index lost something, as after a power failure.
        index
            .update_chunks(vec![digest("fine")], Vec::new())
            .await?;
        let used = index.used();
        let info = run_well(&repo, CHECK).await?;
        ensure!(info.contains("1 were missing in the local index"), "{info}");
        ensure!(index.used() > used);

        let dir = format!("{}/{}", setup.path, snapshot("200", 1));
        client
            .write(&format!("{dir}/pct.conf.blob"), &encode_blob(b"x"))
            .await?;
        let report = run(&repo, CHECK).await;
        ensure!(
            report.problems.contains("pct.conf.blob is damaged"),
            "{report:?}"
        );
        for name in names(&client, &dir).await? {
            client.remove(&format!("{dir}/{name}")).await?;
        }
        let report = run(&repo, CHECK).await;
        ensure!(report.problems.contains("is missing, run"), "{report:?}");
        run_well(&repo, REINDEX).await?;
        run_well(&repo, CHECK).await?;
        ensure!(index.snapshots(None, None).await?.len() == 2);
    }
    Ok(())
}

/// Scenario 9.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn reindex_brings_everything_back() -> Result<()> {
    for (number, variant) in (0..).zip(VARIANTS) {
        let setup = Setup::new(22230 + number, variant).await?;
        let (repo, index) = setup.open(setup.data.path())?;
        backup(&repo, &index, "100", 1, &["a", "b"]).await?;
        backup(&repo, &index, "100", 2, &["a", "c"]).await?;
        backup(&repo, &index, "200", 1, &["c"]).await?;
        repo.change(&[snapshot("100", 1)], &Change::Protect(true))
            .await?;
        repo.change(&[snapshot("100", 2)], &Change::Notes("ż".into()))
            .await?;
        repo.change(&[snapshot("200", 1)], &Change::Log(encode_blob(b"log")))
            .await?;

        // On a healthy repository it changes nothing.
        let known = format!("{:?}", index.snapshots(None, None).await?);
        let marker = index.marker().await?;
        run_well(&repo, REINDEX).await?;
        ensure!(format!("{:?}", index.snapshots(None, None).await?) == known);
        ensure!(
            index.marker().await?
                == marker.map(|marker| pbs_proxy::index::Marker {
                    pending: String::new(),
                    ..marker
                })
        );

        let new_data = TempDir::new()?;
        let (new, new_index) = setup.open(new_data.path())?;
        let message = error(new.begin(&snapshot("100", 3)).await);
        ensure!(message.contains("pbs-proxy reindex"), "{message}");
        let report = run(&new, GC).await;
        ensure!(!report.done && report.problems.contains("pbs-proxy reindex"));
        let report = run(&new, REINDEX).await;
        ensure!(
            !report.done && report.problems.contains("--take-over"),
            "{report:?}"
        );
        // The interrupted replacement of a manifest that only plain SFTP needs.
        let client = setup.client().await?;
        let manifest = format!("{}/{}/index.json.blob", setup.path, snapshot("200", 1));
        client.rename(&manifest, &format!("{manifest}.new")).await?;

        let info = run_well(&new, TAKE_OVER).await?;
        ensure!(
            info.contains("takes over") && info.contains("with 3 backups"),
            "{info}"
        );
        ensure!(new.status() == Status::Online);
        ensure!(format!("{:?}", new_index.snapshots(None, None).await?) == known);
        ensure!(new_index.used() == index.used());
        run_well(&new, READ).await?;
        backup(&new, &new_index, "100", 3, &["a", "d"]).await?;
        run_well(&new, GC).await?;
        run_well(&new, READ).await?;

        // The old one has to notice.
        let message = error(repo.begin(&snapshot("100", 4)).await);
        ensure!(message.contains("another installation"), "{message}");
        let report = run(&repo, GC).await;
        ensure!(!report.done && report.problems.contains("another installation"));

        // A crash of the server cut the marker off.
        let marker = format!("{}/.proxy/repo.json", setup.path);
        client.write(&marker, b"").await?;
        let message = error(new.begin(&snapshot("100", 4)).await);
        ensure!(
            message.contains("is damaged; run `pbs-proxy reindex`"),
            "{message}"
        );
        run_well(&new, REINDEX).await?;
        run_well(&new, READ).await?;

        // Without its marker, as if someone had copied only the backups.
        for name in ["repo.json", "lock"] {
            client
                .remove(&format!("{}/.proxy/{name}", setup.path))
                .await?;
        }
        client
            .remove_dir(&format!("{}/.proxy/tmp", setup.path))
            .await?;
        client.remove_dir(&format!("{}/.proxy", setup.path)).await?;
        client
            .remove(&format!("{}/ct/100/owner", setup.path))
            .await?;
        let last_data = TempDir::new()?;
        let (last, last_index) = setup.open(last_data.path())?;
        let message = error(last.begin(&snapshot("100", 4)).await);
        ensure!(message.contains("pbs-proxy reindex"), "{message}");
        run_well(&last, REINDEX).await?;
        ensure!(last_index.snapshots(None, None).await?[0].owner == "someone@pbs");
        backup(&last, &last_index, "100", 4, &["a", "d"]).await?;
        run_well(&last, GC).await?;
        run_well(&last, READ).await?;

        // An empty or wrong directory is not turned into a repository.
        let nothing = Setup::new(22240 + number, variant).await?;
        let report = run(&nothing.open(nothing.data.path())?.0, REINDEX).await;
        ensure!(
            report.problems.contains("there is no repository"),
            "{report:?}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn jobs_give_way_to_backups() -> Result<()> {
    let setup = Setup::new(22250, VARIANTS[0]).await?;
    let (repo, index) = setup.open(setup.data.path())?;
    let contents: Vec<String> = (0..300).map(|number| number.to_string()).collect();
    let contents: Vec<&str> = contents.iter().map(String::as_str).collect();
    backup(&repo, &index, "100", 1, &contents).await?;
    backup(&repo, &index, "100", 2, &["a"]).await?;
    repo.change(&[snapshot("100", 1)], &Change::Delete).await?;
    setup
        .link
        .toxic("latency", "downstream", r#"{"latency":40}"#)
        .await?;

    let mut before = contents.len();
    // The second one is interrupted while it deletes.
    for (task, delay) in [(CHECK, 1500), (GC, 5000), (REINDEX, 1500)] {
        let delay = Duration::from_millis(delay);
        let started = Instant::now();
        let next = snapshot("100", 3);
        let wait = async {
            tokio::time::sleep(delay).await;
            let asked = Instant::now();
            let result = repo.begin(&next).await;
            println!("backup started after {:?}", asked.elapsed());
            ensure!(asked.elapsed() < LIMIT);
            result
        };
        let (report, upload) = tokio::join!(run(&repo, task), wait);
        ensure!(
            !report.done && report.problems.contains("stopped by"),
            "{report:?}"
        );
        ensure!(started.elapsed() > delay);
        // Whatever was deleted until then, the index knows.
        let left = count(&setup, &index, &contents).await?;
        println!("{left} chunks left");
        ensure!(left > 0 && (left < before) == matches!(task, Task::Gc { .. }));
        before = left;
        let report = run(&repo, CHECK).await;
        ensure!(report.problems.contains("is running"), "{report:?}");
        drop(upload?);
    }

    // Nobody listens any more.
    let (sender, mut messages) = mpsc::unbounded_channel();
    let listen = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        messages.close();
        Instant::now()
    };
    let ((), closed) = tokio::join!(repo.run(CHECK, "", sender), listen);
    ensure!(closed.elapsed() < LIMIT);
    Ok(())
}

/// The index must forget chunks before they are deleted. Otherwise it would
/// claim chunks that are gone, and later backups would lack them.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn interrupted_deleting_leaves_no_wrong_entries() -> Result<()> {
    let setup = Setup::new(22260, VARIANTS[0]).await?;
    let (repo, index) = setup.open(setup.data.path())?;
    // All in the first directories, so that gc deletes them in one step.
    let contents: Vec<String> = (0..)
        .map(|number: u32| number.to_string())
        .filter(|content| matches!(digest(content), [0, 0..0x80, ..]))
        .take(100)
        .collect();
    let contents: Vec<&str> = contents.iter().map(String::as_str).collect();
    backup(&repo, &index, "100", 1, &contents).await?;
    backup(&repo, &index, "100", 2, &["a"]).await?;
    repo.change(&[snapshot("100", 1)], &Change::Delete).await?;

    // The server goes away right after deleting the first one. The rest needs
    // more than one round trip. A connection of our own shows when that is.
    setup
        .link
        .toxic("latency", "downstream", r#"{"latency":100}"#)
        .await?;
    let direct = Client::connect(&Config {
        host: "sftp-openssh".into(),
        port: 22,
        ..setup.config.clone()
    })
    .await?;
    let first = index.next_chunks(None, 1).await?;
    let first = chunk_path(&setup, &first[0]);
    let silence = async {
        while direct.size(&first).await.is_ok() {}
        setup.link.silence().await.map(|()| Instant::now())
    };
    let (report, silent) = tokio::join!(run(&repo, GC), silence);
    ensure!(
        !report.done && report.problems.contains("deleting chunks"),
        "{report:?}"
    );
    ensure!(silent?.elapsed() < LIMIT * 3);

    let paths: Vec<_> = contents
        .iter()
        .map(|content| chunk_path(&setup, &digest(content)))
        .collect();
    let sizes = join_all(paths.iter().map(|path| direct.size(path))).await;
    let left = sizes.iter().filter(|size| size.is_ok()).count();
    println!("{left} chunks left");
    ensure!(left > 0 && left < contents.len());
    for (content, size) in contents.iter().zip(sizes) {
        // The index may have forgotten too many.
        ensure!(size.is_ok() || !index.has_chunk(digest(content)).await?);
    }

    // The server is back.
    let _link = Link::new(setup.link.port, SERVERS[0]).await?;
    run_well(&repo, GC).await?;
    ensure!(count(&setup, &index, &contents).await? == 0);
    run_well(&repo, READ).await?;
    Ok(())
}

/// Nobody is there to start the scheduled `gc` again.
#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn scheduled_gc_waits_for_backups() -> Result<()> {
    let setup = Setup::new(22270, VARIANTS[0]).await?;
    let (repo, index) = setup.open(setup.data.path())?;
    let pause = Duration::from_millis(200);
    backup(&repo, &index, "100", 1, &["a"]).await?;
    let (upload, _) = repo.begin(&snapshot("100", 2)).await?;
    let (orphan, data) = chunk(b"orphan");
    repo.store_chunk(&orphan, &data).await?;

    let running = async {
        tokio::time::sleep(pause * 5).await;
        let kept = has(&setup, &index, "orphan").await?;
        repo.discard(&upload).await;
        drop(upload);
        anyhow::Ok(kept)
    };
    let gc = repo.gc_when_possible(Duration::ZERO, pause);
    let (kept, ()) = timeout(LIMIT * 5, async { tokio::join!(running, gc) }).await?;
    ensure!(kept?, "deleted during a backup");
    ensure!(!has(&setup, &index, "orphan").await?);
    ensure!(has(&setup, &index, "a").await?);

    // An outage. Only the regular check notices that the server is back.
    let marker = index.marker().await?;
    setup.link.cut().await?;
    let resume = async {
        tokio::time::sleep(pause * 5).await;
        let status = repo.status();
        setup.link.resume().await?;
        let _ = timeout(LIMIT, repo.monitor()).await;
        anyhow::Ok(status)
    };
    let gc = repo.gc_when_possible(Duration::ZERO, pause);
    let (status, ()) = timeout(LIMIT * 5, async { tokio::join!(resume, gc) }).await?;
    ensure!(matches!(status?, Status::Offline(_)));
    ensure!(index.marker().await? != marker);

    // Waiting does not repair a damaged backup.
    let path = format!("{}/{}/{INDEX_NAME}", setup.path, snapshot("100", 1));
    setup.client().await?.remove(&path).await?;
    let gc = repo.gc_when_possible(Duration::ZERO, pause);
    timeout(LIMIT * 5, gc).await?;
    ensure!(has(&setup, &index, "a").await?);
    Ok(())
}

#[tokio::test]
#[ignore = "needs compose.test.yaml"]
async fn scheduled_gc_runs_on_time() -> Result<()> {
    let setup = Setup::new(22280, VARIANTS[0]).await?;
    let (repo, index) = setup.open(setup.data.path())?;
    backup(&repo, &index, "100", 1, &["a"]).await?;
    let before = index.marker().await?;

    // The next full minute, unless that is about to begin.
    let time = ZonedDateTime::now().checked_add(65.seconds())?;
    let schedule = Schedule::parse(&time.strftime("daily %H:%M").to_string())?;
    let done = async {
        while index.marker().await? == before {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        anyhow::Ok(ZonedDateTime::now())
    };
    let done = tokio::select! {
        done = timeout(Duration::from_secs(100), done) => done??,
        () = repo.schedule_gc(&schedule) => unreachable!("it never ends"),
    };
    ensure!(done >= schedule.next(&time.checked_sub(65.seconds())?));
    // Too new to be deleted, needed or not.
    ensure!(has(&setup, &index, "a").await?);
    Ok(())
}
