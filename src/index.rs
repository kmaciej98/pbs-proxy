// SPDX-License-Identifier: Apache-2.0

//! Local index in SQLite: which chunks and backups exist on the SFTP server.
//!
//! It answers lists and status while the server is away and tells which chunks
//! need no upload. The SFTP server remains the source of truth.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::format::Digest;
use crate::sftp::Space;
use crate::snapshot::{Group, Snapshot};

/// Each step leads to the next schema version. Never change one that was
/// released, add another.
const MIGRATIONS: [&str; 2] = [
    "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
     CREATE TABLE chunks (digest BLOB PRIMARY KEY, size INTEGER NOT NULL) WITHOUT ROWID;
     CREATE TABLE snapshots (
         kind TEXT NOT NULL,
         id TEXT NOT NULL,
         time INTEGER NOT NULL,
         owner TEXT NOT NULL,
         manifest BLOB NOT NULL,
         manifest_size INTEGER NOT NULL,
         complete INTEGER NOT NULL,
         PRIMARY KEY (kind, id, time)
     ) WITHOUT ROWID;",
    "ALTER TABLE snapshots RENAME COLUMN complete TO state;
     ALTER TABLE snapshots ADD COLUMN protected INTEGER NOT NULL DEFAULT 0;
     ALTER TABLE snapshots ADD COLUMN has_log INTEGER NOT NULL DEFAULT 0;",
];

#[derive(Clone)]
pub struct Index {
    db: Arc<Mutex<Connection>>,
    /// Sum of all chunk sizes, too slow to compute on every status request.
    used: Arc<AtomicU64>,
}

/// What the local index knows about the repository on the SFTP server.
///
/// The epoch changes with every backup, on both sides. If they differ, one side
/// was restored from an older copy and the index cannot be trusted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Marker {
    pub repository: String,
    pub epoch: String,
    /// Epoch being written to the server; it may or may not have arrived.
    pub pending: String,
}

#[derive(Debug, Clone)]
pub struct Entry {
    pub snapshot: Snapshot,
    pub owner: String,
    /// Content of `index.json`.
    pub manifest: Vec<u8>,
    /// Size of `index.json.blob`.
    pub manifest_size: u64,
    pub protected: bool,
    pub has_log: bool,
}

/// Anything but `Complete` means that the server is being changed. What is
/// really there has to be looked up if that was interrupted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// A new backup about to appear. Not listed yet.
    Announced = 0,
    Complete = 1,
    /// Notes, protection or log are being changed.
    Changing = 2,
    Deleting = 3,
}

impl Index {
    pub fn open(path: &Path) -> Result<Self> {
        let db = Connection::open(path).with_context(|| format!("opening {path:?}"))?;
        // Losing the last chunks in a power failure only means another upload.
        // Everything else goes through `durable`.
        db.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA journal_size_limit = 16777216;
             PRAGMA busy_timeout = 5000;",
        )?;
        let version: u32 = db.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        let version = version as usize;
        ensure!(
            version <= MIGRATIONS.len(),
            "{path:?} was created by a newer version of pbs-proxy"
        );
        for (number, step) in (1..).zip(MIGRATIONS).skip(version) {
            db.execute_batch(&format!(
                "BEGIN; {step} PRAGMA user_version = {number}; COMMIT;"
            ))?;
        }
        let used: i64 = db.query_row("SELECT coalesce(sum(size), 0) FROM chunks", [], |row| {
            row.get(0)
        })?;
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
            used: Arc::new(AtomicU64::new(used as u64)),
        })
    }

    /// Runs a query without blocking the async runtime.
    async fn call<T: Send + 'static>(
        &self,
        query: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            query(&mut db.lock().unwrap_or_else(PoisonError::into_inner))
        })
        .await
        .context("index query failed")?
        .context("local index")
    }

    /// Like `call`, with a transaction that survives a power failure.
    async fn durable<T: Send + 'static>(
        &self,
        update: impl FnOnce(&Transaction) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.call(move |db| {
            db.execute_batch("PRAGMA synchronous = FULL")?;
            let result = (|| {
                let transaction = db.transaction()?;
                let value = update(&transaction)?;
                transaction.commit()?;
                Ok(value)
            })();
            db.execute_batch("PRAGMA synchronous = NORMAL")?;
            result
        })
        .await
    }

    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    pub async fn has_chunk(&self, digest: Digest) -> Result<bool> {
        Ok(self.missing_chunk(vec![digest]).await?.is_none())
    }

    /// Returns one of `digests` that is not in the index, if there is any.
    pub async fn missing_chunk(&self, digests: Vec<Digest>) -> Result<Option<Digest>> {
        self.call(move |db| {
            let mut query = db.prepare_cached("SELECT 1 FROM chunks WHERE digest = ?")?;
            for digest in digests {
                if !query.exists([digest])? {
                    return Ok(Some(digest));
                }
            }
            Ok(None)
        })
        .await
    }

    /// Records a chunk that is safely stored on the SFTP server.
    pub async fn add_chunk(&self, digest: Digest, size: u64) -> Result<()> {
        let used = self.used.clone();
        self.call(move |db| {
            let added = db
                .prepare_cached("INSERT OR IGNORE INTO chunks VALUES (?, ?)")?
                .execute(params![digest, size as i64])?;
            if added > 0 {
                used.fetch_add(size, Ordering::Relaxed);
            }
            Ok(())
        })
        .await
    }

    /// Digests from `first` to `last` with the size of the chunks.
    pub async fn chunks(&self, first: Digest, last: Digest) -> Result<HashMap<Digest, u64>> {
        self.call(move |db| {
            let mut query =
                db.prepare_cached("SELECT digest, size FROM chunks WHERE digest BETWEEN ? AND ?")?;
            let rows = query.query_map([first, last], |row| {
                Ok((row.get(0)?, row.get::<_, i64>(1)? as u64))
            })?;
            Ok(rows.collect::<Result<_, _>>()?)
        })
        .await
    }

    /// Up to `limit` digests after `last`, in order.
    pub async fn next_chunks(&self, last: Option<Digest>, limit: u32) -> Result<Vec<Digest>> {
        self.call(move |db| {
            let mut query = db.prepare_cached(
                "SELECT digest FROM chunks WHERE digest > ? ORDER BY digest LIMIT ?",
            )?;
            // Everything sorts after the empty digest.
            let last = last.as_ref().map_or(&[][..], |last| last);
            let rows = query.query_map(params![last, limit], |row| row.get(0))?;
            Ok(rows.collect::<Result<_, _>>()?)
        })
        .await
    }

    /// Forgets some chunks, then records others. An existing one gets the new
    /// size.
    pub async fn update_chunks(&self, remove: Vec<Digest>, add: Vec<(Digest, u64)>) -> Result<()> {
        if remove.is_empty() && add.is_empty() {
            return Ok(());
        }
        let used = self.used.clone();
        let total = move |db: &Transaction| {
            let mut removed = 0;
            let mut query = db.prepare("DELETE FROM chunks WHERE digest = ? RETURNING size")?;
            for digest in remove.iter().chain(add.iter().map(|(digest, _)| digest)) {
                let size: Option<i64> = query.query_row([digest], |row| row.get(0)).optional()?;
                removed += size.unwrap_or(0) as u64;
            }
            let mut query = db.prepare("INSERT INTO chunks VALUES (?, ?)")?;
            for (digest, size) in &add {
                query.execute(params![digest, *size as i64])?;
            }
            let added: u64 = add.iter().map(|(_, size)| size).sum();
            Ok((removed, added))
        };
        let (removed, added) = self.durable(total).await?;
        used.fetch_add(added, Ordering::Relaxed);
        used.fetch_sub(removed, Ordering::Relaxed);
        Ok(())
    }

    /// Replaces everything known about backups and the repository.
    pub async fn replace(&self, entries: Vec<Entry>, marker: Marker) -> Result<()> {
        self.durable(move |db| {
            db.execute("DELETE FROM snapshots", [])?;
            for entry in &entries {
                insert(db, entry, State::Complete)?;
            }
            store_marker(db, &marker)
        })
        .await
    }

    pub async fn marker(&self) -> Result<Option<Marker>> {
        self.call(|db| {
            let Some(repository) = get(db, "repository")? else {
                return Ok(None);
            };
            Ok(Some(Marker {
                repository,
                epoch: get(db, "epoch")?.unwrap_or_default(),
                pending: get(db, "pending_epoch")?.unwrap_or_default(),
            }))
        })
        .await
    }

    pub async fn set_marker(&self, marker: Marker) -> Result<()> {
        self.durable(move |db| store_marker(db, &marker)).await
    }

    /// Returns the ID of this installation, storing `new` on first use.
    pub async fn instance(&self, new: String) -> Result<String> {
        self.durable(move |db| match get(db, "instance")? {
            Some(id) => Ok(id),
            None => set(db, "instance", &new).map(|()| new),
        })
        .await
    }

    /// Last known disk space of the SFTP server.
    pub async fn space(&self) -> Result<Option<Space>> {
        self.call(|db| {
            let number = |key| Ok::<_, anyhow::Error>(get(db, key)?.and_then(|v| v.parse().ok()));
            Ok(number("space_total")?
                .zip(number("space_available")?)
                .map(|(total, available)| Space { total, available }))
        })
        .await
    }

    pub async fn set_space(&self, space: Space) -> Result<()> {
        self.call(move |db| {
            set(db, "space_total", &space.total.to_string())?;
            set(db, "space_available", &space.available.to_string())
        })
        .await
    }

    /// Announces a backup that is about to appear on the server. It stays
    /// hidden until `save_snapshot`.
    pub async fn announce_snapshot(&self, entry: Entry) -> Result<()> {
        self.durable(move |db| insert(db, &entry, State::Announced))
            .await
    }

    /// Announces a change to a backup.
    pub async fn set_state(&self, snapshot: Snapshot, state: State) -> Result<()> {
        self.durable(move |db| {
            let changed = db.execute(
                "UPDATE snapshots SET state = ? WHERE kind = ? AND id = ? AND time = ?",
                params![
                    state as i64,
                    snapshot.group.kind,
                    snapshot.group.id,
                    snapshot.time
                ],
            )?;
            ensure!(changed == 1, "{snapshot} is missing");
            Ok(())
        })
        .await
    }

    /// Records what the server has. This ends all announcements.
    pub async fn save_snapshot(&self, entry: Entry) -> Result<()> {
        self.durable(move |db| {
            let changed = db.execute(
                "UPDATE snapshots
                 SET manifest = ?, manifest_size = ?, protected = ?, has_log = ?, state = ?
                 WHERE kind = ? AND id = ? AND time = ?",
                params![
                    entry.manifest,
                    entry.manifest_size as i64,
                    entry.protected,
                    entry.has_log,
                    State::Complete as i64,
                    entry.snapshot.group.kind,
                    entry.snapshot.group.id,
                    entry.snapshot.time,
                ],
            )?;
            ensure!(changed == 1, "{} is missing", entry.snapshot);
            Ok(())
        })
        .await
    }

    /// Forgets a backup that never made it to the server or was deleted there.
    pub async fn forget_snapshot(&self, snapshot: Snapshot) -> Result<()> {
        self.durable(move |db| {
            db.execute(
                "DELETE FROM snapshots
                 WHERE kind = ? AND id = ? AND time = ? AND state IN (?, ?)",
                params![
                    snapshot.group.kind,
                    snapshot.group.id,
                    snapshot.time,
                    State::Announced as i64,
                    State::Deleting as i64
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// Backups with an interrupted change.
    pub async fn unsettled(&self) -> Result<Vec<(Entry, State)>> {
        let mut entries = self.entries(None, None).await?;
        entries.retain(|(_, state)| *state != State::Complete);
        Ok(entries)
    }

    /// All backups to show, optionally of one type or ID, sorted by time within
    /// each group.
    pub async fn snapshots(&self, kind: Option<String>, id: Option<String>) -> Result<Vec<Entry>> {
        let entries = self.entries(kind, id).await?;
        let listed = entries
            .into_iter()
            .filter(|(_, state)| *state != State::Announced);
        Ok(listed.map(|(entry, _)| entry).collect())
    }

    pub async fn snapshot(&self, snapshot: &Snapshot) -> Result<Option<Entry>> {
        let group = snapshot.group.clone();
        let entries = self.snapshots(Some(group.kind), Some(group.id)).await?;
        Ok(entries
            .into_iter()
            .find(|entry| entry.snapshot == *snapshot))
    }

    async fn entries(
        &self,
        kind: Option<String>,
        id: Option<String>,
    ) -> Result<Vec<(Entry, State)>> {
        self.call(move |db| {
            let mut query = db.prepare_cached(
                "SELECT kind, id, time, owner, manifest, manifest_size, state, protected, has_log
                 FROM snapshots
                 WHERE kind = coalesce(?1, kind) AND id = coalesce(?2, id)
                 ORDER BY kind, id, time",
            )?;
            let rows = query.query_map(params![kind, id], |row| {
                let entry = Entry {
                    snapshot: Snapshot {
                        group: Group {
                            kind: row.get(0)?,
                            id: row.get(1)?,
                        },
                        time: row.get(2)?,
                    },
                    owner: row.get(3)?,
                    manifest: row.get(4)?,
                    manifest_size: row.get::<_, i64>(5)? as u64,
                    protected: row.get(7)?,
                    has_log: row.get(8)?,
                };
                let state = match row.get(6)? {
                    0 => State::Announced,
                    1 => State::Complete,
                    2 => State::Changing,
                    3 => State::Deleting,
                    other => return Err(rusqlite::Error::IntegralValueOutOfRange(6, other)),
                };
                Ok((entry, state))
            })?;
            Ok(rows.collect::<Result<_, _>>()?)
        })
        .await
    }
}

fn insert(db: &Connection, entry: &Entry, state: State) -> Result<()> {
    db.prepare_cached("INSERT INTO snapshots VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")?
        .execute(params![
            entry.snapshot.group.kind,
            entry.snapshot.group.id,
            entry.snapshot.time,
            entry.owner,
            entry.manifest,
            entry.manifest_size as i64,
            state as i64,
            entry.protected,
            entry.has_log,
        ])?;
    Ok(())
}

fn store_marker(db: &Connection, marker: &Marker) -> Result<()> {
    set(db, "repository", &marker.repository)?;
    set(db, "epoch", &marker.epoch)?;
    set(db, "pending_epoch", &marker.pending)
}

fn get(db: &Connection, key: &str) -> Result<Option<String>> {
    Ok(db
        .prepare_cached("SELECT value FROM meta WHERE key = ?")?
        .query_row([key], |row| row.get(0))
        .optional()?)
}

fn set(db: &Connection, key: &str, value: &str) -> Result<()> {
    db.prepare_cached("INSERT OR REPLACE INTO meta VALUES (?, ?)")?
        .execute([key, value])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, time: i64) -> Entry {
        Entry {
            snapshot: Snapshot {
                group: Group::new("vm", id).unwrap(),
                time,
            },
            owner: "backup@pbs".into(),
            manifest: b"{}".to_vec(),
            manifest_size: 14,
            protected: false,
            has_log: false,
        }
    }

    #[tokio::test]
    async fn survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.db");
        let index = Index::open(&path).unwrap();
        assert_eq!(index.marker().await.unwrap(), None);
        assert_eq!(index.instance("a".into()).await.unwrap(), "a");
        index.add_chunk([1; 32], 100).await.unwrap();
        index.add_chunk([1; 32], 100).await.unwrap();
        let marker = Marker {
            repository: "r".into(),
            epoch: "1".into(),
            pending: "2".into(),
        };
        index.set_marker(marker.clone()).await.unwrap();
        index.announce_snapshot(entry("100", 1)).await.unwrap();
        index.announce_snapshot(entry("100", 2)).await.unwrap();
        index.save_snapshot(entry("100", 1)).await.unwrap();
        drop(index);

        let index = Index::open(&path).unwrap();
        assert_eq!(index.marker().await.unwrap(), Some(marker));
        assert_eq!(index.instance("b".into()).await.unwrap(), "a");
        assert_eq!(index.used(), 100);
        assert!(index.has_chunk([1; 32]).await.unwrap());
        assert!(!index.has_chunk([2; 32]).await.unwrap());

        let list = index.snapshots(None, None).await.unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].snapshot, entry("100", 1).snapshot);
        let none = index.snapshots(Some("ct".into()), None).await.unwrap();
        assert!(none.is_empty());
        let unsettled = index.unsettled().await.unwrap();
        assert_eq!(unsettled.len(), 1);
        assert_eq!(unsettled[0].0.snapshot, entry("100", 2).snapshot);
        assert_eq!(unsettled[0].1, State::Announced);
        // Complete backups are never dropped this way.
        for time in [1, 2] {
            index
                .forget_snapshot(entry("100", time).snapshot)
                .await
                .unwrap();
        }
        assert_eq!(index.snapshots(None, None).await.unwrap().len(), 1);
        assert!(index.unsettled().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn changes_are_announced() {
        let index = Index::open(Path::new(":memory:")).unwrap();
        let snapshot = entry("100", 1).snapshot;
        index.announce_snapshot(entry("100", 1)).await.unwrap();
        assert!(index.snapshot(&snapshot).await.unwrap().is_none());
        index.save_snapshot(entry("100", 1)).await.unwrap();

        // The backup stays on the list while it is being changed.
        let changed = Entry {
            protected: true,
            has_log: true,
            manifest: b"[]".to_vec(),
            ..entry("100", 1)
        };
        index
            .set_state(snapshot.clone(), State::Changing)
            .await
            .unwrap();
        assert!(index.snapshot(&snapshot).await.unwrap().is_some());
        assert_eq!(index.unsettled().await.unwrap()[0].1, State::Changing);
        index.save_snapshot(changed).await.unwrap();
        let saved = index.snapshot(&snapshot).await.unwrap().unwrap();
        assert!(saved.protected && saved.has_log && saved.manifest == b"[]");

        index
            .set_state(snapshot.clone(), State::Deleting)
            .await
            .unwrap();
        index.forget_snapshot(snapshot.clone()).await.unwrap();
        assert!(index.snapshot(&snapshot).await.unwrap().is_none());
        assert!(index.set_state(snapshot, State::Changing).await.is_err());
    }

    #[tokio::test]
    async fn corrections() {
        let index = Index::open(Path::new(":memory:")).unwrap();
        for number in 1..=4 {
            index.add_chunk([number; 32], 100).await.unwrap();
        }
        let add = vec![([2; 32], 50), ([5; 32], 7)];
        let remove = vec![[1; 32], [9; 32]];
        index.update_chunks(remove, add).await.unwrap();
        assert_eq!(index.used(), 257);
        let chunks = index.chunks([2; 32], [3; 32]).await.unwrap();
        assert_eq!(chunks, [([2; 32], 50), ([3; 32], 100)].into());
        let next = index.next_chunks(None, 2).await.unwrap();
        assert_eq!(next, [[2; 32], [3; 32]]);
        let next = index.next_chunks(Some([3; 32]), 9).await.unwrap();
        assert_eq!(next, [[4; 32], [5; 32]]);

        index.announce_snapshot(entry("100", 1)).await.unwrap();
        let marker = Marker {
            repository: "new".into(),
            ..Marker::default()
        };
        let entries = vec![entry("101", 1), entry("101", 2)];
        index.replace(entries, marker.clone()).await.unwrap();
        assert_eq!(index.marker().await.unwrap(), Some(marker));
        let list = index.snapshots(None, None).await.unwrap();
        assert!(list.len() == 2 && list[0].snapshot.group.id == "101");
        assert!(index.unsettled().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn upgrades_older_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("index.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch(&format!(
            "{} INSERT INTO snapshots VALUES ('vm', '100', 1, 'backup@pbs', x'7b7d', 14, 1);
             PRAGMA user_version = 1;",
            MIGRATIONS[0]
        ))
        .unwrap();
        drop(db);
        for _ in 0..2 {
            let index = Index::open(&path).unwrap();
            let list = index.snapshots(None, None).await.unwrap();
            assert_eq!(list.len(), 1);
            assert!(!list[0].protected && !list[0].has_log);
        }
        let db = Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA user_version = 99").unwrap();
        drop(db);
        assert!(Index::open(&path).is_err());
    }
}
